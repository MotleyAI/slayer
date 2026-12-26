"""MetricFlow v2 runner for the semantic-layer probe suite: build the dbt project, run every probe in ../probes.yaml.

Protocol (metricflow-sql's `metricflow-serve`, as dbt-metricflow-sql's `dbtsl --local` drives it): `dbt run` writes the
bundle to `target/metricflow/`; `metricflow-serve --bundle <dir> --catalog <project>` prints one JSON line with its
`port` once it listens, and exits when its stdin closes; `POST /v1/compile` with `{sql, input_dialect,
output_dialect}` returns `{sql}`, the warehouse SQL, which this runner executes in DuckDB itself.
"""

import argparse
import datetime as dt
import decimal
import json
import math
import os
import queue
import re
import shutil
import subprocess
import sys
import tempfile
import threading
import urllib.error
import urllib.request
from importlib.metadata import version
from pathlib import Path
from typing import IO, Any, Dict, List, Literal, Optional, Tuple

import duckdb
import yaml
from pydantic import BaseModel, ConfigDict, Field, model_validator

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
PROJECT = "mf2_probe"
PASS, KNOWN, FIXED, FAIL = "PASS", "KNOWN-BUG", "FIXED", "FAIL"
STATUSES = (PASS, KNOWN, FIXED, FAIL)
START_TIMEOUT_S = 120
QUERY_TIMEOUT_S = 60
STOP_TIMEOUT_S = 10
_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}([ T]00:00:00(\.0+)?Z?)?$")
_NUM_RE = re.compile(r"^-?\d+(\.\d+)?([eE][-+]?\d+)?$")
_EXPLAIN_RE = re.compile(r"\s*EXPLAIN\b", re.IGNORECASE)


class Compare(BaseModel):
    """How to line up engine output with truth_sql (truth columns are positional: keys, then values)."""

    model_config = ConfigDict(extra="forbid")
    keys: List[str] = Field(default_factory=list)
    values: List[str] = Field(default_factory=list)
    tolerance: float = 1e-6
    ordered: bool = False
    columns_exact: bool = False


def _is_set(v: Any) -> bool:
    """Identity checks, so an expected ``0`` still counts; an empty string is unset, as evaluation reads it."""
    return v is not None and v is not False and v != [] and v != ""


class MfExpect(BaseModel):
    model_config = ConfigDict(extra="forbid")
    error: Optional[str] = None
    known_bug: Optional[str] = None
    buggy_rows: List[List[Any]] = Field(default_factory=list)
    buggy_row_count: Optional[int] = None
    buggy_error: Optional[str] = None

    @model_validator(mode="after")
    def _none_skipped(self) -> "MfExpect":
        """Reject combinations whose evaluation would silently skip one of the checks."""
        given = {f for f in self.model_fields_set if _is_set(getattr(self, f))}
        if "error" in given and given - {"error"}:
            raise ValueError("error: no other expectation")
        if given & {"buggy_rows", "buggy_row_count", "buggy_error"} and not self.known_bug:
            raise ValueError("buggy_rows / buggy_row_count / buggy_error need known_bug")
        if self.known_bug and not given & {"buggy_rows", "buggy_row_count", "buggy_error"}:
            raise ValueError("known_bug needs buggy_rows, buggy_row_count or buggy_error")
        if "buggy_error" in given and given & {"buggy_rows", "buggy_row_count"}:
            raise ValueError("buggy_error excludes buggy_rows / buggy_row_count")
        return self


class MfBlock(BaseModel):
    model_config = ConfigDict(extra="forbid")
    sql: str
    model_declared: bool = False
    keys: Optional[List[str]] = None
    values: Optional[List[str]] = None
    expect: Literal["match"] | MfExpect = "match"
    note: Optional[str] = None


class Probe(BaseModel):
    model_config = ConfigDict(extra="allow")
    id: str
    row: str
    title: str
    truth_sql: Optional[str] = None
    contrast_sql: Optional[str] = None
    compare: Compare = Field(default_factory=Compare)
    metricflow_v2: Optional[MfBlock] = None


class Result(BaseModel):
    columns: List[str] = Field(default_factory=list)
    rows: List[List[Any]] = Field(default_factory=list)
    error: Optional[str] = None
    sql: Optional[str] = None


class Outcome(BaseModel):
    status: str
    detail: str


def sql_statements(text: str) -> List[str]:
    text = re.sub(r"--[^\n]*", "", text)
    return [s.strip() for s in text.split(";") if s.strip()]


def seed(db_path: Path) -> None:
    con = duckdb.connect(str(db_path))
    for stmt in sql_statements((ROOT / "dataset.sql").read_text()):
        con.execute(stmt)
    con.close()


def compute_truth(db_path: Path, probes: List[Probe]) -> Dict[Tuple[str, str], List[tuple]]:
    """All truth/contrast rows up front, before dbt opens the file."""
    con = duckdb.connect(str(db_path), read_only=True)
    out: Dict[Tuple[str, str], List[tuple]] = {}
    for p in probes:
        for kind in ("truth", "contrast"):
            sql = getattr(p, f"{kind}_sql")
            if sql:
                out[(p.id, kind)] = con.execute(sql).fetchall()
    con.close()
    return out


def build_project(tmp: Path, db_path: Path) -> Path:
    """Copy the dbt project into tmp and `dbt run` it, which writes the bundle; returns the bundle directory."""
    project = tmp / "dbt_project"
    shutil.copytree(HERE / "dbt_project", project, ignore=shutil.ignore_patterns("target", "logs"))
    env = {**os.environ, "MF_PROBE_DB": str(db_path), "DO_NOT_TRACK": "1",
           "DBT_SEND_ANONYMOUS_USAGE_STATS": "false", "DBT_LOG_PATH": str(tmp / "logs")}
    dbt = Path(sys.executable).with_name("dbt")
    res = subprocess.run([str(dbt), "--quiet", "run", "--project-dir", str(project), "--profiles-dir", str(project)],
                         env=env, capture_output=True, text=True, check=False)
    if res.returncode != 0:
        raise SystemExit(f"dbt run failed:\n{res.stdout}{res.stderr}")
    return project / "target" / "metricflow"


def _read_port(stdout: IO[bytes], ports: "queue.Queue[Optional[int]]") -> None:
    """Put the first port the server prints (None if stdout closes first), then drain stdout."""
    found = False
    for line in stdout:
        if found:
            continue
        try:
            msg = json.loads(line)
        except ValueError:
            continue
        if isinstance(msg, dict) and isinstance(msg.get("port"), int):
            found = True
            ports.put(msg["port"])
    if not found:
        ports.put(None)


class Server:
    """One `metricflow-serve` over the bundle, for the whole run; always stopped on exit."""

    def __init__(self, bundle: Path, log: Path) -> None:
        self._log = log.open("wb")
        serve = Path(sys.executable).with_name("metricflow-serve")
        self._proc = subprocess.Popen([str(serve), "--bundle", str(bundle), "--catalog", PROJECT],
                                      stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=self._log)
        assert self._proc.stdout is not None
        ports: "queue.Queue[Optional[int]]" = queue.Queue()
        threading.Thread(target=_read_port, args=(self._proc.stdout, ports), daemon=True).start()
        try:
            port = ports.get(timeout=START_TIMEOUT_S)
        except queue.Empty:
            port = None
        if port is None:
            self.stop()
            raise SystemExit(f"metricflow-serve did not start:\n{log.read_text(errors='replace')}")
        self.url = f"http://127.0.0.1:{port}"

    def compile(self, sql: str) -> str:
        """The warehouse SQL; an ``EXPLAIN`` must come back flagged ``explain: true``."""
        body = json.dumps({"sql": sql, "input_dialect": "duckdb", "output_dialect": "duckdb"}).encode()
        req = urllib.request.Request(f"{self.url}/v1/compile", data=body, method="POST",
                                     headers={"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=QUERY_TIMEOUT_S) as resp:
                payload = json.loads(resp.read())
        except urllib.error.HTTPError as e:
            text = e.read().decode(errors="replace")
            try:
                payload = json.loads(text)
                text = str(payload.get("message") or payload.get("detail") or payload.get("error") or text)
            except ValueError:
                pass
            raise CompileError(text) from e
        if _EXPLAIN_RE.match(sql) and payload.get("explain") is not True:
            raise CompileError(f"EXPLAIN answered without explain=true: {payload}")
        return str(payload["sql"])

    def stop(self) -> None:
        if self._proc.poll() is None:
            assert self._proc.stdin is not None
            self._proc.stdin.close()
            try:
                self._proc.wait(STOP_TIMEOUT_S)
            except subprocess.TimeoutExpired:
                self._proc.kill()
                self._proc.wait()
        self._log.close()


class CompileError(Exception):
    """The server rejected the semantic SQL."""


def run_query(server: Server, con: duckdb.DuckDBPyConnection, sql: str) -> Result:
    try:
        compiled = server.compile(sql)
    except CompileError as e:
        return Result(error=f"compile: {e}")
    except OSError as e:
        return Result(error=f"compile: unreachable or timed out: {e}")
    timer = threading.Timer(QUERY_TIMEOUT_S, con.interrupt)
    timer.start()
    try:
        cur = con.execute(compiled)
        columns = [d[0] for d in cur.description or []]
        rows = [list(r) for r in cur.fetchall()]
    except duckdb.Error as e:
        return Result(error=f"warehouse: {type(e).__name__}: {e}", sql=compiled)
    finally:
        timer.cancel()
    return Result(columns=columns, rows=rows, sql=compiled)


def canon(v: Any) -> Any:
    """Normalise a cell so engine and DuckDB spellings of one value compare equal."""
    if v is None or isinstance(v, bool):
        return v
    if isinstance(v, dt.datetime):
        return v.strftime("%Y-%m-%d") if v.time() == dt.time() else v.isoformat()
    if isinstance(v, dt.date):
        return v.strftime("%Y-%m-%d")
    if isinstance(v, (int, float, decimal.Decimal)):
        f = float(v)
        return int(f) if f.is_integer() else f
    if isinstance(v, list):
        return json.dumps([canon(x) for x in v])
    if isinstance(v, str):
        if _DATE_RE.match(v):
            return v[:10]
        if _NUM_RE.match(v):
            return canon(float(v))
    return v


def cell_eq(a: Any, b: Any, tol: float) -> bool:
    a, b = canon(a), canon(b)
    if a is None or b is None:
        return a is None and b is None
    if isinstance(a, (int, float)) and isinstance(b, (int, float)) and not isinstance(a, bool):
        return math.isclose(a, b, rel_tol=tol, abs_tol=tol)
    return a == b


def _sort_key(row: List[Any], nkeys: int) -> tuple:
    part = row[:nkeys] if nkeys else row
    return tuple((x is None, str(x)) for x in (canon(c) for c in part))


def rows_match(got: List[List[Any]], exp: List[List[Any]], cmp: Compare, nkeys: int) -> Tuple[bool, str]:
    if len(got) != len(exp):
        return False, f"{len(got)} rows, expected {len(exp)}"
    if not cmp.ordered:
        got = sorted(got, key=lambda r: _sort_key(r, nkeys))
        exp = sorted(exp, key=lambda r: _sort_key(r, nkeys))
    for g, e in zip(got, exp):
        if len(g) != len(e) or not all(cell_eq(a, b, cmp.tolerance) for a, b in zip(g, e)):
            return False, f"row {[canon(x) for x in g]} != expected {[canon(x) for x in e]}"
    return True, f"{len(exp)} rows match"


def has_row(got: List[List[Any]], want: List[Any], tol: float) -> bool:
    return any(len(g) == len(want) and all(cell_eq(a, b, tol) for a, b in zip(g, want)) for g in got)


def first_line(s: str) -> str:
    return " ".join(s.split())[:200]


def _error_outcome(ex: MfExpect, res: Result) -> Optional[Outcome]:
    err = res.error or ""
    if ex.error:
        if not res.error:
            return Outcome(status=FAIL, detail=f"expected error {ex.error!r}, got {len(res.rows)} rows")
        if ex.error not in err:
            return Outcome(status=FAIL, detail=f"wrong error: {first_line(err)}")
        return Outcome(status=PASS, detail=f"errors as expected: {first_line(ex.error)}")
    if not res.error:
        return None
    if ex.known_bug and ex.buggy_error:
        if ex.buggy_error in err:
            return Outcome(status=KNOWN, detail=f"{ex.known_bug} ({first_line(err)})")
        return Outcome(status=FAIL, detail=f"neither truth nor the known buggy error: {first_line(err)}")
    return Outcome(status=FAIL, detail=f"unexpected error: {first_line(err)}")


def _known_bug_outcome(ex: MfExpect, got: List[List[Any]], ok: bool, why: str, tol: float) -> Outcome:
    if ok:
        return Outcome(status=FIXED, detail=f"now matches truth ({why}); update the expectation")
    sig = not ex.buggy_error and all(has_row(got, b, tol) for b in ex.buggy_rows)
    if ex.buggy_row_count is not None:
        sig = sig and len(got) == ex.buggy_row_count
    if sig:
        return Outcome(status=KNOWN, detail=f"{ex.known_bug} ({why})")
    return Outcome(status=FAIL, detail=f"neither truth nor the known buggy value: {why}")


def evaluate(p: Probe, res: Result, truth: Dict) -> Outcome:
    block = p.metricflow_v2
    assert block is not None
    ex = block.expect if isinstance(block.expect, MfExpect) else MfExpect()
    failed = _error_outcome(ex, res)
    if failed:
        return failed

    keys = block.keys if block.keys is not None else p.compare.keys
    values = block.values if block.values is not None else p.compare.values
    missing = [c for c in keys + values if c not in res.columns]
    if missing:
        return Outcome(status=FAIL, detail=f"columns {missing} not in {res.columns}")
    if p.compare.columns_exact and res.columns != keys + values:
        return Outcome(status=FAIL, detail=f"columns {res.columns} != {keys + values}")
    got = [[r[res.columns.index(c)] for c in keys + values] for r in res.rows]
    exp_rows = [list(r) for r in truth.get((p.id, "truth"), [])]
    ok, why = rows_match(got, exp_rows, p.compare, len(keys)) if p.truth_sql else (True, "no truth_sql")

    if ex.known_bug:
        return _known_bug_outcome(ex, got, ok, why, p.compare.tolerance)
    if not ok:
        return Outcome(status=FAIL, detail=why)
    if p.contrast_sql:
        contrast = [list(r) for r in truth[(p.id, "contrast")]]
        if rows_match(got, contrast, p.compare, len(keys))[0]:
            return Outcome(status=FAIL, detail="result also equals contrast_sql; the probe shows nothing")
    return Outcome(status=PASS, detail=why)


def row_order(r: str) -> tuple:
    return (r[0], int(re.sub(r"\D", "", r) or 0))


def print_summary(title: str, results: List[Tuple[Probe, Outcome]]) -> None:
    if not results:
        return
    print(f"\n{title}")
    print(f"{'row':<6}" + "".join(f"{s:>11}" for s in STATUSES))
    for r in sorted({p.row for p, _ in results}, key=row_order):
        counts = [sum(1 for p, o in results if p.row == r and o.status == s) for s in STATUSES]
        print(f"{r:<6}" + "".join(f"{c:>11}" for c in counts))
    totals = [sum(1 for _, o in results if o.status == s) for s in STATUSES]
    print(f"{'total':<6}" + "".join(f"{c:>11}" for c in totals) + f"   ({len(results)} probes)")


def run_probe(server: Server, con: duckdb.DuckDBPyConnection, p: Probe, truth: Dict, verbose: bool) -> Outcome:
    assert p.metricflow_v2 is not None
    res = run_query(server, con, p.metricflow_v2.sql)
    outcome = evaluate(p, res, truth)
    tag = " [model]" if p.metricflow_v2.model_declared else ""
    print(f"{outcome.status:<9} {p.id:<28} {p.row:<4} {(p.title + tag)[:64]:<64}  {outcome.detail}")
    if verbose:
        print(f"    sql: {res.sql}\n    columns: {res.columns}\n    rows: {res.rows}")
        if res.error:
            print(f"    error: {res.error[:2000]}")
        if (p.id, "truth") in truth:
            print(f"    truth: {truth[(p.id, 'truth')]}")
    return outcome


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--row", help="only probes of this matrix row, e.g. Q4")
    ap.add_argument("--id", help="only probes whose id contains this substring")
    ap.add_argument("--verbose", action="store_true", help="show SQL, truth and returned values")
    args = ap.parse_args()

    doc = yaml.safe_load((ROOT / "probes.yaml").read_text())
    probes = [Probe.model_validate(p) for p in doc["probes"]]
    probes = [
        p for p in probes
        if p.metricflow_v2 and (not args.row or p.row == args.row) and (not args.id or args.id in p.id)
    ]
    names = ("metricflow-sql", "dbt-metricflow-sql", "sqlglot", "dbt-core", "dbt-duckdb", "duckdb")
    print(f"=== MetricFlow v2 ({', '.join(f'{n} {version(n)}' for n in names)}) ===")
    with tempfile.TemporaryDirectory(prefix="metricflow-v2-probes-") as tmp_name:
        tmp = Path(tmp_name)
        db_path = tmp / "probe.duckdb"
        seed(db_path)
        truth = compute_truth(db_path, probes)
        bundle = build_project(tmp, db_path)
        server = Server(bundle, tmp / "metricflow-server.log")
        try:
            con = duckdb.connect(str(db_path), read_only=True)
            try:
                results = [(p, run_probe(server, con, p, truth, args.verbose)) for p in probes]
            finally:
                con.close()
        finally:
            server.stop()
    declared = {p.id for p in probes if p.metricflow_v2 and p.metricflow_v2.model_declared}
    print_summary("Summary (MetricFlow v2, query-only)", [(p, o) for p, o in results if p.id not in declared])
    print_summary("Summary (MetricFlow v2, model-declared)", [(p, o) for p, o in results if p.id in declared])
    return 1 if any(o.status == FAIL for _, o in results) else 0


if __name__ == "__main__":
    sys.exit(main())
