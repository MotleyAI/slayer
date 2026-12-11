"""Summarise a JSONL capture: distinct statements grouped by kind, and errors paired with their statement.

usage: analyze.py <capture.jsonl> [<records_to_skip>]
"""

import json
import re
import sys
from collections import Counter, OrderedDict

path, skip = sys.argv[1], int(sys.argv[2]) if len(sys.argv) > 2 else 0
recs = [json.loads(line) for line in open(path)][skip:]


def norm(sql: str) -> str:
    s = re.sub(r"\s+", " ", sql).strip()
    s = re.sub(r"#Tableau_\d+_[0-9A-Fa-f-]+_\d+_\w+", "#Tableau_<n>_<uuid>_<n>_Connect_Check", s)
    s = re.sub(r"\(\d{6,}\)", "(<hash>)", s)
    return s


def classify(sql: str) -> str:
    s = norm(sql).lower().lstrip("( ")
    s = re.sub(r"^--[^\n]*?rows ", "", s)
    if re.match(r"select \* into ", s):
        return "non-select"
    if not s:
        return "empty"
    if s.startswith(("set ", "show ", "begin", "commit", "rollback", "declare", "fetch", "close", "create", "drop",
                     "insert", "deallocate", "discard", "reset", "start transaction", "analyze")):
        return "non-select"
    if any(t in s for t in ("pg_catalog", "information_schema", "pg_class", "pg_namespace", "pg_attribute", "pg_type",
                            "version()", "current_schema", "pg_settings", "pg_database", "has_table_privilege",
                            "current_database", "pg_proc", "pg_index", "pg_get_")):
        return "connect/metadata"
    if s.startswith(("select", "with")):
        return "data"
    return "other"


stmts = [r for r in recs if r["kind"] in ("simple", "parse")]
groups: dict[str, OrderedDict] = {}
for r in stmts:
    if not r["sql"].strip():
        continue
    g = classify(r["sql"])
    groups.setdefault(g, OrderedDict())
    key = norm(r["sql"])
    groups[g].setdefault(key, Counter())[r["kind"]] += 1

print(f"records={len(recs)} statements={len(stmts)} errors={sum(r['kind'] == 'error' for r in recs)}")
for g, d in groups.items():
    print(f"\n===== {g}: {len(d)} distinct =====")
    for sql, c in d.items():
        print(f"[{dict(c)}] {sql}")

# errors: pair each with the most recent statement before it
print("\n===== errors =====")
last = None
err = OrderedDict()
for r in recs:
    if r["kind"] in ("simple", "parse"):
        last = r["sql"]
    elif r["kind"] == "error":
        k = (r["code"], r["message"][:300], norm(last or "")[:600])
        err[k] = err.get(k, 0) + 1
for (code, msg, sql), n in err.items():
    print(f"\n[{n}x] {code} {msg}\n    SQL: {sql}")
