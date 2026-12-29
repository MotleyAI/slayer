"""Spec: demo/doc-examples › The compile page's examples print the SQL they show."""

from __future__ import annotations

import json
from pathlib import Path

from tests._cli_inprocess import run_cli_in_process
from tests._compile_fixtures import TYPED_SHOP_MODEL
from tests._compile_page import checked_commands, page_failures

REPO_ROOT = Path(__file__).resolve().parent.parent
PAGE = "docs/interfaces/compile.md"
QUERY = '\'{"dimensions": ["orders.id"], "metrics": ["orders.order_count"]}\''
REFUSAL = "OssieQueryError: E_NAME_NOT_FOUND: 'nope.x' names nothing in any model"


def _page(command: str, output_lang: str, output: str) -> str:
    return (f'# Compile\n\n```yaml title="shop.ossie.yaml"\n{TYPED_SHOP_MODEL}```\n\nRun it:\n\n'
            f"```bash\n{command}\n```\n\n```{output_lang}\n{output}\n```\n")


def _flags(page: str) -> set[str]:
    return {c.argv[c.argv.index("--dialect") + 1] for c, out in checked_commands(page)
            if out.lang == "sql" and "--dialect" in c.argv}


def test_the_compile_page_examples_print_the_sql_they_show() -> None:
    text = (REPO_ROOT / PAGE).read_text(encoding="utf-8")
    assert page_failures(PAGE, text) == []
    checked = checked_commands(text)
    assert len(_flags(text)) >= 2, "the worked example shows SQL for two dialects"
    assert any(out.lang == "text" for _, out in checked), "the page shows a refusal"
    assert any(c.via_uvx for c, _ in checked), "the page runs the uvx one-liner"


def test_the_compile_page_is_in_the_nav() -> None:
    assert "interfaces/compile.md" in (REPO_ROOT / "zensical.toml").read_text(encoding="utf-8")


def test_a_stale_documented_output_fails_the_check() -> None:
    page = _page(f"uvx --from motley-slayer slayer compile --model shop.ossie.yaml --dialect duckdb --json {QUERY}",
                 "sql", "SELECT 1")
    failures = page_failures("docs/x.md", page)
    command_line = page.splitlines().index(next(line for line in page.splitlines() if "slayer compile" in line)) + 1
    assert len(failures) == 1, failures
    assert failures[0].startswith(f"docs/x.md:{command_line}: printed SQL differs")


def test_a_documented_refusal_is_checked() -> None:
    command = ("slayer compile --model shop.ossie.yaml --dialect duckdb --conformance ossie \\\n"
               "  --json '{\"dimensions\": [\"nope.x\"]}'")
    assert page_failures("docs/x.md", _page(command, "text", REFUSAL)) == []
    [failure] = page_failures("docs/x.md", _page(command, "text", "OssieQueryError: E_INVALID_QUERY: no"))
    assert "error line differs" in failure


def test_an_unfinished_continuation_fails_the_check() -> None:
    page = _page(f"slayer compile --model shop.ossie.yaml --dialect duckdb --json {QUERY} \\", "sql", "SELECT 1")
    [failure] = page_failures("docs/x.md", page)
    assert "its last line continues" in failure


def test_a_command_with_no_output_block_fails_the_check() -> None:
    page = f'```yaml title="shop.ossie.yaml"\n{TYPED_SHOP_MODEL}```\n\n```bash\nslayer compile --model x\n```\n'
    [failure] = page_failures("docs/x.md", page)
    assert "no sql or text block follows" in failure


def test_a_command_marked_no_output_is_not_run() -> None:
    page = (f'```yaml title="shop.ossie.yaml"\n{TYPED_SHOP_MODEL}```\n\n<!-- compile-check: no-output -->\n'
            "```bash\nslayer compile --model x\n```\n")
    assert page_failures("docs/x.md", page) == []
    assert checked_commands(page) == []


def test_a_marked_command_followed_by_output_fails_the_check() -> None:
    command = f"slayer compile --model shop.ossie.yaml --dialect duckdb --json {QUERY}"
    page = _page(command, "sql", "SELECT 1").replace("Run it:\n\n", "Run it:\n\n<!-- compile-check: no-output -->\n")
    [failure] = page_failures("docs/x.md", page)
    assert "marked no-output, but an output block follows" in failure



def test_a_quoted_argument_may_span_lines(tmp_path: Path) -> None:
    model = tmp_path / "shop.ossie.yaml"
    model.write_text(TYPED_SHOP_MODEL, encoding="utf-8")
    expected = run_cli_in_process(["compile", "--model", str(model), "--dialect", "duckdb", "--json",
                                   json.dumps({"dimensions": ["orders.id"], "metrics": ["orders.order_count"]})])
    assert expected.returncode == 0, expected.stderr
    spanning = ("slayer compile --model shop.ossie.yaml --dialect duckdb --json '{\n"
                '  "dimensions": ["orders.id"],\n  "metrics": ["orders.order_count"]\n}\'')
    page = _page(spanning, "sql", expected.stdout.strip())
    assert page_failures("docs/x.md", page) == []
    assert len(checked_commands(page)) == 1
