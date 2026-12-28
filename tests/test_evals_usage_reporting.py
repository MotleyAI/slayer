"""``slayer eval`` reports usage under its own key, ``cli:eval``."""

from __future__ import annotations

from tests._eval_fixtures import an_eval, case, eval_file
from tests._usage_reporting_helpers import cli, quiet_config, show, usage_key_vocabulary, usage_keys


def test_cli_eval_is_a_usage_key() -> None:
    assert "cli:eval" in usage_key_vocabulary()


def test_slayer_eval_reports_under_cli_eval(usage_reporting_env) -> None:
    quiet_config()
    path = eval_file(usage_reporting_env.root / "evals.yaml",
                     agents=[{"name": "a", "type": "acp", "ai_model": "m", "command": ["true"]}],
                     evals=[an_eval("revenue", case("total", tags=["x"]))])
    result = cli(["eval", str(path), "--storage", str(usage_reporting_env.storage_dir)])
    assert result.returncode == 1
    assert "cli:eval" in usage_keys(show(), surface="cli")
