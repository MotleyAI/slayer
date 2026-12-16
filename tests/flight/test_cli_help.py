"""The Flight SQL server is described as a plain Flight SQL endpoint in the CLI's help."""

from __future__ import annotations

from tests._cli_inprocess import run_cli_in_process


def test_flight_serve_help_names_no_other_product() -> None:
    result = run_cli_in_process(["flight-serve", "--help"])
    assert result.returncode == 0
    assert "Flight SQL" in result.stdout
    assert "dbt" not in result.stdout.lower()


def test_the_command_list_describes_flight_serve_without_another_product() -> None:
    result = run_cli_in_process(["--help"])
    assert result.returncode == 0
    described = [line for line in result.stdout.splitlines() if "flight-serve" in line and "Flight SQL" in line]
    assert described, result.stdout
    assert not [line for line in described if "dbt" in line.lower()]
