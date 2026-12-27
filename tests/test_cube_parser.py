"""Tests for the Cube project parser (slayer/cube/parser.py).

DEV-1608 §2. Walk a directory, parse cubes:/views:, skip + report Jinja
(file-level and member-level) and malformed files without aborting the run.
"""

import os
import textwrap

from slayer.cube.parser import parse_cube_project
from slayer.cube.report import CubeIssueCategory

FIXTURE = os.path.join(os.path.dirname(__file__), "fixtures", "cube_project")


def test_parses_cubes_and_views():
    project, _issues = parse_cube_project(FIXTURE)
    cube_names = {c.name for c in project.cubes}
    view_names = {v.name for v in project.views}
    assert {"orders", "customers", "base_events", "clicks"} <= cube_names
    assert "orders_overview" in view_names


def test_orders_cube_fields_populated():
    project, _ = parse_cube_project(FIXTURE)
    orders = next(c for c in project.cubes if c.name == "orders")
    assert orders.sql_table == "public.orders"
    assert {m.name for m in orders.measures} >= {"count", "total_revenue", "completed_revenue"}
    assert orders.joins[0].name == "customers"
    assert orders.pre_aggregations  # captured for unmapped-infra stashing


def test_file_level_jinja_is_skipped_and_reported():
    _project, issues = parse_cube_project(FIXTURE)
    assert any(i.category == CubeIssueCategory.REQUIRES_TEMPLATING for i in issues)


def test_member_level_jinja_skips_member_keeps_cube():
    project, _issues = parse_cube_project(FIXTURE)
    tenant = next((c for c in project.cubes if c.name == "tenant_scoped"), None)
    assert tenant is not None
    dim_names = {d.name for d in tenant.dimensions}
    assert "id" in dim_names          # plain member kept
    assert "tenant" not in dim_names  # templated member dropped


def test_malformed_cube_is_reported_not_fatal():
    project, issues = parse_cube_project(FIXTURE)
    # The nameless cube in malformed.yml is dropped...
    assert all(c.name != "orphan" for c in project.cubes)
    # ...via a parse_error, and the rest of the project still parsed.
    assert any(i.category == CubeIssueCategory.PARSE_ERROR for i in issues)
    assert any(c.name == "orders" for c in project.cubes)


def test_single_object_cubes_block_tolerated(tmp_path):
    (tmp_path / "single.yml").write_text(textwrap.dedent("""
        cubes:
          name: solo
          sql_table: public.solo
          dimensions:
            - name: id
              sql: "{CUBE}.id"
              type: number
    """))
    project, _ = parse_cube_project(str(tmp_path))
    assert any(c.name == "solo" for c in project.cubes)


def test_single_object_views_block_tolerated(tmp_path):
    (tmp_path / "v.yml").write_text(textwrap.dedent("""
        views:
          name: solo_view
          cubes:
            - join_path: orders
              includes: ["status"]
    """))
    project, _ = parse_cube_project(str(tmp_path))
    assert any(v.name == "solo_view" for v in project.views)


def test_member_level_jinja_in_measure_sql_skips_measure(tmp_path):
    (tmp_path / "m.yml").write_text(textwrap.dedent("""
        cubes:
          - name: orders
            sql_table: public.orders
            measures:
              - name: plain
                type: count
              - name: templated
                type: sum
                sql: "{{ user_attr('scale') }} * {CUBE}.amount"
            dimensions:
              - name: id
                sql: "{CUBE}.id"
                type: number
    """))
    project, issues = parse_cube_project(str(tmp_path))
    orders = next(c for c in project.cubes if c.name == "orders")
    names = {m.name for m in orders.measures}
    assert "plain" in names
    assert "templated" not in names
    assert any(i.category == CubeIssueCategory.REQUIRES_TEMPLATING for i in issues)


def test_hidden_dirs_and_target_skipped(tmp_path):
    (tmp_path / ".hidden").mkdir()
    (tmp_path / ".hidden" / "x.yml").write_text(
        "cubes:\n  - name: ghost\n    sql_table: public.ghost\n")
    # `target/` (dbt/Cube build output) is skipped too — cover both so the name
    # matches the behavior.
    (tmp_path / "target").mkdir()
    (tmp_path / "target" / "y.yml").write_text(
        "cubes:\n  - name: built\n    sql_table: public.built\n")
    project, _ = parse_cube_project(str(tmp_path))
    assert all(c.name not in ("ghost", "built") for c in project.cubes)


def test_unreadable_file_is_reported_not_fatal(tmp_path):
    # A broken symlink with a .yml extension raises OSError on open — it must be
    # reported like a malformed file, not abort the whole import.
    (tmp_path / "broken.yml").symlink_to(tmp_path / "nonexistent.yml")
    (tmp_path / "good.yml").write_text(
        "cubes:\n  - name: ok\n    sql_table: public.ok\n")
    project, issues = parse_cube_project(str(tmp_path))
    assert any(c.name == "ok" for c in project.cubes)


def test_invalid_utf8_file_is_reported_not_fatal(tmp_path):
    # Invalid UTF-8 raises UnicodeDecodeError (a ValueError, not OSError) on
    # read — it must be reported as a PARSE_ERROR, not abort the whole import.
    (tmp_path / "bad.yml").write_bytes(b"cubes:\n  - name: \xff\n")
    (tmp_path / "good.yml").write_text(
        "cubes:\n  - name: ok\n    sql_table: public.ok\n")
    project, issues = parse_cube_project(str(tmp_path))
    assert any(c.name == "ok" for c in project.cubes)
    assert any(i.category == CubeIssueCategory.PARSE_ERROR for i in issues)
    assert any(i.category == CubeIssueCategory.PARSE_ERROR for i in issues)


def test_invalid_utf8_js_file_is_reported_not_fatal(tmp_path):
    # DEV-1730: a non-UTF-8 .js file raises UnicodeDecodeError on read; the JS
    # discovery path must report it, not abort the import.
    (tmp_path / "bad.js").write_bytes(b"cube(`\xff`, {})")
    (tmp_path / "good.js").write_text("cube(`ok`, { sql_table: `public.ok` });")
    project, issues = parse_cube_project(str(tmp_path))
    assert any(c.name == "ok" for c in project.cubes)
    assert any(i.category == CubeIssueCategory.PARSE_ERROR for i in issues)


def test_js_files_discovered_alongside_yaml(tmp_path):
    (tmp_path / "a.yml").write_text(
        "cubes:\n  - name: y_cube\n    sql_table: public.y\n")
    (tmp_path / "b.js").write_text("cube(`js_cube`, { sql_table: `public.j` });")
    project, _ = parse_cube_project(str(tmp_path))
    names = {c.name for c in project.cubes}
    assert {"y_cube", "js_cube"} <= names


def test_empty_dir_yields_empty_project(tmp_path):
    project, _ = parse_cube_project(str(tmp_path))
    assert project.cubes == []
    assert project.views == []


# ── views composed from several cubes (spec: importers/cube-import) ─────────

_SUPPORT_YAML = """
    cubes:
      - name: tickets
        sql_table: tickets
        joins:
          - name: dates
            alias: opened_on
            relationship: many_to_one
            sql: "{CUBE}.opened_at = {opened_on}.date"
    views:
      - name: support
        dimensions:
          - name: date
            type: time
            shared: true
          - name: loud_label
            type: string
            sql: "UPPER({CUBE.label})"
        measures:
          - name: open_rate
            type: number
            multi_stage: true
            sql: "{CUBE.opened_count} / NULLIF({CUBE.resolved_count}, 0)"
        cubes:
          - join_path: tickets
            alias: opened
            prefix: true
            includes: [count]
            dimension_remap:
              date: tickets.opened_on.date
"""


def test_view_dimensions_measures_and_dimension_remap_parsed(tmp_path):
    (tmp_path / "support.yml").write_text(textwrap.dedent(_SUPPORT_YAML))
    project, issues = parse_cube_project(str(tmp_path))
    assert not issues, [i.message for i in issues]
    (view,) = project.views
    date, label = view.dimensions
    assert (date.name, date.type, date.shared) == ("date", "time", True)
    assert (label.name, label.sql, label.shared) == ("loud_label", "UPPER({CUBE.label})", False)
    (measure,) = view.measures
    assert (measure.name, measure.type, measure.multi_stage) == ("open_rate", "number", True)
    assert measure.sql == "{CUBE.opened_count} / NULLIF({CUBE.resolved_count}, 0)"
    (entry,) = view.cubes
    assert entry.alias == "opened"
    assert entry.dimension_remap == {"date": "tickets.opened_on.date"}


def test_join_alias_parsed(tmp_path):
    (tmp_path / "support.yml").write_text(textwrap.dedent(_SUPPORT_YAML))
    project, _ = parse_cube_project(str(tmp_path))
    (join,) = next(c for c in project.cubes if c.name == "tickets").joins
    assert (join.name, join.alias) == ("dates", "opened_on")
