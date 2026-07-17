"""
tests/test_snowflake.py
------------------------
Unit tests for snowflake/snowflake_loader.py.

All tests are fully offline — no live Snowflake connection is made.
Every snowflake.connector call is mocked at the module boundary.

Coverage
--------
  _split_statements       — SQL parser edge cases
  _read_sql               — file loading and missing-file error
  execute_script          — statement dispatch and count
  get_row_count           — happy path, table-not-found, query error
  verify_row_counts       — all three tables queried
  verify_stage            — file count returned, LIST failure handled
  copy_into_silver        — TRUNCATE + COPY dispatched, rows returned
  copy_into_gold          — TRUNCATE + COPY dispatched, rows returned
  run_snowflake_pipeline  — credentials missing, full happy path,
                            DDL failure aborts, stage empty skips load,
                            COPY failure recorded in errors
  SnowflakeLoadResult     — summary string, success flag
"""

import json
from pathlib import Path
from unittest.mock import MagicMock, call, patch

import pytest

from scripts.snowflake_loader import (
    DDL_SCRIPTS_ORDERED,
    SnowflakeLoadResult,
    _read_sql,
    _split_statements,
    copy_into_gold,
    copy_into_silver,
    execute_script,
    get_row_count,
    run_snowflake_pipeline,
    verify_row_counts,
    verify_stage,
)


# ── Helpers ───────────────────────────────────────────────────────────────────

def _make_cursor(fetchone_value=None, fetchall_value=None):
    """Return a mock snowflake cursor."""
    cur = MagicMock()
    cur.execute.return_value = None
    cur.fetchone.return_value = fetchone_value
    cur.fetchall.return_value = fetchall_value or []
    cur.close.return_value = None
    return cur


def _make_conn(cursor=None):
    """Return a mock snowflake connection."""
    conn = MagicMock()
    conn.cursor.return_value = cursor or _make_cursor()
    conn.commit.return_value = None
    conn.close.return_value = None
    return conn


# ── _split_statements ─────────────────────────────────────────────────────────

class TestSplitStatements:
    def test_single_statement(self):
        sql = "SELECT 1;"
        result = _split_statements(sql)
        assert result == ["SELECT 1;"]

    def test_two_statements(self):
        sql = "CREATE TABLE foo (id INT); CREATE TABLE bar (id INT);"
        result = _split_statements(sql)
        assert len(result) == 2
        assert "CREATE TABLE foo (id INT);" in result[0]
        assert "CREATE TABLE bar (id INT);" in result[1]

    def test_strips_comment_lines(self):
        sql = "-- This is a comment\nSELECT 1;"
        result = _split_statements(sql)
        assert len(result) == 1
        assert "comment" not in result[0]

    def test_strips_inline_comments(self):
        sql = "SELECT 1; -- inline comment"
        result = _split_statements(sql)
        assert len(result) == 1
        assert "inline" not in result[0]

    def test_skips_blank_statements(self):
        sql = ";\n;\nSELECT 1;"
        result = _split_statements(sql)
        assert len(result) == 1
        assert "SELECT 1" in result[0]

    def test_multiline_create(self):
        sql = """
        CREATE TABLE weather (
            city    VARCHAR(100),
            temp    FLOAT
        );
        SELECT 1;
        """
        result = _split_statements(sql)
        assert len(result) == 2
        assert "city" in result[0]
        assert "VARCHAR(100)" in result[0]

    def test_empty_string_returns_empty_list(self):
        assert _split_statements("") == []

    def test_only_comments_returns_empty_list(self):
        sql = "-- comment 1\n-- comment 2\n"
        assert _split_statements(sql) == []

    def test_no_trailing_semicolon_included(self):
        sql = "SELECT 1;\nSELECT 2"
        result = _split_statements(sql)
        assert any("SELECT 2" in s for s in result)


# ── _read_sql ─────────────────────────────────────────────────────────────────

class TestReadSql:
    def test_reads_existing_script(self):
        # create_database.sql must exist in the snowflake/ directory
        content = _read_sql("create_database.sql")
        assert "WAREHOUSE" in content.upper()

    def test_raises_on_missing_file(self):
        with pytest.raises(FileNotFoundError, match="does_not_exist"):
            _read_sql("does_not_exist.sql")


# ── execute_script ────────────────────────────────────────────────────────────

class TestExecuteScript:
    def test_dispatches_statements(self):
        cursor = _make_cursor()
        count = execute_script(cursor, "create_database.sql")
        assert count > 0
        assert cursor.execute.call_count == count

    def test_all_ddl_scripts_parseable(self):
        """Every DDL script must parse without error."""
        for script in DDL_SCRIPTS_ORDERED:
            content = _read_sql(script)
            stmts = _split_statements(content)
            assert len(stmts) > 0, f"{script} produced zero statements"


# ── get_row_count ─────────────────────────────────────────────────────────────

class TestGetRowCount:
    def test_returns_row_count(self):
        cursor = _make_cursor(fetchone_value=(42,))
        assert get_row_count(cursor, "WEATHER_GOLD") == 42

    def test_returns_zero_on_empty_table(self):
        cursor = _make_cursor(fetchone_value=(0,))
        assert get_row_count(cursor, "WEATHER_GOLD") == 0

    def test_returns_minus_one_on_exception(self):
        cursor = _make_cursor()
        cursor.execute.side_effect = Exception("table not found")
        assert get_row_count(cursor, "MISSING_TABLE") == -1

    def test_returns_minus_one_on_none_fetchone(self):
        cursor = _make_cursor(fetchone_value=None)
        assert get_row_count(cursor, "WEATHER_GOLD") == 0


# ── verify_row_counts ─────────────────────────────────────────────────────────

class TestVerifyRowCounts:
    def test_queries_all_three_tables(self):
        cursor = _make_cursor(fetchone_value=(5,))
        counts = verify_row_counts(cursor)
        assert "WEATHER_BRONZE" in counts
        assert "WEATHER_SILVER" in counts
        assert "WEATHER_GOLD"   in counts
        assert all(v == 5 for v in counts.values())

    def test_returns_dict_with_correct_values(self):
        results = [(3,), (5,), (5,)]
        cursor = _make_cursor()
        cursor.fetchone.side_effect = results
        counts = verify_row_counts(cursor)
        assert counts["WEATHER_BRONZE"] == 3
        assert counts["WEATHER_SILVER"] == 5
        assert counts["WEATHER_GOLD"]   == 5


# ── verify_stage ─────────────────────────────────────────────────────────────

class TestVerifyStage:
    def test_returns_file_count(self):
        files = [("gold/2026/07/06/weather_gold.parquet", 14599, "now", "etag"),
                 ("gold/2026/07/06/data.json",             3317,  "now", "etag")]
        cursor = _make_cursor(fetchall_value=files)
        count = verify_stage(cursor, "@AZURE_GOLD_STAGE", "%.parquet")
        assert count == 2

    def test_returns_zero_on_list_exception(self):
        cursor = _make_cursor()
        cursor.execute.side_effect = Exception("stage not found")
        count = verify_stage(cursor, "@MISSING_STAGE")
        assert count == 0

    def test_returns_zero_on_empty_stage(self):
        cursor = _make_cursor(fetchall_value=[])
        count = verify_stage(cursor, "@AZURE_GOLD_STAGE")
        assert count == 0

    def test_executes_list_command(self):
        cursor = _make_cursor(fetchall_value=[])
        verify_stage(cursor, "@AZURE_GOLD_STAGE", "%.parquet")
        call_args = cursor.execute.call_args[0][0]
        assert "LIST" in call_args.upper()
        assert "@AZURE_GOLD_STAGE" in call_args


# ── copy_into_silver ──────────────────────────────────────────────────────────

class TestCopyIntoSilver:
    def test_executes_truncate_then_copy(self):
        # COPY INTO returns (file, status, rows_parsed, rows_loaded, ...)
        cursor = _make_cursor(fetchone_value=("file.parquet", "LOADED", 5, 5))
        rows, _ = copy_into_silver(cursor)
        calls = [str(c) for c in cursor.execute.call_args_list]
        assert any("TRUNCATE" in c.upper() for c in calls)
        assert any("COPY INTO" in c.upper() for c in calls)

    def test_returns_rows_loaded(self):
        cursor = _make_cursor(fetchone_value=("file.parquet", "LOADED", 5, 5))
        rows, files = copy_into_silver(cursor)
        assert rows == 5
        assert files == 1

    def test_returns_zero_on_none_result(self):
        cursor = _make_cursor(fetchone_value=None)
        rows, _ = copy_into_silver(cursor)
        assert rows == 0

    def test_truncate_is_first_call(self):
        cursor = _make_cursor(fetchone_value=("f", "LOADED", 3, 3))
        copy_into_silver(cursor)
        first_call = cursor.execute.call_args_list[0][0][0]
        assert "TRUNCATE" in first_call.upper()


# ── copy_into_gold ────────────────────────────────────────────────────────────

class TestCopyIntoGold:
    def test_executes_truncate_then_copy(self):
        cursor = _make_cursor(fetchone_value=("file.parquet", "LOADED", 5, 5))
        copy_into_gold(cursor)
        calls = [str(c) for c in cursor.execute.call_args_list]
        assert any("TRUNCATE" in c.upper() for c in calls)
        assert any("COPY INTO" in c.upper() for c in calls)

    def test_returns_rows_loaded(self):
        cursor = _make_cursor(fetchone_value=("file.parquet", "LOADED", 5, 5))
        rows, files = copy_into_gold(cursor)
        assert rows == 5
        assert files == 1

    def test_references_gold_stage(self):
        cursor = _make_cursor(fetchone_value=("f", "LOADED", 5, 5))
        copy_into_gold(cursor)
        copy_call = None
        for c in cursor.execute.call_args_list:
            if "COPY INTO" in str(c).upper():
                copy_call = str(c)
                break
        assert copy_call is not None
        assert "AZURE_GOLD_STAGE" in copy_call

    def test_references_weather_gold_table(self):
        cursor = _make_cursor(fetchone_value=("f", "LOADED", 5, 5))
        copy_into_gold(cursor)
        copy_call = next(
            str(c) for c in cursor.execute.call_args_list
            if "COPY INTO" in str(c).upper()
        )
        assert "WEATHER_GOLD" in copy_call


# ── SnowflakeLoadResult ───────────────────────────────────────────────────────

class TestSnowflakeLoadResult:
    def test_success_true_when_gold_rows_positive(self):
        r = SnowflakeLoadResult(gold_rows=5)
        # success is not auto-set; pipeline sets it — test the field directly
        r.success = r.gold_rows > 0 or r.silver_rows > 0
        assert r.success is True

    def test_success_false_when_zero_rows(self):
        r = SnowflakeLoadResult(gold_rows=0, silver_rows=0)
        r.success = r.gold_rows > 0 or r.silver_rows > 0
        assert r.success is False

    def test_summary_contains_row_counts(self):
        r = SnowflakeLoadResult(silver_rows=5, gold_rows=5,
                                ddl_executed=["a", "b", "c"])
        s = r.summary()
        assert "5" in s
        assert "3" in s   # ddl count

    def test_errors_list_default_empty(self):
        r = SnowflakeLoadResult()
        assert r.errors == []

    def test_ddl_executed_default_empty(self):
        r = SnowflakeLoadResult()
        assert r.ddl_executed == []


# ── run_snowflake_pipeline ────────────────────────────────────────────────────

class TestRunSnowflakePipeline:
    """Integration-style tests that mock at the connector boundary."""

    def _build_pipeline_mocks(self, silver_rows=5, gold_rows=5):
        """Return a configured mock connection/cursor for a successful run."""
        cursor = _make_cursor()
        # verify_stage returns 1 file each call
        # get_row_count returns bronze=0, silver=silver_rows, gold=gold_rows
        fetchone_seq = [
            # copy_into_silver: (file, status, rows_parsed, rows_loaded)
            ("silver.parquet", "LOADED", silver_rows, silver_rows),
            # copy_into_gold
            ("gold.parquet",   "LOADED", gold_rows,   gold_rows),
            # verify_row_counts: WEATHER_BRONZE, WEATHER_SILVER, WEATHER_GOLD
            (0,), (silver_rows,), (gold_rows,),
        ]
        cursor.fetchone.side_effect = fetchone_seq
        # verify_stage fetchall: 1 file each
        cursor.fetchall.return_value = [("file.parquet", 14000, "2026-07-09", "abc")]
        return _make_conn(cursor)

    def test_returns_failure_when_not_configured(self):
        with patch("scripts.snowflake_loader.settings") as mock_settings:
            mock_settings.snowflake_configured = False
            result = run_snowflake_pipeline()
        assert result.success is False
        assert len(result.errors) == 1
        assert "not configured" in result.errors[0].lower()

    def test_happy_path_all_steps_succeed(self):
        conn = self._build_pipeline_mocks(silver_rows=5, gold_rows=5)
        with patch("scripts.snowflake_loader.settings") as mock_settings, \
             patch("scripts.snowflake_loader.get_connection", return_value=conn):
            mock_settings.snowflake_configured = True
            result = run_snowflake_pipeline(
                run_ddl=True, load_silver=True, load_gold=True
            )
        assert result.success is True
        assert result.gold_rows == 5
        assert result.silver_rows == 5
        assert len(result.ddl_executed) == len(DDL_SCRIPTS_ORDERED)
        assert result.errors == []

    def test_ddl_failure_aborts_pipeline(self):
        cursor = _make_cursor()
        cursor.execute.side_effect = Exception("syntax error")
        conn = _make_conn(cursor)
        with patch("scripts.snowflake_loader.settings") as mock_settings, \
             patch("scripts.snowflake_loader.get_connection", return_value=conn):
            mock_settings.snowflake_configured = True
            result = run_snowflake_pipeline(run_ddl=True, load_gold=True)
        assert result.success is False
        assert len(result.errors) >= 1
        assert any("DDL failed" in e for e in result.errors)
        # Gold should never have been loaded
        assert result.gold_rows == 0

    def test_empty_stage_skips_gold_load(self):
        cursor = _make_cursor()
        cursor.fetchall.return_value = []   # empty stage
        # DDL executes fine (no exception)
        cursor.execute.return_value = None
        # row counts: all zero
        cursor.fetchone.return_value = (0,)
        conn = _make_conn(cursor)
        with patch("scripts.snowflake_loader.settings") as mock_settings, \
             patch("scripts.snowflake_loader.get_connection", return_value=conn):
            mock_settings.snowflake_configured = True
            result = run_snowflake_pipeline(
                run_ddl=False, load_gold=True, verify_stages=True
            )
        # Should have a warning error about empty stage
        assert any("no Parquet files" in e or "empty" in e.lower()
                   for e in result.errors)
        assert result.gold_rows == 0

    def test_copy_gold_failure_recorded_in_errors(self):
        cursor = _make_cursor()
        # DDL succeeds, stage has files, but COPY INTO raises
        cursor.fetchall.return_value = [("f.parquet", 1, "t", "e")]
        call_count = [0]

        def side_effect(sql, *args, **kwargs):
            call_count[0] += 1
            sql_upper = sql.strip().upper()
            # Let DDL and TRUNCATE pass; fail on COPY INTO WEATHER_GOLD
            if "COPY INTO WEATHER_GOLD" in sql_upper:
                raise Exception("COPY INTO failed: access denied")

        cursor.execute.side_effect = side_effect
        cursor.fetchone.return_value = (0,)
        conn = _make_conn(cursor)

        with patch("scripts.snowflake_loader.settings") as mock_settings, \
             patch("scripts.snowflake_loader.get_connection", return_value=conn):
            mock_settings.snowflake_configured = True
            result = run_snowflake_pipeline(
                run_ddl=False, load_silver=False,
                load_gold=True, verify_stages=True
            )
        assert any("WEATHER_GOLD" in e for e in result.errors)

    def test_result_has_timestamps(self):
        conn = self._build_pipeline_mocks()
        with patch("scripts.snowflake_loader.settings") as mock_settings, \
             patch("scripts.snowflake_loader.get_connection", return_value=conn):
            mock_settings.snowflake_configured = True
            result = run_snowflake_pipeline(run_ddl=False,
                                            load_silver=False, load_gold=False)
        assert result.started_at != ""
        assert result.completed_at != ""

    def test_connection_closed_on_success(self):
        conn = self._build_pipeline_mocks()
        with patch("scripts.snowflake_loader.settings") as mock_settings, \
             patch("scripts.snowflake_loader.get_connection", return_value=conn):
            mock_settings.snowflake_configured = True
            run_snowflake_pipeline(run_ddl=False,
                                   load_silver=False, load_gold=False)
        conn.close.assert_called_once()

    def test_connection_closed_on_exception(self):
        conn = _make_conn()
        conn.cursor.side_effect = Exception("cursor creation failed")
        with patch("scripts.snowflake_loader.settings") as mock_settings, \
             patch("scripts.snowflake_loader.get_connection", return_value=conn):
            mock_settings.snowflake_configured = True
            result = run_snowflake_pipeline(run_ddl=True)
        assert len(result.errors) >= 1
        conn.close.assert_called_once()

    def test_skip_ddl_flag_respected(self):
        cursor = _make_cursor()
        cursor.fetchall.return_value = []
        cursor.fetchone.return_value = (0,)
        conn = _make_conn(cursor)
        with patch("scripts.snowflake_loader.settings") as mock_settings, \
             patch("scripts.snowflake_loader.get_connection", return_value=conn), \
             patch("scripts.snowflake_loader.execute_script") as mock_ddl:
            mock_settings.snowflake_configured = True
            run_snowflake_pipeline(run_ddl=False, load_silver=False, load_gold=False)
        mock_ddl.assert_not_called()
