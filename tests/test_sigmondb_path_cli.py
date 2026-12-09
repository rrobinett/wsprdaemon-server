"""python -m sigmondb path: the table swap and the hourly rewrite.  No ClickHouse."""
import os
import sys
from datetime import datetime

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from sigmondb import cli  # noqa: E402


class Result:
    def __init__(self, rows):
        self.result_rows = rows


class FakeClient:
    """Answers the swap's two probes; records commands and inserts."""

    def __init__(self, has_new_shape, n_rows):
        self.has_new_shape, self.n_rows = has_new_shape, n_rows
        self.commands, self.inserts = [], []

    def query(self, sql, parameters=None, query_tz=None):
        if "system.columns" in sql:
            return Result([[1 if self.has_new_shape else 0]])
        if "system.tables" in sql:
            return Result([[1]])
        if "count()" in sql and "sigmondb.path" in sql:
            return Result([[self.n_rows]])
        return Result([])

    def command(self, sql):
        self.commands.append(sql)

    def insert(self, table, data, column_names=None):
        self.inserts.append((table, len(data)))


def test_an_empty_old_path_table_gets_dropped():
    c = FakeClient(has_new_shape=False, n_rows=0)
    assert cli.retire_old_path(c) is True
    assert c.commands == ["DROP TABLE sigmondb.path"]


def test_an_old_path_table_holding_rows_is_refused():
    c = FakeClient(has_new_shape=False, n_rows=3)
    with pytest.raises(RuntimeError, match="holds 3 rows"):
        cli.retire_old_path(c)
    assert c.commands == []


def test_the_new_path_table_stays():
    c = FakeClient(has_new_shape=True, n_rows=9)
    assert cli.retire_old_path(c) is False
    assert c.commands == []


def test_rewrite_deletes_exactly_the_hours_it_writes():
    c = FakeClient(has_new_shape=True, n_rows=0)
    hours = [datetime(2026, 12, 9, 2), datetime(2026, 12, 9, 3)]
    cli.delete_path_hours(c, hours)
    assert c.commands == ["DELETE FROM sigmondb.path WHERE time IN "
                          "('2026-12-09 02:00:00', '2026-12-09 03:00:00')"]


def test_path_verb_takes_hours_and_out():
    a = cli.build_parser().parse_args(["path", "--hours", "6", "--out", "x.jsonl"])
    assert a.hours == 6 and a.out == "x.jsonl" and a.fn is cli.cmd_path
    assert cli.build_parser().parse_args(["path"]).hours == 3
