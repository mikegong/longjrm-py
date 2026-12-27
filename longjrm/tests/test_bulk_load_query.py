"""bulk_load() from a query: the one statement each engine is sent (DB-free).

A query may start with a WITH clause. SQL Server takes the INSERT after it, before the main
SELECT, and the other engines before the whole query.
"""

import sqlite3

import pytest

from longjrm.database import get_db

WITH = "WITH x (id, n) AS (SELECT id, (SELECT 1) FROM s)"


class _Connection:
    """Keeps what is sent through it."""

    autocommit = True

    def __init__(self):
        self.sent, self.rowcount, self.description = [], 7, None

    def cursor(self, *args, **kwargs):
        return self

    def execute(self, sql, values=None):
        self.sent.append(sql)

    def close(self):
        pass


@pytest.fixture
def load(offline_client):
    def _load(engine, query, **info):
        conn = _Connection()
        result = get_db({**offline_client(engine), "conn": conn}).bulk_load(
            "dw.t", {"source": query, "source_type": "cursor", **info})
        assert (result["status"], result["count"]) == (0, 7)
        [statement] = conn.sent
        return statement
    return _load


@pytest.mark.parametrize("engine, insert", [
    ("postgres", "INSERT INTO dw.t"), ("mysql", "INSERT INTO dw.t"), ("sqlite", "INSERT INTO dw.t"),
    ("generic", "INSERT INTO dw.t"), ("oracle", "INSERT /*+ APPEND */ INTO dw.t")])
def test_the_insert_stands_before_the_whole_query(load, engine, insert):
    assert load(engine, f"{WITH} SELECT id, n FROM x") == f"{insert} {WITH} SELECT id, n FROM x"


@pytest.mark.parametrize("query, expected", [
    ("SELECT id, n FROM s", "{} SELECT id, n FROM s"),
    ("SELECT id, n FROM s WITH (NOLOCK) UNION ALL SELECT 1, 2", "{} SELECT id, n FROM s WITH (NOLOCK) UNION ALL SELECT 1, 2"),
    ("(SELECT id, n FROM s) UNION ALL SELECT 1, 2", "{} (SELECT id, n FROM s) UNION ALL SELECT 1, 2"),
    (f"{WITH} SELECT id, n FROM x", f"{WITH} {{}} SELECT id, n FROM x"),
    (f"{WITH}, y AS (SELECT * FROM x)\nselect id, n from y", f"{WITH}, y AS (SELECT * FROM x)\n{{}} select id, n from y"),
    # a word or a parenthesis in a comment, a string or a quoted name is none
    ("-- SELECT (\nWITH x AS (SELECT ')' AS [a) SELECT], '(' AS \"b(\" /* ) SELECT */ FROM s) SELECT * FROM x",
     "-- SELECT (\nWITH x AS (SELECT ')' AS [a) SELECT], '(' AS \"b(\" /* ) SELECT */ FROM s) {} SELECT * FROM x"),
    ("WITH x AS (SELECT 'it''s (' AS selected FROM s) SELECT selected FROM x",
     "WITH x AS (SELECT 'it''s (' AS selected FROM s) {} SELECT selected FROM x")])
def test_on_sql_server_it_stands_after_the_with_clause(load, query, expected):
    assert load("sqlserver", query) == expected.format("INSERT INTO dw.t")
    assert load("sqlserver", query, columns=["id", "n"]) == expected.format("INSERT INTO dw.t (id, n)")


def test_the_rows_arrive_on_a_real_sqlite(offline_client):
    conn = sqlite3.connect(":memory:")
    conn.executescript("CREATE TABLE s (id INTEGER); INSERT INTO s VALUES (3), (4); CREATE TABLE t (id INTEGER, n INTEGER)")
    done = get_db({**offline_client("sqlite"), "conn": conn}).bulk_load(
        "t", {"source": f"{WITH} SELECT id, n FROM x", "source_type": "cursor"})
    assert done["count"] == 2 and [tuple(row) for row in conn.execute("SELECT * FROM t")] == [(3, 1), (4, 1)]
