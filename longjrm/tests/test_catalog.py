"""The columns a table has, and emptying it (DB-free but for SQLite).

``table_columns`` and ``truncate`` give one call for what each engine spells its own way. Here is the statement each engine is sent; SQLite runs for real."""

import asyncio
import inspect
import sqlite3
from unittest.mock import MagicMock

import pytest

from longjrm.database import get_db
from longjrm.database.async_db import AsyncDb
from longjrm.database.db import Db
from longjrm.utils.sql import name_parts


class _Recorder:
    """A connection that keeps the statements it is sent and answers each with ``rows``."""

    def __init__(self, rows=(), columns=("COLUMN_NAME",)):
        self.sent, self.rows, self.description = [], list(rows), [(c,) for c in columns]
        self.rowcount = 7

    def cursor(self, *a, **kw):
        return self

    def execute(self, sql, values=None):
        self.sent.append((" ".join(sql.split()), list(values or [])))

    def fetchall(self):
        return self.rows

    def close(self):
        pass


@pytest.fixture
def recording(make_db):
    def build(engine, *answer, **kw):
        db = make_db(engine)
        db.conn = _Recorder(*answer, **kw)
        return db, db.conn
    return build


OF_A_TABLE = {
    "mysql": ("SELECT column_name AS column_name FROM information_schema.columns WHERE table_schema = %s AND "
              "table_name = %s ORDER BY ordinal_position", ["Dw", "Orders"]),
    "oracle": ("SELECT column_name AS column_name FROM all_tab_columns WHERE owner = :1 AND table_name = :2 "
               "ORDER BY column_id", ["DW", "ORDERS"]),
    "db2": ("SELECT colname AS column_name FROM syscat.columns WHERE tabschema = ? AND tabname = ? ORDER BY colno",
            ["DW", "ORDERS"]),
    "sqlserver": ("SELECT name AS column_name FROM sys.columns WHERE object_id = OBJECT_ID(?) ORDER BY column_id",
                  ["Dw.Orders"]),
    "postgres": ("SELECT attname AS column_name FROM pg_catalog.pg_attribute WHERE attrelid = to_regclass(%s) "
                 "AND attnum > 0 AND NOT attisdropped ORDER BY attnum", ["Dw.Orders"]),
}


@pytest.mark.parametrize("engine", OF_A_TABLE)
def test_the_columns_of_a_table_come_from_the_engines_catalog(recording, engine):
    db, conn = recording(engine, [("ID",), ("Amount",)])
    assert db.table_columns("Dw.Orders") == ["id", "amount"]
    [(sql, values)] = conn.sent
    expected, bound = OF_A_TABLE[engine]
    assert sql.lower() == expected.lower() and values == bound


@pytest.mark.parametrize("engine, here", [
    ("mysql", "table_schema = DATABASE() AND table_name = %s"),
    ("oracle", "owner = SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA') AND table_name = :1"),
    ("db2", "tabschema = CURRENT SCHEMA AND tabname = ?")])
def test_a_table_named_without_a_schema_is_looked_for_in_the_current_one(recording, engine, here):
    db, conn = recording(engine)
    assert db.table_columns("orders") == []
    [(sql, values)] = conn.sent
    assert here.lower() in sql.lower() and values == ["orders" if engine == "mysql" else "ORDERS"]


@pytest.mark.parametrize("engine, quoted", [("oracle", '"Dw"."My Orders"'), ("db2", '"Dw"."My Orders"'),
                                            ("mysql", "`Dw`.`My Orders`")])
def test_a_quoted_name_is_looked_for_as_written(recording, engine, quoted):
    db, conn = recording(engine)
    db.table_columns(quoted)
    assert conn.sent[0][1] == ["Dw", "My Orders"]


@pytest.mark.parametrize("engine", ["mysql", "oracle", "db2", "sqlserver", "sqlite"])
@pytest.mark.parametrize("name", ["", None, "a b", "t; DROP TABLE t", "a.b.c", "t'"])
def test_what_is_not_the_name_of_a_table_is_refused_before_any_work(make_db, engine, name):
    with pytest.raises(ValueError, match="Not a table name"):
        make_db(engine).table_columns(name)


def test_the_parts_of_a_name():
    assert name_parts('dw."My Orders"') == [("dw", False), ("My Orders", True)]
    assert name_parts("[dw].[t]") == [("dw", True), ("t", True)]


def test_a_generic_driver_does_not_guess_its_databases_catalog(make_db):
    """An empty answer would say the table is not there."""
    with pytest.raises(NotImplementedError, match="GenericDb"):
        make_db("generic").table_columns("t")


def test_spark_is_asked_through_its_own_catalog(make_db):
    db = make_db("spark")
    db.spark = MagicMock()
    db.spark.table.return_value.columns = ["ID", "Amount"]
    assert db.table_columns("dw.orders") == ["id", "amount"]
    db.spark.catalog.tableExists.return_value = False
    assert db.table_columns("dw.orders") == []


@pytest.mark.parametrize("engine, expected", [
    *((e, "TRUNCATE TABLE dw.t") for e in ("postgres", "mysql", "oracle", "sqlserver", "generic")),
    ("db2", "TRUNCATE TABLE dw.t IMMEDIATE"), ("sqlite", "DELETE FROM dw.t")])
def test_a_table_is_emptied(recording, engine, expected):
    db, conn = recording(engine)
    assert db.truncate("dw.t")["status"] == 0
    assert conn.sent == [(expected, [])]


@pytest.fixture
def client(offline_client):
    conn = sqlite3.connect(":memory:", check_same_thread=False)
    conn.execute("ATTACH DATABASE ':memory:' AS dw")
    conn.execute("CREATE TABLE dw.orders (Id INTEGER, amount NUMERIC)")
    conn.execute("CREATE TABLE plain (a, b)")
    return {**offline_client("sqlite"), "conn": conn}


def test_on_a_real_sqlite(client):
    sqlite = get_db(client)
    assert sqlite.table_columns("dw.orders") == sqlite.table_columns("DW.Orders") == ["id", "amount"]
    assert sqlite.table_columns("plain") == ["a", "b"]
    assert sqlite.table_columns("dw.plain") == sqlite.table_columns("nowhere") == []
    sqlite.insert("dw.orders", {"id": 1, "amount": 5})
    assert sqlite.truncate("dw.orders")["status"] == 0 and sqlite.select("dw.orders")["data"] == []


def test_the_async_wrapper_has_the_same_methods(client):
    async def main():
        db = AsyncDb(client)
        assert await db.table_columns("dw.orders") == ["id", "amount"]
        await db.insert("dw.orders", {"id": 3, "amount": 4})
        assert (await db.truncate("dw.orders"))["count"] == 1
    asyncio.run(main())
    for name in ("table_columns", "truncate"):
        assert inspect.signature(getattr(AsyncDb, name)) == inspect.signature(getattr(Db, name)), name
