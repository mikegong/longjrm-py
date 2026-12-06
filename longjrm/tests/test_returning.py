"""DB-free tests for return_columns on insert() and update().

Engines whose supports_returning() is True hand the written rows back, each in
its own syntax. The rest raise NotImplementedError before any DB work: running
the statement without them still writes the row, and the result then said no
row was written -- MySQL's and SQLite's drivers fetch an empty list after an
INSERT, which read back as ``rows_inserted: 0``.
"""

import asyncio

import pytest

from longjrm.database.async_db import AsyncDb

SUPPORTED = ["postgres", "db2", "sqlserver"]
UNSUPPORTED = ["mysql", "sqlite", "oracle", "spark", "generic"]


@pytest.mark.parametrize("engine", UNSUPPORTED)
def test_update_refuses_return_columns_before_any_db_work(make_db, engine):
    with pytest.raises(NotImplementedError, match="UPDATE"):
        make_db(engine).update("t", {"a": 1}, {"id": 1}, return_columns=["id"])


@pytest.mark.parametrize("engine", UNSUPPORTED)
def test_insert_refuses_return_columns_before_any_db_work(make_db, engine):
    with pytest.raises(NotImplementedError, match="INSERT"):
        make_db(engine).insert("t", {"a": 1}, return_columns=["id"])


@pytest.mark.parametrize("engine", SUPPORTED + UNSUPPORTED)
def test_bulk_insert_refuses_return_columns(make_db, engine):
    # executemany returns no rows on any engine, RETURNING or not.
    with pytest.raises(NotImplementedError):
        make_db(engine).insert("t", [{"a": 1}, {"a": 2}], return_columns=["id"])


def test_refused_even_when_there_is_nothing_to_update(make_db):
    with pytest.raises(NotImplementedError):
        make_db("mysql").update("t", {}, {"id": 1}, return_columns=["id"])


@pytest.mark.parametrize("bad", ["id", ["id", ""], [1]])
def test_return_columns_must_be_a_list_of_names(make_db, bad):
    with pytest.raises(TypeError, match="return_columns"):
        make_db("postgres").update("t", {"a": 1}, {"id": 1}, return_columns=bad)


UPDATE_RETURNING_SQL = {
    "postgres": "UPDATE t SET a = %s, b = NULL where id = %s RETURNING id,a",
    "db2": "SELECT id, a FROM FINAL TABLE (UPDATE t SET a = ?, b = NULL where id = ?)",
    "sqlserver": "UPDATE t SET a = ?, b = NULL OUTPUT inserted.id, inserted.a where id = ?",
}


@pytest.mark.parametrize("engine,expected", UPDATE_RETURNING_SQL.items())
def test_update_returning_sql(make_db, engine, expected):
    sql, values = make_db(engine)._update_constructor("t", {"a": 1, "b": None}, {"id": 7}, ["id", "a"])
    assert sql == expected
    assert values == [1, 7]          # SET values, then WHERE values, on every engine


@pytest.mark.parametrize("engine", SUPPORTED)
def test_update_without_return_columns_is_a_plain_update(make_db, engine):
    db = make_db(engine)
    sql, _ = db._update_constructor("t", {"a": 1}, {"id": 7})
    assert sql == f"UPDATE t SET a = {db.placeholder} where id = {db.placeholder}"


def test_sqlserver_outputs_all_columns_for_star(make_db):
    sql, _ = make_db("sqlserver")._update_constructor("t", {"a": 1}, None, ["*"])
    assert sql == "UPDATE t SET a = ? OUTPUT inserted.*"


def test_update_reads_rows_back_only_when_asked(make_db, monkeypatch):
    db = make_db("postgres")
    calls = []
    monkeypatch.setattr(db, "query", lambda sql, values: calls.append(sql) or
                        {"status": 0, "message": "", "data": [{"id": 7}], "count": 1})
    monkeypatch.setattr(db, "execute", lambda sql, values: calls.append(sql) or
                        {"status": 0, "message": "", "data": [], "count": 1})

    result = db.update("t", {"a": 1}, {"id": 7}, return_columns=["id"])
    assert result["data"] == [{"id": 7}] and result["rows_updated"] == 1
    db.update("t", {"a": 1}, {"id": 7})
    assert calls == ["UPDATE t SET a = %s where id = %s RETURNING id",
                     "UPDATE t SET a = %s where id = %s"]


def test_async_update_forwards_return_columns(offline_client):
    # Dropping the argument on the way to the sync Db would run the UPDATE and
    # touch the connection; forwarding it reaches the engine's refusal.
    adb = AsyncDb(offline_client("sqlite"))
    with pytest.raises(NotImplementedError, match="UPDATE"):
        asyncio.run(adb.update("t", {"a": 1}, {"id": 1}, return_columns=["id"]))
