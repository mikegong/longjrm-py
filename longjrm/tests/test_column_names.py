"""Tests for the rule that a data key is always a column name.

The keys of the data given to insert(), update() and merge() are written into
the statement as column names, because a name cannot be bound as a parameter.
A key that is more than a name would run as SQL, so it is refused before any
DB work, on every engine. Whether a name is a real column is left to the
database.
"""

import io
import sqlite3

import pytest

from longjrm import Raw
from longjrm.config.config import JrmConfig
from longjrm.config.runtime import using_config
from longjrm.database.sqlite import SqliteDb
from longjrm.utils.sql import check_column_names

ENGINES = ["postgres", "mysql", "sqlite", "oracle", "db2", "sqlserver", "spark", "generic"]
MERGE_INTO = ["oracle", "db2", "sqlserver", "spark"]

# A request body passed on as data. As a key it sets one column from a
# subquery and leaves the bound value to a second, real column.
HOSTILE = "title = (SELECT email FROM users LIMIT 1), folder"

NAMES = [
    "title", "_id", "Title2", "姓名",
    "amt$", "cust#", "a@b",                     # Db2, Oracle and SQL Server allow these
    "n.title", "s.n.title",
    '"Mixed Case"', '"order"', "`order`", "[order]", '"a.b"', 'n."Title"',
]

NOT_NAMES = [
    HOSTILE,
    "a, b", "a b", "a=b", "a;b", "(a)", "a)", "a--", "a/*", "a'", "'a'", "*",
    "", " a", "a ", "a\n", "1a", "$a", "#a", "@a",
    ".a", "a.", "a..b",
    '"a', 'a"', '"a"b"', '""', '"a\\"', '"a\nb"',
    "`a`b`", "[a]b]", "[a",
    "a%s", "a?", ":a",
]


@pytest.mark.parametrize("name", NAMES)
def test_a_name_is_accepted(name):
    check_column_names([name])


@pytest.mark.parametrize("name", NOT_NAMES)
def test_anything_else_is_refused(name):
    with pytest.raises(ValueError, match="Not a column name"):
        check_column_names([name])


@pytest.mark.parametrize("key", [1, None, b"title", ("title",)])
def test_a_key_that_is_not_a_string_is_refused(key):
    with pytest.raises(ValueError, match="Not a column name"):
        check_column_names([key])


def test_several_lists_are_checked_and_none_is_skipped():
    check_column_names(["a"], None, {"b": 1}, ())
    with pytest.raises(ValueError, match="Not a column name"):
        check_column_names(["a"], None, {HOSTILE: 1})


def test_a_long_key_is_cut_short_in_the_message():
    with pytest.raises(ValueError) as refused:
        check_column_names(["x " * 5000])
    assert len(str(refused.value)) < 500


def _db(make_db, engine):
    db = make_db(engine)
    if engine == "spark":
        db._delta_enabled = True        # as if delta-spark were installed
    return db


@pytest.mark.parametrize("engine", ENGINES)
def test_insert_refuses_a_key_that_is_not_a_name(make_db, engine):
    db = _db(make_db, engine)
    with pytest.raises(ValueError, match="Not a column name"):
        db.insert("notes", {"id": 1, HOSTILE: "inbox"})
    with pytest.raises(ValueError, match="Not a column name"):
        db.insert("notes", [{"id": 1, HOSTILE: "inbox"}, {"id": 2, HOSTILE: "inbox"}])


@pytest.mark.parametrize("engine", ENGINES)
def test_update_refuses_a_key_that_is_not_a_name(make_db, engine):
    with pytest.raises(ValueError, match="Not a column name"):
        _db(make_db, engine).update("notes", {HOSTILE: "inbox"}, {"id": 1})


@pytest.mark.parametrize("engine", ENGINES)
def test_merge_refuses_a_key_that_is_not_a_name(make_db, engine):
    db = _db(make_db, engine)
    with pytest.raises(ValueError, match="Not a column name"):
        db.merge("notes", {"id": 1, HOSTILE: "inbox"}, ["id"])
    with pytest.raises(ValueError, match="Not a column name"):
        db.merge("notes", [{"id": 1, HOSTILE: "inbox"}], ["id"])


@pytest.mark.parametrize("engine", [e for e in ENGINES if e != "spark"])   # Spark has no bulk_update
def test_bulk_update_refuses_a_key_that_is_not_a_name(make_db, engine):
    with pytest.raises(ValueError, match="Not a column name"):
        _db(make_db, engine).bulk_update("notes", [{"id": 1, HOSTILE: "inbox"}], ["id"])


@pytest.mark.parametrize("engine", MERGE_INTO)
def test_merge_refuses_an_update_column_that_is_not_a_name(make_db, engine):
    with pytest.raises(ValueError, match="Not a column name"):
        _db(make_db, engine).merge(
            "notes", [{"id": 1, "title": "a"}], ["id"], update_columns=[HOSTILE])


@pytest.mark.parametrize("engine", ["db2", "spark"])
def test_merge_refuses_a_key_column_that_is_not_a_name(make_db, engine):
    # These two write key_columns without looking them up in the data; the
    # other engines refuse a key column the data does not have.
    with pytest.raises(ValueError, match="Not a column name"):
        _db(make_db, engine).merge("notes", [{"id": 1, "title": "a"}], ["id) OR (1 = 1"])


def test_names_reach_the_statement_as_written(make_db):
    sql, values = make_db("postgres")._update_constructor(
        "notes n",
        {"title": "a", '"Mixed Case"': 1, "n.folder": None, "seen_at": Raw("NOW()")},
        {"id": 7})
    assert sql == ('UPDATE notes n SET title = %s, "Mixed Case" = %s, n.folder = NULL, '
                   'seen_at = NOW() where id = %s')
    assert values == ["a", 1, 7]


@pytest.fixture
def notes_db():
    """An in-memory SQLite database with one note and another user's email."""
    with using_config(JrmConfig(_databases={}, data_fetch_limit=1000)):
        conn = sqlite3.connect(":memory:", check_same_thread=False)
        db = SqliteDb({"conn": conn, "database_type": "sqlite",
                       "database_name": ":memory:", "db_lib": None})
        db.execute("CREATE TABLE users (email TEXT)")
        db.execute("CREATE TABLE notes (id INTEGER PRIMARY KEY, title TEXT, folder TEXT)")
        db.insert("users", {"email": "someone.else@example.com"})
        db.insert("notes", {"id": 1, "title": "mine", "folder": "inbox"})
        yield db
        conn.close()


def _notes(db):
    return db.select("notes", options={"order_by": ["id"]})["data"]


def test_a_key_cannot_carry_a_subquery(notes_db):
    # Written into the statement, the key would make it
    #   UPDATE notes SET title = (SELECT email FROM users LIMIT 1), folder = ? where id = ?
    # which is valid SQL and copies another user's email into the caller's own row.
    with pytest.raises(ValueError, match="Not a column name"):
        notes_db.update("notes", {HOSTILE: "inbox"}, {"id": 1})
    with pytest.raises(ValueError, match="Not a column name"):
        notes_db.merge("notes", {"id": 1, HOSTILE: "inbox"}, ["id"])
    with pytest.raises(ValueError, match="Not a column name"):
        notes_db.insert("notes", {"id": 2, "title) SELECT 2, email FROM users --": "x"})
    assert _notes(notes_db) == [{"id": 1, "title": "mine", "folder": "inbox"}]


def test_a_later_record_cannot_change_a_bulk_merge(notes_db):
    # The statement is built from the first record. A record that would build
    # a different one is refused before anything runs.
    with pytest.raises(ValueError, match="different SQL"):
        notes_db.merge("notes", [{"id": 2, "title": "a"}, {"id": 3, HOSTILE: "x"}], ["id"])
    assert _notes(notes_db) == [{"id": 1, "title": "mine", "folder": "inbox"}]


def test_a_file_header_cannot_carry_sql(notes_db):
    # bulk_load takes the column names from the first line of the file when
    # header=True and no columns are given.
    source = io.StringIO("id,title) SELECT 2, email FROM users --\n2,x\n")
    with pytest.raises(ValueError, match="Not a column name"):
        notes_db.bulk_load("notes", {"source": source, "header": True})
    assert _notes(notes_db) == [{"id": 1, "title": "mine", "folder": "inbox"}]


def test_plain_and_quoted_names_are_written(notes_db):
    notes_db.update("notes", {"title": "a", '"folder"': "b"}, {"id": 1})
    notes_db.merge("notes", {"id": 2, "[title]": "c", "`folder`": "d"}, ["id"])
    notes_db.insert("notes", [{"id": 3, '"title"': "e", "folder": "f"}])
    assert _notes(notes_db) == [
        {"id": 1, "title": "a", "folder": "b"},
        {"id": 2, "title": "c", "folder": "d"},
        {"id": 3, "title": "e", "folder": "f"},
    ]
