"""Tests for $and / $or / $not conditions inside one another.

A WHERE dict holds one "$or" key, so two OR groups are written as
{"$and": [{"$or": [...]}, {"$or": [...]}]}. Up to 0.6.1 an operator inside
another operator was taken for a column name: the statement read
"... AND $or = ?", with a dict as the value, and the database refused it.
"""

import sqlite3

import pytest

from longjrm.config.config import JrmConfig
from longjrm.config.runtime import using_config
from longjrm.database.sqlite import SqliteDb
from longjrm.utils.sql import build_where, where_parser

TWO_ORS = {"$and": [{"$or": [{"title": {"LIKE": "%tea%"}}, {"author": {"LIKE": "%tea%"}}]},
                    {"$or": [{"platform": "web"}, {"url": {"LIKE": "%web%"}}]}]}
AND_IN_OR = {"$or": [{"$and": [{"title": "tea"}, {"platform": "web"}]}, {"author": "li"}]}


@pytest.mark.parametrize("where, clause, values", [
    (TWO_ORS, "((title LIKE ? OR author LIKE ?) AND (platform = ? OR url LIKE ?))",
     ["%tea%", "%tea%", "web", "%web%"]),
    (AND_IN_OR, "((title = ? AND platform = ?) OR author = ?)", ["tea", "web", "li"]),
    ({"$not": {"$or": [{"title": "tea"}, {"author": None}]}}, "NOT ((title = ? OR author is null))", ["tea"]),
    ({"$or": [{"$in": {"id": [1, 2]}}, {"$nin": {"platform": ["web"]}}]},
     "(id IN (?, ?) OR platform NOT IN (?))", [1, 2, "web"]),
    ({"$or": [{"$and": [{"$or": [{"a": 1}, {"b": 2}]}, {"c": 3}]}, {"d": 4}]},
     "(((a = ? OR b = ?) AND c = ?) OR d = ?)", [1, 2, 3, 4]),
    ({"id": 9, **TWO_ORS, "n": {">": 5}},
     "id = ? and ((title LIKE ? OR author LIKE ?) AND (platform = ? OR url LIKE ?)) and n > ?",
     [9, "%tea%", "%tea%", "web", "%web%", 5]),
])
def test_operators_nest(where, clause, values):
    assert where_parser(where, "?") == (" where " + clause, values)


def test_inline_values_nest_too():
    assert where_parser(AND_IN_OR, "?", inline=True) == (
        " where ((title = 'tea' AND platform = 'web') OR author = 'li')", [])


def test_a_list_of_conditions_may_hold_operators():
    """The conditions of merge_select()."""
    clause, values = build_where([{"id": {">": 1}}, {"$or": [{"a": 1}, {"b": 2}]}], "?")
    assert "(id > ? AND (a = ? OR b = ?))" in clause and values == [1, 1, 2]


@pytest.mark.parametrize("where", [{"$or": [{"$xor": [{"a": 1}]}]}, {"$and": [{"$or": {"a": 1}}]}])
def test_a_wrong_operator_inside_another_is_refused(where):
    with pytest.raises(ValueError):
        where_parser(where, "?")


@pytest.fixture
def db():
    conn = sqlite3.connect(":memory:")
    conn.executescript("""
        CREATE TABLE t (id INTEGER, title TEXT, author TEXT, platform TEXT, url TEXT);
        INSERT INTO t VALUES (1, 'tea', 'wu', 'web', ''), (2, 'tea', 'wu', 'app', ''), (3, 'rice', 'tea house', 'app',
            'https://web/3'), (4, 'rice', 'wu', 'web', ''), (5, 'rice', 'li', 'app', '');
    """)
    with using_config(JrmConfig({})):
        yield SqliteDb({"conn": conn, "database_type": "sqlite", "database_name": ":memory:", "db_lib": "sqlite3"})
    conn.close()


@pytest.mark.parametrize("where, ids", [(TWO_ORS, [1, 3]), (AND_IN_OR, [1, 5]),
                                        ({"$not": {"$or": [{"title": "tea"}, {"author": "li"}]}}, [3, 4])])
def test_the_rows_are_the_right_ones(db, where, ids):
    rows = db.select("t", ["id"], where, {"order_by": ["id"]})["data"]
    assert [row["id"] for row in rows] == ids
