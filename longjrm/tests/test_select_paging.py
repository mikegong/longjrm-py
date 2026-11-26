"""DB-free tests for select()'s options: group_by, order_by, limit, offset.

The statement is assembled once, in ``Db._construct_select_sql``; the one dialect
hook is ``_paging_clauses``, the part that limits rows. The tests go through
``_select_constructor`` -- the path ``select()`` and ``stream_select()`` take --
so what they assert is the SQL text handed to the driver. A falsy limit or
offset renders no clause: that is how callers ask for an unbounded read.
"""

import pytest

_LIMIT_OFFSET = {(10, 0): " limit 10", (10, 20): " limit 10 offset 20", (0, 20): " offset 20"}
_FETCH_FIRST = {(10, 0): " FETCH FIRST 10 ROWS ONLY",
                (10, 20): " OFFSET 20 ROWS FETCH FIRST 10 ROWS ONLY",
                (0, 20): " OFFSET 20 ROWS"}

# engine -> {(limit, offset): what follows "... order by a"}
PAGING = {
    "postgres": _LIMIT_OFFSET,
    "spark": _LIMIT_OFFSET,
    "generic": _LIMIT_OFFSET,
    # OFFSET needs a LIMIT on these two; each has its own "no upper bound".
    "mysql": {**_LIMIT_OFFSET, (0, 20): " limit 18446744073709551615 offset 20"},
    "sqlite": {**_LIMIT_OFFSET, (0, 20): " limit -1 offset 20"},
    "oracle": _FETCH_FIRST,
    "db2": _FETCH_FIRST,
    # Without an offset SQL Server keeps TOP (see below); with one it is the SQL:2008 form.
    "sqlserver": {k: v for k, v in _FETCH_FIRST.items() if k[1]},
}


def _sql(db, options, columns=("a",), where=None):
    sql, _ = db._select_constructor("t", list(columns), where, options)
    return sql


@pytest.mark.parametrize("engine,limit,offset,tail", [
    (engine, limit, offset, tail)
    for engine, cases in PAGING.items() for (limit, offset), tail in cases.items()])
def test_paging_clause(make_db, engine, limit, offset, tail):
    sql = _sql(make_db(engine), {"order_by": ["a"], "limit": limit, "offset": offset})
    assert sql == "select a from t order by a" + tail


@pytest.mark.parametrize("engine", list(PAGING))
@pytest.mark.parametrize("limit,offset", [(0, 0), (None, None)])
def test_falsy_limit_and_offset_render_no_clause(make_db, engine, limit, offset):
    assert _sql(make_db(engine), {"order_by": ["a"], "limit": limit, "offset": offset}) \
        == "select a from t order by a"


def test_sqlserver_uses_top_without_offset(make_db):
    assert _sql(make_db("sqlserver"), {"limit": 10}) == "select TOP 10 a from t"


def test_sqlserver_offset_requires_order_by(make_db):
    with pytest.raises(ValueError, match="order_by"):
        _sql(make_db("sqlserver"), {"limit": 10, "offset": 20})


def test_group_by_sits_between_where_and_order_by(make_db):
    sql, values = make_db("generic")._select_constructor(
        "t", ["dept", "COUNT(*) AS n"], {"active": 1},
        {"group_by": ["dept"], "order_by": ["n DESC"], "limit": 5})
    assert sql == "select dept, COUNT(*) AS n from t where active = %s group by dept order by n DESC limit 5"
    assert values == [1]


def test_omitted_options_apply_data_fetch_limit(make_db):
    db = make_db("postgres")
    assert _sql(db, None) == "select a from t limit 1000"
    assert _sql(db, {}) == "select a from t"           # options given: only what they say


@pytest.mark.parametrize("key", ["limit", "offset"])
@pytest.mark.parametrize("bad,exc", [("10", TypeError), ("10; drop table t", TypeError),
                                     (1.5, TypeError), (True, TypeError), (-1, ValueError)])
def test_limit_and_offset_must_be_non_negative_ints(make_db, key, bad, exc):
    with pytest.raises(exc, match=key):
        _sql(make_db("postgres"), {key: bad})


def test_any_integral_type_is_accepted(make_db):
    class Count:                     # stands in for numpy.int64 and the like
        def __index__(self):
            return 3
    assert _sql(make_db("postgres"), {"limit": Count()}) == "select a from t limit 3"


@pytest.mark.parametrize("key", ["group_by", "order_by"])
@pytest.mark.parametrize("bad", ["a", ["a", ""], ["a", 1], {"a": 1}])
def test_group_by_and_order_by_must_be_lists_of_strings(make_db, key, bad):
    # A bare string used to be joined character by character: "name" -> "n, a, m, e".
    with pytest.raises(TypeError, match=key):
        _sql(make_db("postgres"), {key: bad})
