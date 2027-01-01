"""DB-free tests for select()'s row locks: the options lock and lock_wait.

Both are written into the SQL text, so only fixed words get there. The one dialect
hook is ``Db._lock_clauses``: what follows the table name, and what ends the
statement. select_lock_test.py checks on a live PostgreSQL that the rows are locked.
"""

import pytest

LOCKS = ("update", "no_key_update", "share", "key_share")

# engine -> {(lock, lock_wait): what the lock adds}. A lock missing here is one the engine does not have.
_WAITS = {None: "", "nowait": " nowait", "skip_locked": " skip locked"}


def _suffixes(**locks):
    return {(lock, wait): f" {sql}{tail}" for lock, sql in locks.items() for wait, tail in _WAITS.items()}


AT_THE_END = {
    "postgres": _suffixes(update="for update", no_key_update="for no key update",
                          share="for share", key_share="for key share"),
    "mysql": _suffixes(update="for update", share="for share"),
    "mariadb": _suffixes(update="for update", share="lock in share mode"),
    "oracle": _suffixes(update="for update"),
}
SQLSERVER = {
    ("update", None): " with (updlock, rowlock)",
    ("update", "nowait"): " with (updlock, rowlock, nowait)",
    ("update", "skip_locked"): " with (updlock, rowlock, readpast)",
    ("share", None): " with (repeatableread, rowlock)",
    ("share", "nowait"): " with (repeatableread, rowlock, nowait)",
    ("share", "skip_locked"): " with (repeatableread, rowlock, readpast)",
}
WITHOUT_LOCKS = ("sqlite", "spark", "generic", "db2")


@pytest.fixture
def db_of(make_db):
    """make_db, and MariaDB, which is the MySQL class told apart by its database_type."""
    def make(engine):
        db = make_db("mysql" if engine == "mariadb" else engine)
        db.database_type = engine
        return db
    return make


def _sql(db, options, where=None):
    return db._select_constructor("t", ["a"], where, options)[0]


@pytest.mark.parametrize("engine,lock,wait,tail", [
    (engine, lock, wait, tail) for engine, cases in AT_THE_END.items() for (lock, wait), tail in cases.items()])
def test_lock_ends_the_statement(db_of, engine, lock, wait, tail):
    sql = _sql(db_of(engine), {"order_by": ["a"], "lock": lock, "lock_wait": wait}, {"b": None})
    assert sql == "select a from t where b is null order by a" + tail


@pytest.mark.parametrize("lock,wait,hint", [(*key, hint) for key, hint in SQLSERVER.items()])
def test_sqlserver_lock_is_a_table_hint(db_of, lock, wait, hint):
    sql = _sql(db_of("sqlserver"), {"limit": 5, "lock": lock, "lock_wait": wait}, {"b": None})
    assert sql == f"select TOP 5 a from t{hint} where b is null"


@pytest.mark.parametrize("engine", ["postgres", "mysql", "mariadb"])
def test_lock_comes_after_the_row_limit(db_of, engine):
    sql = _sql(db_of(engine), {"order_by": ["a"], "limit": 1, "offset": 2, "lock": "update", "lock_wait": "skip_locked"})
    assert sql == "select a from t order by a limit 1 offset 2 for update skip locked"


@pytest.mark.parametrize("engine,lock", [
    (engine, lock) for engine, cases in {**AT_THE_END, "sqlserver": SQLSERVER}.items()
    for lock in LOCKS if (lock, None) not in cases])
def test_a_lock_the_engine_does_not_have_is_refused(db_of, engine, lock):
    with pytest.raises(ValueError, match=f"no row lock '{lock}'"):
        _sql(db_of(engine), {"lock": lock})


@pytest.mark.parametrize("engine", WITHOUT_LOCKS)
@pytest.mark.parametrize("lock", LOCKS)
def test_engines_without_row_locks_refuse_all_of_them(db_of, engine, lock):
    with pytest.raises(NotImplementedError, match=engine):
        _sql(db_of(engine), {"lock": lock})


@pytest.mark.parametrize("paging", [{"limit": 1}, {"offset": 1}])
def test_oracle_refuses_a_lock_with_a_row_limit(db_of, paging):
    with pytest.raises(ValueError, match="limit"):
        _sql(db_of("oracle"), {"lock": "update", **paging})
    assert _sql(db_of("oracle"), {"lock": "update", "limit": 0}) == "select a from t for update"


@pytest.mark.parametrize("engine", [*AT_THE_END, "sqlserver", *WITHOUT_LOCKS])
def test_no_lock_changes_nothing(db_of, engine):
    assert _sql(db_of(engine), {"lock": None, "lock_wait": None}) == _sql(db_of(engine), {}) == "select a from t"


@pytest.mark.parametrize("key", ["lock", "lock_wait"])
@pytest.mark.parametrize("bad,exc", [("UPDATE", ValueError), ("", ValueError), ("update; drop table t", ValueError),
                                     (True, TypeError), (["update"], TypeError)])
def test_only_the_listed_words_are_accepted(db_of, key, bad, exc):
    with pytest.raises(exc, match=key):
        _sql(db_of("postgres"), {"lock": "update", key: bad})


def test_stream_select_refuses_a_lock_before_any_row_is_asked_for(db_of):
    with pytest.raises(ValueError, match="stream_select cannot lock"):
        db_of("postgres").stream_select("t", ["a"], None, {"lock": "update"})


def test_lock_wait_needs_lock(db_of):
    with pytest.raises(ValueError, match="lock_wait needs lock"):
        _sql(db_of("postgres"), {"lock_wait": "nowait"})
