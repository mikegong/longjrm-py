"""DB-free tests for select()'s row locks: the options lock and lock_wait.

Both are written into the SQL text, so only fixed words get there. The one dialect
hook is ``Db._lock_clauses``: what follows the table name, and what ends the
statement. stream_select() takes the same options, and streams inside a transaction.
select_lock_test.py checks on a live server that the rows are locked.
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
# Db2 asks for the lock in its isolation clause, and spells skipping in its own words.
DB2 = {(lock, wait): f" with rs use and keep {lock} locks{tail}" for lock in ("update", "share")
       for wait, tail in {None: "", "nowait": " nowait", "skip_locked": " skip locked data"}.items()}
AT_THE_END["db2"] = DB2
WITHOUT_LOCKS = ("sqlite", "spark", "generic")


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


def test_db2_lock_comes_after_the_row_limit(db_of):
    sql = _sql(db_of("db2"), {"order_by": ["a"], "limit": 1, "offset": 2, "lock": "update", "lock_wait": "skip_locked"})
    assert sql == ("select a from t order by a OFFSET 2 ROWS FETCH FIRST 1 ROWS ONLY"
                   " with rs use and keep update locks skip locked data")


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


class _Cursor:
    """A cursor of _Conn: keeps what it is sent, and has no rows."""

    description, rowcount = [("a",)], 0

    def __init__(self, conn):
        self.conn = conn

    def execute(self, sql, params=None, **kwargs):
        if self.conn.refuses:
            raise RuntimeError("the statement is refused")
        self.conn.sent.append(sql if isinstance(sql, str) else sql.as_string(None))

    def fetchone(self):
        return None

    def close(self):
        pass


class _Conn:
    """A connection that keeps the statements it is sent and how each cursor was opened."""

    def __init__(self, autocommit=False):
        self.autocommit, self.opened, self.sent, self.refuses = autocommit, [], [], False

    def cursor(self, *args, **kwargs):
        self.opened.append(kwargs)
        return _Cursor(self)


@pytest.fixture
def stream_of(db_of):
    """An engine's Db on a _Conn, inside a transaction unless told otherwise."""
    def make(engine, in_transaction=True):
        db = db_of(engine)
        db.conn = _Conn()
        db.get_autocommit = lambda: not in_transaction
        return db
    return make


@pytest.mark.parametrize("engine,tail", [(engine, cases["update", "skip_locked"])
                                         for engine, cases in {**AT_THE_END, "sqlserver": SQLSERVER}.items()])
def test_a_stream_sends_the_statement_select_would(stream_of, engine, tail):
    db = stream_of(engine)
    assert list(db.stream_select("t", ["a"], None, {"limit": 0, "lock": "update", "lock_wait": "skip_locked"})) == []
    assert db.conn.sent[0] == "select a from t" + tail


@pytest.mark.parametrize("engine", [*AT_THE_END, "sqlserver"])
def test_a_locking_stream_is_refused_outside_a_transaction(db_of, engine):
    db = db_of(engine)          # its connection fails the test when it is touched
    db.get_autocommit = lambda: True
    stream = db.stream_select("t", ["a"], None, {"limit": 0, "lock": "update"})
    with pytest.raises(ValueError, match="needs a transaction"):
        next(stream)


def test_a_stream_without_a_lock_needs_no_transaction(stream_of):
    db = stream_of("postgres", in_transaction=False)
    assert list(db.stream_select("t", ["a"], None, {"limit": 0})) == [] and db.conn.sent[0] == "select a from t"


def test_postgres_streams_locked_rows_through_a_cursor_that_ends_with_the_transaction(stream_of):
    """FOR UPDATE is refused in a WITH HOLD cursor, which is what every other stream reads through."""
    held = {}
    for lock in ("update", None):
        db = stream_of("postgres")
        list(db.stream_select("t", ["a"], None, {"limit": 0, "lock": lock}))
        held[lock] = db.conn.opened[0]["withhold"]
    assert held == {"update": False, None: True}


def test_stream_select_tells_stream_query_that_it_locks(db_of):
    """stream_query is where a subclass looks at every streamed statement; one written before
    ``locking`` existed still gets the statements that do not lock."""
    db, calls = db_of("postgres"), []
    db.stream_query = lambda sql, values=None, **more: calls.append((sql, more))
    db.stream_select("t", ["a"], None, {"limit": 0, "lock": "share"})
    db.stream_select("t", ["a"], None, {"limit": 0})
    assert calls == [("select a from t for share", {"max_error_count": 0, "locking": True}),
                     ("select a from t", {"max_error_count": 0})]


def test_a_locking_stream_raises_when_its_statement_fails(stream_of):
    """Another stream reports it as a row with status -1; in a transaction the caller would carry on."""
    db = stream_of("mysql")
    db.conn.refuses = True
    assert list(db.stream_select("t", ["a"], None, {"limit": 0})) == [(0, {}, -1)]
    with pytest.raises(RuntimeError, match="the statement is refused"):
        list(db.stream_select("t", ["a"], None, {"limit": 0, "lock": "update", "lock_wait": "nowait"}))


def test_a_hand_written_locking_statement_streams_the_same_way(stream_of):
    db = stream_of("postgres")
    assert list(db.stream_query("select a from t for update", locking=True)) == []
    assert db.conn.opened[0]["withhold"] is False
    with pytest.raises(ValueError, match="needs a transaction"):
        next(stream_of("postgres", in_transaction=False).stream_query("select a from t for update", locking=True))


def test_lock_wait_needs_lock(db_of):
    with pytest.raises(ValueError, match="lock_wait needs lock"):
        _sql(db_of("postgres"), {"lock_wait": "nowait"})
