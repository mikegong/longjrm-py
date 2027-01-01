"""
The row locks of select() and stream_select(), checked against a live server with
two connections.

Run from the repository root:

    python -m longjrm.tests.select_lock_test
    python -m longjrm.tests.select_lock_test --db=db2

It runs on the databases in test_config/dbinfos.json whose engine is in ENGINES
below, and skips the others. The statement each engine is sent is held by
test_select_lock.py, without a server.
"""

import logging
import os
import sys

# Add the project root to Python path for development testing
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', '..'))

from longjrm.config.config import JrmConfig
from longjrm.config.runtime import configure
from longjrm.connection.pool import Pool
from longjrm.database import get_db
from longjrm.tests import test_utils

logging.disable(logging.ERROR)

TABLE = "test_select_lock"

# What each engine is expected to do.
#   goes_with: lock held on a row -> the locks another transaction can take on it meanwhile.
#   refused:   what the error of lock_wait "nowait" on a held row says.
#   patience:  bounds a lock wait, so that a wrong expectation fails instead of hanging. Oracle has none.
#   unpaged:   the engine locks no statement that limits its rows.
#   busy:      where a connection cannot run a statement while a stream on it is open, what the error says.
ENGINES = {
    "postgres": {
        "goes_with": {"update": set(), "no_key_update": {"key_share"}, "share": {"share", "key_share"},
                      "key_share": {"no_key_update", "share", "key_share"}},
        "refused": "LockNotAvailable",
        "patience": "SET lock_timeout = '10s'",
    },
    # An update lock leaves room for share locks, and for nothing else.
    "db2": {
        "goes_with": {"update": {"share"}, "share": {"update", "share"}},
        "refused": "SQL0911N",
        "patience": "SET CURRENT LOCK TIMEOUT 10",
    },
    "mysql": {
        "goes_with": {"update": set(), "share": {"share"}},
        "refused": "3572",
        "patience": "SET innodb_lock_wait_timeout = 10",
        "busy": "ran another statement while the stream was being read",
    },
    "mariadb": {
        "goes_with": {"update": set(), "share": {"share"}},
        "refused": "1205",
        "patience": "SET innodb_lock_wait_timeout = 10",
        "busy": "ran another statement while the stream was being read",
    },
    "oracle": {
        "goes_with": {"update": set()},
        "refused": "ORA-00054",
        "unpaged": True,
    },
    # An update lock leaves room for share locks here too.
    "sqlserver": {
        "goes_with": {"update": {"share"}, "share": {"update", "share"}},
        "refused": "1222",
        "patience": "SET LOCK_TIMEOUT 10000",
        "busy": "busy with results for another command",
    },
}
ENGINES["postgresql"] = ENGINES["postgres"]


def _db(tx, engine):
    db = get_db(tx.client)
    if "patience" in engine:
        db.execute(engine["patience"])
    return db


def _ids(db, **options):
    return [r["id"] for r in db.select(TABLE, ["id"], None, {"order_by": ["id"], **options})["data"]]


def _stream(db, **options):
    return db.stream_select(TABLE, ["id"], None, {"order_by": ["id"], "limit": 0, **options})


def _free(pool, engine):
    """The rows another transaction can lock right now."""
    with pool.transaction() as other:
        return _ids(_db(other, engine), lock="update", lock_wait="skip_locked")


def _error(fn):
    """The exception fn raises, as ``Name: message``, or "" when it raises none."""
    try:
        fn()
    except Exception as e:
        return f"{type(e).__name__}: {e}"
    return ""


def check_a_held_row_is_refused_or_skipped(pool, engine):
    with pool.transaction() as holder, pool.transaction() as other:
        _db(holder, engine).select(TABLE, ["id"], {"id": 1}, {"lock": "update"})
        db = _db(other, engine)
        assert _ids(db) == [1, 2, 3], "a plain read is not held up"
        assert _ids(db, lock="update", lock_wait="skip_locked") == [2, 3]
        if "unpaged" in engine:
            assert _error(lambda: _ids(db, lock="update", limit=1)).startswith("ValueError"), "refused before it is sent"
        else:
            assert _ids(db, lock="update", lock_wait="skip_locked", limit=1) == [2], "the next free row, not none"
        refused = _error(lambda: _ids(db, lock="update", lock_wait="nowait"))
        assert engine["refused"] in refused, f"nowait on a held row: {refused or 'no error'}"


def check_the_lock_ends_with_the_transaction(pool, engine):
    with pool.transaction() as tx:
        _ids(_db(tx, engine), lock="update")
    with pool.transaction() as tx:
        assert _ids(_db(tx, engine), lock="update", lock_wait="nowait") == [1, 2, 3]


def check_which_locks_go_together(pool, engine):
    """The engine's table of row-lock conflicts: every pair, one transaction each."""
    for held, friends in engine["goes_with"].items():
        for asked in engine["goes_with"]:
            with pool.transaction() as holder, pool.transaction() as other:
                _ids(_db(holder, engine), lock=held)
                got = _ids(_db(other, engine), lock=asked, lock_wait="skip_locked")
                assert got == ([1, 2, 3] if asked in friends else []), f"{asked} while {held} is held: {got}"


def check_a_stream_locks_the_rows_it_hands_out(pool, engine):
    with pool.transaction() as reader:
        stream = _stream(_db(reader, engine), lock="update")
        assert next(stream) == (1, {"id": 1}, 0)
        assert 1 not in _free(pool, engine), "the row in hand is locked"
        assert [row["id"] for _, row, _ in stream] == [2, 3]
        assert _free(pool, engine) == [], "all of them stay locked after the stream is read"
    assert _free(pool, engine) == [1, 2, 3], "until the reader's transaction ends"


def check_a_refused_stream_raises(pool, engine):
    """A stream that cannot take its locks fails as select() does, not with a row of status -1."""
    with pool.transaction() as holder, pool.transaction() as other:
        _db(holder, engine).select(TABLE, ["id"], {"id": 1}, {"lock": "update"})
        refused = _error(lambda: list(_stream(_db(other, engine), lock="update", lock_wait="nowait")))
        assert engine["refused"] in refused, f"a nowait stream on a held row: {refused or 'no error'}"


def _work_on_the_free_rows(pool, engine, read_first):
    """Row 2 is held by someone else; a worker streams the rest under lock and marks each. Returns v by id."""
    try:
        with pool.transaction() as holder:
            _db(holder, engine).select(TABLE, ["id"], {"id": 2}, {"lock": "update"})
            with pool.transaction() as worker:
                db = _db(worker, engine)
                stream = _stream(db, lock="update", lock_wait="skip_locked")
                for _, row, status in (list(stream) if read_first else stream):
                    assert status == 0
                    db.update(TABLE, {"v": 1}, {"id": row["id"]})
        with pool.client() as client:
            return {r["id"]: r["v"] for r in get_db(client).select(TABLE, ["id", "v"], None, {"limit": 0})["data"]}
    finally:
        with pool.client() as client:
            get_db(client).execute(f"UPDATE {TABLE} SET v = 0")


def check_a_stream_takes_the_free_rows_and_works_on_them(pool, engine):
    """What a locking stream is for: take what nobody holds, change each row, commit.

    Where the connection is busy until the stream is read, the rows are read first.
    """
    assert _work_on_the_free_rows(pool, engine, read_first="busy" in engine) == {1: 1, 2: 0, 3: 1}


def check_a_statement_on_a_busy_connection_is_not_lost_in_silence(pool, engine):
    """Writing while the stream is open must fail where it cannot work, and leave nothing half done."""
    if "busy" not in engine:
        return
    failed = _error(lambda: _work_on_the_free_rows(pool, engine, read_first=False))
    assert engine["busy"] in failed, f"a write during the stream: {failed or 'no error'}"
    with pool.client() as client:
        left = get_db(client).select(TABLE, ["id"], {"v": 1}, {"limit": 0})["data"]
    assert not left, f"the worker's transaction was rolled back, and these rows are still marked: {left}"


def check_a_locking_stream_needs_a_transaction(pool, engine):
    with pool.client() as client:
        db = get_db(client)
        assert _error(lambda: next(_stream(db, lock="update"))).startswith("ValueError: a stream that locks rows")
        assert [row["id"] for _, row, _ in _stream(db)] == [1, 2, 3], "a stream that does not lock needs none"
    assert _free(pool, engine) == [1, 2, 3]


CHECKS = [check_a_held_row_is_refused_or_skipped, check_the_lock_ends_with_the_transaction,
          check_which_locks_go_together, check_a_stream_locks_the_rows_it_hands_out, check_a_refused_stream_raises,
          check_a_stream_takes_the_free_rows_and_works_on_them,
          check_a_statement_on_a_busy_connection_is_not_lost_in_silence, check_a_locking_stream_needs_a_transaction]


def main():
    cfg = JrmConfig.from_files("test_config/jrm.config.json", "test_config/dbinfos.json")
    configure(cfg)
    failed = ran = 0
    for db_key, backend in test_utils.get_active_test_configs(cfg):
        db_cfg = cfg.require(db_key)
        engine = ENGINES.get(db_cfg.type)
        if engine is None:
            continue
        pool = Pool.from_config(db_cfg, backend)
        try:
            with pool.client() as client:
                db = get_db(client)
                test_utils.drop_table_silently(db, TABLE)
                db.execute(f"CREATE TABLE {TABLE} (id INTEGER NOT NULL PRIMARY KEY, v INTEGER NOT NULL)")
                db.insert(TABLE, [{"id": i, "v": 0} for i in (1, 2, 3)])
            for check in CHECKS:
                ran += 1
                try:
                    check(pool, engine)
                    print(f"  ok    {db_key} {backend.value} {check.__name__}")
                except Exception as e:
                    failed += 1
                    print(f"  FAIL  {db_key} {backend.value} {check.__name__}: {type(e).__name__}: {e}")
            with pool.client() as client:
                test_utils.drop_table_silently(get_db(client), TABLE)
        finally:
            pool.dispose()
    print(f"{ran - failed} of {ran} checks passed" if ran
          else f"no database of {', '.join(sorted(set(ENGINES) - {'postgresql'}))} in test_config/dbinfos.json")
    return 1 if failed or not ran else 0


if __name__ == "__main__":
    sys.exit(main())
