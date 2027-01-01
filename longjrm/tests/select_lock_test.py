"""
select()'s row locks, checked against a live PostgreSQL with two connections.

Run from the repository root:

    python -m longjrm.tests.select_lock_test
    python -m longjrm.tests.select_lock_test --db=postgres

Databases of another type in test_config/dbinfos.json are skipped. The statement
each engine is sent is held by test_select_lock.py, without a server.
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


def _ids(db, **options):
    return [r["id"] for r in db.select(TABLE, ["id"], None, {"order_by": ["id"], **options})["data"]]


def _error(fn):
    """The name of the exception fn raises, or None."""
    try:
        fn()
    except Exception as e:
        return type(e).__name__
    return None


def check_a_held_row_is_refused_or_skipped(pool):
    with pool.transaction() as holder, pool.transaction() as other:
        get_db(holder.client).select(TABLE, ["id"], {"id": 1}, {"lock": "update"})
        db = get_db(other.client)
        assert _ids(db) == [1, 2, 3], "a plain read is not held up"
        assert _ids(db, lock="update", lock_wait="skip_locked") == [2, 3]
        assert _ids(db, lock="update", lock_wait="skip_locked", limit=1) == [2], "the next free row, not none"
        assert _error(lambda: _ids(db, lock="update", lock_wait="nowait")) == "LockNotAvailable"


def check_the_lock_ends_with_the_transaction(pool):
    with pool.transaction() as tx:
        _ids(get_db(tx.client), lock="update")
    with pool.transaction() as tx:
        assert _ids(get_db(tx.client), lock="update", lock_wait="nowait") == [1, 2, 3]


def check_which_locks_go_together(pool):
    """PostgreSQL's table of row-level lock conflicts: every pair, one transaction each."""
    goes_with = {"update": set(), "no_key_update": {"key_share"}, "share": {"share", "key_share"},
                 "key_share": {"no_key_update", "share", "key_share"}}
    for held, friends in goes_with.items():
        for asked in goes_with:
            with pool.transaction() as holder, pool.transaction() as other:
                _ids(get_db(holder.client), lock=held)
                got = _ids(get_db(other.client), lock=asked, lock_wait="skip_locked")
                assert got == ([1, 2, 3] if asked in friends else []), f"{asked} while {held} is held: {got}"


CHECKS = [check_a_held_row_is_refused_or_skipped, check_the_lock_ends_with_the_transaction,
          check_which_locks_go_together]


def main():
    cfg = JrmConfig.from_files("test_config/jrm.config.json", "test_config/dbinfos.json")
    configure(cfg)
    failed = ran = 0
    for db_key, backend in test_utils.get_active_test_configs(cfg):
        db_cfg = cfg.require(db_key)
        if db_cfg.type not in ("postgres", "postgresql"):
            continue
        pool = Pool.from_config(db_cfg, backend)
        try:
            with pool.client() as client:
                db = get_db(client)
                test_utils.drop_table_silently(db, TABLE)
                db.execute(f"CREATE TABLE {TABLE} (id INTEGER PRIMARY KEY)")
                db.insert(TABLE, [{"id": i} for i in (1, 2, 3)])
            for check in CHECKS:
                ran += 1
                try:
                    check(pool)
                    print(f"  ok    {db_key} {backend.value} {check.__name__}")
                except Exception as e:
                    failed += 1
                    print(f"  FAIL  {db_key} {backend.value} {check.__name__}: {type(e).__name__}: {e}")
            with pool.client() as client:
                test_utils.drop_table_silently(get_db(client), TABLE)
        finally:
            pool.dispose()
    print(f"{ran - failed} of {ran} checks passed" if ran else "no PostgreSQL in test_config/dbinfos.json")
    return 1 if failed or not ran else 0


if __name__ == "__main__":
    sys.exit(main())
