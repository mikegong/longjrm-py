"""Shared fixtures for the DB-free tests (``test_*.py``).

They build real ``Db`` subclasses around a connection that fails the test the
moment anything touches it, so a test can assert both the SQL an engine renders
and that a refused call raised before any DB work.
"""

import importlib

import pytest

from longjrm.config.config import JrmConfig
from longjrm.config.runtime import using_config

# engine -> (module under longjrm.database, class, driver the module imports or None)
ENGINES = {
    "postgres": ("postgres", "PostgresDb", "psycopg"),
    "mysql": ("mysql", "MySQLDb", "pymysql"),
    "sqlite": ("sqlite", "SqliteDb", None),
    "oracle": ("oracle", "OracleDb", None),
    "db2": ("db2", "Db2Db", "ibm_db"),
    "sqlserver": ("sqlserver", "SqlServerDb", None),
    "spark": ("spark", "SparkDb", None),
    "generic": ("generic", "GenericDb", None),
}


class UnusedConnection:
    """A driver connection that must never be used. SparkDb reads ``version`` on construction."""

    version = "3.5.0"

    def __getattr__(self, name):
        raise AssertionError(f"the connection was touched (.{name})")


@pytest.fixture
def offline_client():
    """Factory for a client dict around an UnusedConnection, with a JRM config set for the test."""
    with using_config(JrmConfig(_databases={}, data_fetch_limit=1000)):
        yield lambda engine: {"conn": UnusedConnection(), "database_type": engine,
                              "database_name": "test", "db_lib": None}


@pytest.fixture
def make_db(offline_client):
    """Factory for an engine's Db subclass; skips when the engine's driver is not installed."""
    def make(engine):
        module, cls_name, driver = ENGINES[engine]
        if driver:
            pytest.importorskip(driver)
        cls = getattr(importlib.import_module(f"longjrm.database.{module}"), cls_name)
        return cls(offline_client(engine))
    return make
