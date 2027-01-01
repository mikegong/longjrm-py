"""The SQLAlchemy backend builds its engine from a URL that only names the dialect (DB-free).

The connections come from LongJRM's own connector, through ``creator``, so the URL
carries no host and no account. ibm_db_sa 0.5 refuses a URL without a database
all the same, and a Db2 pool on this backend could not be built. Its entry in
driver_map.json now gives the URL a name, which nothing connects to.
"""

import pytest

from longjrm.config.config import DatabaseConfig, JrmConfig
from longjrm.config.runtime import using_config
from longjrm.connection.driver_registry import sa_minimal_url
from longjrm.connection.pool import Pool, PoolBackend


def test_only_db2_gets_a_database_in_its_url():
    assert sa_minimal_url("db2") == "ibm_db_sa:///unused"
    assert sa_minimal_url("postgres") == "postgresql+psycopg://"
    assert sa_minimal_url("sqlite") == "sqlite://"


def test_a_db2_pool_on_sqlalchemy_can_be_built():
    pytest.importorskip("sqlalchemy")
    pytest.importorskip("ibm_db_sa")
    db_cfg = DatabaseConfig(type="db2", host="nowhere.invalid", port=1, user="u", password="p", database="d")
    with using_config(JrmConfig(_databases={"d": db_cfg})):
        Pool.from_config(db_cfg, PoolBackend.SQLALCHEMY).dispose()      # the engine is built; no connection is made
