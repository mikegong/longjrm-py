"""How a PostgreSQL stream asks the server for its rows (DB-free).

A server-side cursor's fetchone() is one round trip to the server, so a stream read that way
spent most of its time waiting for the network. The rows are fetched many at a time, and a row
Python cannot hold is still an error of that row alone. stream_test.py runs the same against a
live server.
"""

import re

import pytest

psycopg = pytest.importorskip("psycopg")

from longjrm.database.postgres import PostgresDb  # noqa: E402


class _Server:
    """A connection whose server-side cursor stands on ``rows``. An exception among them is a
    row that cannot be turned into Python values."""

    def __init__(self, rows):
        self.rows, self.at, self.fetches, self.open = rows, 0, [], 0

    def cursor(self, name=None, row_factory=None, withhold=False):
        return _ServerCursor(self, name) if name else _ClientCursor(self)

    def fetch(self, count):
        self.fetches.append(count)
        taken = self.rows[self.at:self.at + count]
        self.at += len(taken)
        return taken


class _ServerCursor:
    description = [("n",)]

    def __init__(self, server, name):
        self.server, self.name = server, name

    def execute(self, sql, params=None):
        self.server.open += 1

    def fetchone(self):
        taken = self.server.fetch(1)
        if taken and isinstance(taken[0], Exception):
            raise taken[0]
        return taken[0] if taken else None

    def close(self):
        self.server.open -= 1


class _ClientCursor:
    def __init__(self, server):
        self.server = server

    def execute(self, statement, params=None, prepare=None):
        text = statement if isinstance(statement, str) else statement.as_string(None)
        count, name = re.fullmatch(r'FETCH FORWARD (\d+) FROM "(\w+)"', text).groups()
        assert name == "stream_cursor"
        self.result, self.pos = self.server.fetch(int(count)), 0
        self.rowcount = len(self.result)

    def fetchone(self):                      # like psycopg's: a row that fails leaves it where it is
        if self.pos == len(self.result):
            return None
        if isinstance(self.result[self.pos], Exception):
            raise self.result[self.pos]
        self.pos += 1
        return self.result[self.pos - 1]

    def scroll(self, value):
        if not 0 <= self.pos + value < len(self.result):
            raise IndexError("position out of bound")
        self.pos += value


def _stream(offline_client, rows, **kw):
    client = {**offline_client("postgres"), "conn": _Server(rows)}
    return client["conn"], PostgresDb(client).stream_query("SELECT n FROM t", **kw)


@pytest.mark.parametrize("count", [0, 1, 999, 1000, 1001, 3500])
def test_every_row_comes_once_and_in_order(offline_client, count):
    rows = [{"n": n} for n in range(1, count + 1)]
    server, stream = _stream(offline_client, rows)
    assert list(stream) == [(n, {"n": n}, 0) for n in range(1, count + 1)]
    assert len(server.fetches) == -(-count // 1000) + 1       # and one that finds nothing left
    assert server.open == 0


@pytest.mark.parametrize("bad", [(1,), (1000,), (1001,), (2500,), (1, 2, 700, 1000, 1001, 2500)])
def test_a_row_that_cannot_be_read_costs_no_other_row(offline_client, bad):
    rows = [ValueError(f"row {n}") if n in bad else {"n": n} for n in range(1, 2501)]
    rejected = []
    server, stream = _stream(offline_client, rows, max_error_count=len(bad),
                             reject_sink=lambda n, row, reason: rejected.append((n, row, reason)))
    assert list(stream) == [(n, {}, -1) if n in bad else (n, {"n": n}, 0) for n in range(1, 2501)]
    assert rejected == [(n, {}, f"fetch failed: row {n}") for n in bad]


def test_one_bad_row_more_than_tolerated_ends_the_stream(offline_client):
    rows = [ValueError(f"row {n}") if n in (3, 5) else {"n": n} for n in range(1, 11)]
    server, stream = _stream(offline_client, rows, max_error_count=1)
    seen = []
    with pytest.raises(ValueError, match="row 5"):
        seen.extend((n, status) for n, _, status in iter(lambda: next(stream), None))
    assert server.open == 0


def test_a_stream_left_early_closes_its_cursor(offline_client):
    server, stream = _stream(offline_client, [{"n": n} for n in range(5000)])
    next(stream)
    assert server.open == 1
    stream.close()
    assert server.open == 0 and server.fetches == [1000]


def test_the_cursor_gives_the_same_rows_to_a_loop(offline_client):
    server = _Server([{"n": n} for n in range(1500)])
    cur = PostgresDb({**offline_client("postgres"), "conn": server}).get_stream_cursor()
    cur.execute("SELECT n FROM t")
    assert [row["n"] for row in cur] == list(range(1500))
    assert server.fetches == [1000, 1000, 1000]
