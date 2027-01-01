"""A MySQL stream whose rows the driver threw away raises instead of ending early (DB-free).

MySQL sends one result at a time on a connection. When the connection runs another
statement before an unbuffered cursor is read to its end, PyMySQL drops the rows
still to come, with a warning, and the cursor reports the end: a stream stopped
early and looked complete. select_lock_test.py shows the same on a live server.
"""

from types import SimpleNamespace

import pytest

pymysql = pytest.importorskip("pymysql")

from longjrm.database.mysql import MySQLDb, _StreamCursor  # noqa: E402


def test_the_stream_raises_once_the_connection_has_moved_on_to_another_result():
    connection = SimpleNamespace(_result=object())
    cursor = _StreamCursor(connection)
    cursor._result = object()                       # the stream's own result is no longer the connection's
    with pytest.raises(pymysql.err.ProgrammingError, match="ran another statement while the stream was being read"):
        cursor.fetchone()


def test_mysql_streams_through_that_cursor():
    asked = []
    db = MySQLDb.__new__(MySQLDb)
    db.conn = SimpleNamespace(cursor=lambda kind: asked.append(kind))
    db.get_stream_cursor()
    assert asked == [_StreamCursor]
