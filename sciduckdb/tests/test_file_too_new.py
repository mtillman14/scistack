"""Opening a database written by a newer DuckDB names the fix.

Regression: a database made on a Windows PC (DuckDB 2.0, storage format 999)
was opened on a Mac whose venv kept DuckDB 1.x, because upgrading scistack
left the already-satisfied ``duckdb`` alone. DuckDB's raw error ("version
number 999, but we can only read versions between 64 and 67") did not say
which DuckDB was installed or how to upgrade it.

A real too-new file cannot be made here (the header is checksummed and we
only have the newest DuckDB), so DuckDB's exact error is injected at
``duckdb.connect`` and the file holds a real-layout header.
"""

import struct

import duckdb
import pytest

import sciduckdb.connection as connection
from sciduckdb import DatabaseFileTooNewError, DuckConnection, connect_file

# The error DuckDB 1.4 raised for the file in the bug report, verbatim.
REAL_ERROR = (
    "IO Error: Trying to read a database file with version number 999, but we "
    "can only read versions between 64 and 67. The database file was created "
    "with an newer version of DuckDB."
)


def _write_header(path, writer=b"v2.0.0", source=b"d54cbbe3df"):
    head = bytearray(4096)
    head[8:12] = b"DUCK"
    head[12:20] = struct.pack("<Q", 999)
    head[52:52 + len(writer)] = writer
    head[84:84 + len(source)] = source
    path.write_bytes(bytes(head))


@pytest.fixture
def too_new(monkeypatch, tmp_path):
    path = tmp_path / "from_pc.duckdb"
    _write_header(path)

    def fake_connect(*args, **kwargs):
        raise duckdb.IOException(REAL_ERROR)

    monkeypatch.setattr(connection.duckdb, "connect", fake_connect)
    return path


def test_duck_connection_names_versions_and_upgrade_command(too_new):
    with pytest.raises(DatabaseFileTooNewError) as info:
        DuckConnection(too_new)
    msg = str(info.value)
    assert "v2.0.0 (d54cbbe3df)" in msg
    assert f"DuckDB {duckdb.__version__}" in msg
    assert "-m pip install -U" in msg
    assert "version number 999" in msg  # DuckDB's own words are kept


def test_still_catchable_as_duckdb_io_exception(too_new):
    with pytest.raises(duckdb.IOException):
        connect_file(too_new, read_only=True)


def test_other_io_errors_pass_through_unchanged(monkeypatch, tmp_path):
    def fake_connect(*args, **kwargs):
        raise duckdb.IOException("IO Error: Could not set lock on file")

    monkeypatch.setattr(connection.duckdb, "connect", fake_connect)
    with pytest.raises(duckdb.IOException) as info:
        connect_file(tmp_path / "x.duckdb")
    assert not isinstance(info.value, DatabaseFileTooNewError)


def test_writer_version_read_from_real_file(tmp_path):
    """The header offsets match what the installed DuckDB actually writes."""
    path = tmp_path / "real.duckdb"
    connect_file(path).close()
    assert connection._read_writer_version(str(path)).startswith(
        "v" + duckdb.__version__
    )
