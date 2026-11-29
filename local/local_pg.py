"""PostgreSqlIq's local tier from Python: a Postgres of its own, pgembed's (the server binaries inside the Python that
runs this), on a unix socket in its data folder, no TCP port -- what iq-pg.sh brings up for the IQ app, for anything
that runs without the app: evrythg's product and its released package (UC_EmpoweringEncounter slice 52), and their
tests, each in a folder of its own.

    dsn(pgdata, db)                    postgresql://postgres@/<db>?host=<pgdata>
    ensure(pgdata, db, stop_at_exit)   the folder initialised, Postgres running, the database there: its DSN (its
                                       host the folder, or where pgembed put a socket a deep folder's path cannot hold)
    stop(pgdata)                       that Postgres stopped

Never a Homebrew or system Postgres: pgembed's, or ImportError.

@use_case Development/UseCase/UC_PostgreSqlIq
@facet Store
@controller
@license LICENSE (IQ freeware terms 1.0.0; (c) CBI Business Transactions, LLC)
"""
from __future__ import annotations

import re
from pathlib import Path

_SERVERS: dict = {}                                     # pgdata -> its pgembed server, while this process holds it


def dsn(pgdata: Path, db: str) -> str:
    return "postgresql://postgres@/%s?host=%s" % (db, Path(pgdata))


def ensure(pgdata: Path, db: str = "iq", stop_at_exit: bool = False) -> str:
    """Postgres in `pgdata` running and its database `db` made: the DSN. With stop_at_exit, this process stops it when
    it ends (a test's); else it is left running for the next process (a box's)."""
    import pgembed
    import psycopg
    if not re.fullmatch(r"[a-z_][a-z0-9_]*", db):
        raise ValueError("db must be a plain identifier")
    pgdata = Path(pgdata)
    pgdata.mkdir(parents=True, exist_ok=True)
    srv = pgembed.get_server(str(pgdata), cleanup_mode="stop" if stop_at_exit else None)
    srv.ensure_pgdata_inited()
    srv.ensure_postgres_running()
    _SERVERS[str(pgdata)] = srv
    host = _socket_dir(srv, pgdata)
    with psycopg.connect(dsn(host, "postgres"), autocommit=True) as c:
        if not c.execute("SELECT 1 FROM pg_database WHERE datname = %s", (db,)).fetchone():
            c.execute("CREATE DATABASE " + db)
    return dsn(host, db)


def _socket_dir(srv, pgdata: Path) -> Path:
    """Where the server's socket is: `pgdata` itself, or -- its path too long for a unix socket (103 bytes on macOS),
    as a folder deep in a clone can be -- the short runtime folder pgembed put it in instead."""
    import urllib.parse
    host = Path(urllib.parse.parse_qs(urllib.parse.urlsplit(srv.get_uri()).query)["host"][0])
    return pgdata if host.resolve() == pgdata.resolve() else host


def stop(pgdata: Path) -> None:
    """The Postgres in `pgdata` stopped, whoever started it (pgembed's own cleanup stops only one it was told to)."""
    import os
    import subprocess
    import pgembed
    _SERVERS.pop(str(Path(pgdata)), None)
    if (Path(pgdata) / "postmaster.pid").is_file():
        pg_ctl = os.path.join(os.path.dirname(pgembed.__file__), "pginstall", "bin", "pg_ctl")
        subprocess.run([pg_ctl, "-D", str(pgdata), "-m", "fast", "-w", "stop"], capture_output=True)
