"""DuckDB state and cooperative process locks for writers and report readers."""
from contextlib import contextmanager
from pathlib import Path

import duckdb
from filelock import FileLock

ROOT = Path(__file__).resolve().parents[1]


class Store:
    def __init__(self, workspace):
        self.path = Path(workspace).resolve()
        self.db = self.path / "governance.duckdb"

    def writer(self):
        self.path.mkdir(parents=True, exist_ok=True)
        return FileLock(self.path / "writer.lock", timeout=240)

    @contextmanager
    def open(self, *, read_only=False):
        with FileLock(self.path / "access.lock", timeout=45):
            with duckdb.connect(str(self.db), read_only=read_only, config={"threads": 2}) as conn:
                conn.execute("set TimeZone = 'UTC'")
                yield conn

    def initialize(self):
        with self.open() as conn:
            conn.execute(Path(__file__).with_suffix(".sql").read_text(encoding="utf-8"))


@contextmanager
def transaction(conn):
    conn.begin()
    try:
        yield
        conn.commit()
    except BaseException:
        conn.rollback()
        raise


def active_release(conn):
    row = conn.execute("select release_id from report_pointer").fetchone()
    return row[0] if row else None


def point_to(conn, release_id):
    conn.execute("insert or replace into report_pointer values (true, ?)", [release_id])
