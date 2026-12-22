"""Per-node SQLite schema, initialization and transaction helpers."""
import sqlite3
from contextlib import contextmanager
from pathlib import Path

COMMON = """
CREATE TABLE IF NOT EXISTS node_metadata (
    key TEXT PRIMARY KEY, value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS events (
    seq INTEGER PRIMARY KEY AUTOINCREMENT, tx_id TEXT,
    event_type TEXT NOT NULL, detail TEXT NOT NULL,
    timestamp TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
"""
COORDINATOR = """
CREATE TABLE IF NOT EXISTS transactions (
    tx_id TEXT PRIMARY KEY, request_id TEXT NOT NULL UNIQUE,
    payload_hash TEXT NOT NULL, payload_json TEXT NOT NULL,
    decision TEXT CHECK(decision IN ('COMMIT','ABORT') OR decision IS NULL),
    completed INTEGER NOT NULL DEFAULT 0 CHECK(completed IN (0,1)),
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CHECK(completed = 0 OR decision IS NOT NULL)
);
CREATE TABLE IF NOT EXISTS votes (
    tx_id TEXT NOT NULL REFERENCES transactions(tx_id),
    participant_id TEXT NOT NULL, vote TEXT NOT NULL CHECK(vote IN ('YES','NO')),
    PRIMARY KEY(tx_id, participant_id)
);
CREATE TABLE IF NOT EXISTS acknowledgements (
    tx_id TEXT NOT NULL REFERENCES transactions(tx_id),
    participant_id TEXT NOT NULL, decision TEXT NOT NULL CHECK(decision IN ('COMMIT','ABORT')),
    PRIMARY KEY(tx_id, participant_id)
);
"""
PARTICIPANT = """
CREATE TABLE IF NOT EXISTS accounts (
    account_id TEXT PRIMARY KEY, balance INTEGER NOT NULL CHECK(balance >= 0)
);
CREATE TABLE IF NOT EXISTS local_transactions (
    tx_id TEXT PRIMARY KEY, payload_hash TEXT, account_id TEXT, delta INTEGER,
    state TEXT NOT NULL CHECK(state IN ('PREPARED','COMMITTED','ABORTED')),
    vote TEXT CHECK(vote IN ('YES','NO') OR vote IS NULL)
);
CREATE TABLE IF NOT EXISTS reservations (
    account_id TEXT PRIMARY KEY REFERENCES accounts(account_id),
    tx_id TEXT NOT NULL UNIQUE REFERENCES local_transactions(tx_id), delta INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS applied_transactions (
    tx_id TEXT PRIMARY KEY REFERENCES local_transactions(tx_id), delta INTEGER NOT NULL
);
"""

@contextmanager
def connection(path: Path):
    conn = sqlite3.connect(path, timeout=5, isolation_level=None)
    try:
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys=ON")
        conn.execute("PRAGMA synchronous=FULL")
        conn.execute("PRAGMA busy_timeout=5000")
        yield conn
    finally:
        conn.close()

def initialize(path: Path, node_id: str, role: str, accounts: dict[str, int]) -> None:
    if role not in ("coordinator", "participant"):
        raise ValueError("unknown role")
    path.parent.mkdir(parents=True, exist_ok=True)
    with connection(path) as conn:
        conn.execute("PRAGMA journal_mode=WAL")
        conn.executescript(COMMON)
        existing = conn.execute("SELECT value FROM node_metadata WHERE key='node_id'").fetchone()
        existing_role = conn.execute("SELECT value FROM node_metadata WHERE key='role'").fetchone()
        if existing and (existing[0] != node_id or not existing_role or existing_role[0] != role):
            raise ValueError("database belongs to a different node")
        conn.executescript(COORDINATOR if role == "coordinator" else PARTICIPANT)
        conn.execute("BEGIN IMMEDIATE")
        try:
            if not existing:
                conn.executemany("INSERT INTO node_metadata(key,value) VALUES (?,?)",
                                 [("node_id", node_id), ("role", role)])
                if role == "participant":
                    conn.executemany("INSERT INTO accounts(account_id,balance) VALUES (?,?)", accounts.items())
            conn.commit()
        except BaseException:
            conn.rollback()
            raise

@contextmanager
def write_transaction(path: Path):
    with connection(path) as conn, conn:
        conn.execute("BEGIN IMMEDIATE")
        yield conn


def record_event(conn, tx_id, event_type, detail=""):
    conn.execute("INSERT INTO events(tx_id, event_type, detail) VALUES (?, ?, ?)",
                 (tx_id, event_type, detail))


def get_account(path: Path, account_id: str):
    with connection(path) as conn:
        return conn.execute("""SELECT a.account_id,a.balance,r.tx_id AS reserved_by
            FROM accounts a LEFT JOIN reservations r USING(account_id)
            WHERE a.account_id=?""", (account_id,)).fetchone()
