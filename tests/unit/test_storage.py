from minitxn.storage import initialize, connection, get_account
import pytest

def test_initialize_distinct_schema_and_wal(tmp_path):
    c, a = tmp_path / "c.db", tmp_path / "a.db"
    initialize(c, "c", "coordinator", {})
    initialize(a, "a", "participant", {"alice": 1000})
    with connection(c) as conn:
        assert conn.execute("PRAGMA journal_mode").fetchone()[0] == "wal"
        assert conn.execute("PRAGMA synchronous").fetchone()[0] == 2
        tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        assert {"transactions", "votes", "acknowledgements"} <= tables
        assert "accounts" not in tables
    assert get_account(a, "alice")["balance"] == 1000
    with pytest.raises(ValueError):
        initialize(a, "b", "participant", {"bob": 500})

def test_restart_never_reseeds_existing_balance(tmp_path):
    db = tmp_path / "a.db"
    initialize(db, "a", "participant", {"alice": 1000})
    # Test-only fixture models a previously committed local value, not a transaction RPC.
    with connection(db) as conn:
        conn.execute("UPDATE accounts SET balance=800 WHERE account_id='alice'")
    initialize(db, "a", "participant", {"alice": 1000})
    assert get_account(db, "alice")["balance"] == 800
