#!/usr/bin/env python3
"""Compare two independent local writes with MiniTxn's two-phase commit."""
import argparse
import json
import os
import sqlite3
from contextlib import closing
from pathlib import Path

from minitxn.fault_injection import CRASH_EXIT_CODE

MAX_BALANCE = (1 << 63) - 1
ALICE_DB = "alice-local.db"
BOB_DB = "bob-local.db"


def initialize(data_dir, alice_balance, bob_balance):
    data_dir.mkdir(parents=True)
    for filename, balance in ((ALICE_DB, alice_balance), (BOB_DB, bob_balance)):
        with closing(sqlite3.connect(data_dir / filename)) as db, db:
            db.execute("CREATE TABLE account (id INTEGER PRIMARY KEY CHECK(id = 1), balance INTEGER NOT NULL CHECK(balance >= 0))")
            db.execute("INSERT INTO account(id, balance) VALUES (1, ?)", (balance,))


def read_balance(path):
    uri = path.as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True)) as db:
        return db.execute("SELECT balance FROM account WHERE id = 1").fetchone()[0]


def change_balance(path, delta):
    uri = path.as_uri() + "?mode=rw"
    with closing(sqlite3.connect(uri, uri=True)) as db, db:
        db.execute("PRAGMA synchronous=FULL")
        db.execute("BEGIN IMMEDIATE")
        balance = db.execute("SELECT balance FROM account WHERE id = 1").fetchone()[0] + delta
        if not 0 <= balance <= MAX_BALANCE:
            raise ValueError(f"resulting balance out of range: {path.name}")
        db.execute("UPDATE account SET balance = ? WHERE id = 1", (balance,))
    return balance


def transfer(data_dir, amount, crash_after_debit):
    # Check the destination before debiting so a missing database or invalid amount
    # does not create a partial result during ordinary command use.
    if read_balance(data_dir / BOB_DB) + amount > MAX_BALANCE:
        raise ValueError("resulting Bob balance out of range")

    alice_balance = change_balance(data_dir / ALICE_DB, -amount)
    print(json.dumps({"event": "DEBIT_COMMITTED", "account": "alice", "balance": alice_balance}), flush=True)
    if crash_after_debit:
        try:
            print(json.dumps({"event": "TEST_CRASH", "point": "after_debit_commit_before_credit"}), flush=True)
        finally:
            os._exit(CRASH_EXIT_CODE)

    bob_balance = change_balance(data_dir / BOB_DB, amount)
    print(json.dumps({"event": "CREDIT_COMMITTED", "account": "bob", "balance": bob_balance}), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", type=Path, required=True, help="dedicated directory for the local-write experiment")
    commands = parser.add_subparsers(dest="command", required=True)
    init = commands.add_parser("init", help="create a new data directory and initialize both balances")
    init.add_argument("--alice-balance", type=int, default=1000)
    init.add_argument("--bob-balance", type=int, default=500)
    write = commands.add_parser("transfer", help="commit the debit, then commit the credit separately")
    write.add_argument("--amount", type=int, required=True)
    write.add_argument("--crash-after-debit", action="store_true", help="hard-exit after the debit commit")
    commands.add_parser("balances", help="read both balances without modifying either database")
    args = parser.parse_args()

    data_dir = args.data_dir.resolve()
    try:
        if args.command == "init":
            if not all(0 <= balance <= MAX_BALANCE for balance in (args.alice_balance, args.bob_balance)):
                parser.error("initial balances must be nonnegative SQLite integers")
            initialize(data_dir, args.alice_balance, args.bob_balance)
        elif args.command == "transfer":
            if not 0 < args.amount <= MAX_BALANCE:
                parser.error("--amount must be a positive SQLite integer")
            transfer(data_dir, args.amount, args.crash_after_debit)
        else:
            print(json.dumps({"alice": read_balance(data_dir / ALICE_DB), "bob": read_balance(data_dir / BOB_DB)}))
    except (OSError, sqlite3.Error, ValueError) as exc:
        parser.exit(1, f"{parser.prog}: {exc}\n")


if __name__ == "__main__":
    main()
