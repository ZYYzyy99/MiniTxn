#!/usr/bin/env python3
"""M5 independent verification script for T10, T11 (Bonus 7) and T12 (Bonus 6)."""
from __future__ import annotations

import json
import os
import shutil
import socket
import subprocess
import sys
import time
from pathlib import Path

import grpc

from minitxn.fault_injection import CRASH_EXIT_CODE
from minitxn.generated import txn_pb2 as pb, txn_pb2_grpc as rpc
from minitxn.storage import connection

ROOT = Path(__file__).resolve().parent.parent
PYTHON = sys.executable
OUT_ROOT = ROOT / "runs" / "m5-verify"


def alloc_ports(count: int) -> list[int]:
    sockets = []
    ports = []
    try:
        for _ in range(count):
            s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            s.bind(("127.0.0.1", 0))
            ports.append(s.getsockname()[1])
            sockets.append(s)
        return ports
    finally:
        for s in sockets:
            s.close()


def wait_until(predicate, timeout: float = 10.0, interval: float = 0.05, desc: str = "condition"):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        val = predicate()
        if val:
            return val
        time.sleep(interval)
    raise AssertionError(f"Timed out waiting for: {desc}")


class ScenarioCluster:
    """Manages three independent OS processes for one isolated M5 scenario."""

    def __init__(self, scenario_dir: Path, alice_balance: int = 1000, bob_balance: int = 500):
        self.dir = scenario_dir
        if self.dir.exists():
            shutil.rmtree(self.dir)
        self.dir.mkdir(parents=True, exist_ok=True)
        self.data_dir = self.dir / "data"
        self.log_dir = self.dir / "logs"
        self.data_dir.mkdir()
        self.log_dir.mkdir()

        p_coord, p_a, p_b = alloc_ports(3)
        self.nodes = {
            "coordinator": {"role": "coordinator", "address": f"127.0.0.1:{p_coord}"},
            "participant-a": {"role": "participant", "address": f"127.0.0.1:{p_a}", "accounts": {"alice": alice_balance}},
            "participant-b": {"role": "participant", "address": f"127.0.0.1:{p_b}", "accounts": {"bob": bob_balance}},
        }
        self.config_path = self.dir / "cluster.json"
        self.config_path.write_text(json.dumps({"nodes": self.nodes}, indent=2), encoding="utf-8")
        self.procs: dict[str, subprocess.Popen] = {}
        self.log_files: dict[str, object] = {}

    def start_node(self, node_id: str, failpoint: str | None = None, wait_ready: bool = True) -> int:
        if node_id in self.procs and self.procs[node_id].poll() is None:
            raise RuntimeError(f"{node_id} already running")
        log_path = self.log_dir / f"{node_id}.log"
        lf = open(log_path, "a", encoding="utf-8")
        self.log_files[node_id] = lf
        cmd = [
            PYTHON, "-m", "minitxn.server",
            "--config", str(self.config_path),
            "--data-dir", str(self.data_dir),
            "--node", node_id,
        ]
        if failpoint:
            cmd.extend(["--test-failpoint", failpoint])
        env = os.environ.copy()
        env["PYTHONPATH"] = str(ROOT / "src")
        proc = subprocess.Popen(cmd, stdout=lf, stderr=subprocess.STDOUT, cwd=str(ROOT), env=env)
        self.procs[node_id] = proc
        if wait_ready:
            self._wait_health(node_id)
        return proc.pid

    def _wait_health(self, node_id: str) -> None:
        addr = self.nodes[node_id]["address"]
        role = self.nodes[node_id]["role"]

        def check():
            if self.procs[node_id].poll() is not None:
                raise RuntimeError(f"{node_id} exited prematurely with code {self.procs[node_id].returncode}")
            try:
                with grpc.insecure_channel(addr) as ch:
                    stub = rpc.CoordinatorStub(ch) if role == "coordinator" else rpc.ParticipantStub(ch)
                    reply = stub.Health(pb.Empty(), timeout=0.5)
                    return reply.ready
            except grpc.RpcError:
                return False

        wait_until(check, timeout=10.0, desc=f"{node_id} ready")

    def start_all(self, failpoints: dict[str, str] | None = None) -> dict[str, int]:
        fps = failpoints or {}
        return {n: self.start_node(n, failpoint=fps.get(n)) for n in ("coordinator", "participant-a", "participant-b")}

    def stop_node(self, node_id: str) -> None:
        proc = self.procs.get(node_id)
        if proc is not None and proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=3)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
        lf = self.log_files.pop(node_id, None)
        if lf is not None:
            lf.close()

    def stop_all(self) -> None:
        for n in ("coordinator", "participant-a", "participant-b"):
            self.stop_node(n)

    def run_cli(self, *cli_args: str) -> subprocess.CompletedProcess:
        env = os.environ.copy()
        env["PYTHONPATH"] = str(ROOT / "src")
        return subprocess.run(
            [PYTHON, "-m", "minitxn.cli", "--config", str(self.config_path), *cli_args],
            capture_output=True, text=True, cwd=str(ROOT), env=env, timeout=15,
        )

    def get_txn_state(self, node_id: str, tx_id: str) -> pb.LocalTxnReply:
        with grpc.insecure_channel(self.nodes[node_id]["address"]) as ch:
            return rpc.ParticipantStub(ch).GetTxnState(pb.TxnId(tx_id=tx_id), timeout=2.0)

    def get_account_rpc(self, node_id: str, account_id: str) -> pb.AccountReply:
        with grpc.insecure_channel(self.nodes[node_id]["address"]) as ch:
            return rpc.ParticipantStub(ch).GetAccount(pb.AccountQuery(account_id=account_id), timeout=2.0)

    def read_events(self, node_id: str, tx_id: str) -> list[tuple[str, str]]:
        with connection(self.data_dir / f"{node_id}.db") as db:
            return [(r["event_type"], r["detail"]) for r in db.execute(
                "SELECT event_type, detail FROM events WHERE tx_id = ? ORDER BY seq", (tx_id,),
            )]

    def read_votes(self, tx_id: str) -> dict[str, str]:
        with connection(self.data_dir / "coordinator.db") as db:
            return {r["participant_id"]: r["vote"] for r in db.execute(
                "SELECT participant_id, vote FROM votes WHERE tx_id = ?", (tx_id,),
            )}

    def read_acks(self, tx_id: str) -> dict[str, str]:
        with connection(self.data_dir / "coordinator.db") as db:
            return {r["participant_id"]: r["decision"] for r in db.execute(
                "SELECT participant_id, decision FROM acknowledgements WHERE tx_id = ?", (tx_id,),
            )}

    def read_coord_txn(self, tx_id: str) -> dict | None:
        with connection(self.data_dir / "coordinator.db") as db:
            row = db.execute(
                "SELECT tx_id, request_id, decision, completed FROM transactions WHERE tx_id = ?", (tx_id,),
            ).fetchone()
            return dict(row) if row else None

    def read_crash_event(self, node_id: str, expected_point: str) -> dict:
        proc = self.procs[node_id]
        code = proc.wait(timeout=10)
        assert code == CRASH_EXIT_CODE, f"Expected {node_id} exit code {CRASH_EXIT_CODE}, got {code}"
        lf = self.log_files.pop(node_id, None)
        if lf is not None:
            lf.close()
        lines = (self.log_dir / f"{node_id}.log").read_text(encoding="utf-8").splitlines()
        for line in reversed(lines):
            try:
                obj = json.loads(line)
            except json.JSONDecodeError:
                continue
            if obj.get("event") == "TEST_CRASH" and obj.get("point") == expected_point:
                return obj
        raise AssertionError(f"TEST_CRASH for {expected_point} not found in {node_id}.log")


def assert_terminal_invariants(
    cluster: ScenarioCluster,
    request_id: str,
    tx_id: str,
    *,
    expect_commit: bool,
    expected_balances: tuple[int, int],
) -> dict:
    txn_proc = cluster.run_cli("txn", "--request-id", request_id)
    assert txn_proc.returncode == 0, txn_proc.stderr
    txn_json = json.loads(txn_proc.stdout)

    expected_decision = "DECISION_COMMIT" if expect_commit else "DECISION_ABORT"
    expected_local = pb.LOCAL_COMMITTED if expect_commit else pb.LOCAL_ABORTED
    expected_applied = 1 if expect_commit else 0

    assert txn_json["txId"] == tx_id
    assert txn_json["decision"] == expected_decision, txn_json
    assert txn_json["completed"] is True, txn_json
    assert set(txn_json["acknowledgements"]) == {"participant-a", "participant-b"}, txn_json

    coord_row = cluster.read_coord_txn(tx_id)
    assert coord_row is not None
    assert coord_row["decision"] == ("COMMIT" if expect_commit else "ABORT")
    assert coord_row["completed"] == 1

    balances = {}
    local_states = {}
    for (node_id, account), exp_bal in zip((("participant-a", "alice"), ("participant-b", "bob")), expected_balances):
        acc_proc = cluster.run_cli("account", "--id", account)
        assert acc_proc.returncode == 0, acc_proc.stderr
        acc_json = json.loads(acc_proc.stdout)
        assert int(acc_json["balance"]) == exp_bal, acc_json
        assert acc_json.get("reservedBy", "") == "", acc_json
        balances[account] = int(acc_json["balance"])

        st = cluster.get_txn_state(node_id, tx_id)
        assert st.state == expected_local and st.applied == expect_commit, st
        local_states[node_id] = {"state": pb.LocalState.Name(st.state), "applied": st.applied}

        with connection(cluster.data_dir / f"{node_id}.db") as db:
            res_cnt = db.execute("SELECT count(*) FROM reservations WHERE tx_id = ?", (tx_id,)).fetchone()[0]
            app_cnt = db.execute("SELECT count(*) FROM applied_transactions WHERE tx_id = ?", (tx_id,)).fetchone()[0]
            assert res_cnt == 0, f"{node_id} still has reservation for {tx_id}"
            assert app_cnt == expected_applied, f"{node_id} applied count={app_cnt}, expected {expected_applied}"

    assert sum(balances.values()) == 1500, f"Total balance broken: {balances}"
    return {
        "txn_cli": txn_json,
        "balances": balances,
        "local_states": local_states,
        "coord_votes": cluster.read_votes(tx_id),
        "coord_acks": cluster.read_acks(tx_id),
        "coord_events": cluster.read_events("coordinator", tx_id),
        "a_events": cluster.read_events("participant-a", tx_id),
        "b_events": cluster.read_events("participant-b", tx_id),
    }


def verify_t10_commit_midway_crash(scenario_dir: Path | None = None, req_id: str = "m5-t10-commit-midway") -> dict:
    cluster = ScenarioCluster(scenario_dir or (OUT_ROOT / "t10_commit_midway"))
    try:
        pids_before = cluster.start_all(failpoints={"coordinator": "c_after_first_commit_ack"})
        tr_proc = cluster.run_cli("transfer", "--request-id", req_id, "--from", "alice", "--to", "bob", "--amount", "200")
        assert tr_proc.returncode != 0 and "UNAVAILABLE" in tr_proc.stderr, (tr_proc.returncode, tr_proc.stderr)
        crash_event = cluster.read_crash_event("coordinator", "c_after_first_commit_ack")
        tx_id = crash_event["tx_id"]

        # 1) Verify what was persisted before crash:
        coord_row_mid = cluster.read_coord_txn(tx_id)
        acks_mid = cluster.read_acks(tx_id)
        coord_events_mid = cluster.read_events("coordinator", tx_id)
        assert coord_row_mid["decision"] == "COMMIT" and coord_row_mid["completed"] == 0, coord_row_mid
        assert acks_mid == {"participant-a": "COMMIT"}, acks_mid
        assert [e for e, _ in coord_events_mid] == ["PREPARING", "VOTE_YES", "VOTE_YES", "DECIDED_COMMIT", "ACK"]

        # 2) Verify intermediate state during downtime window: A committed (800), B still PREPARED (500, reserved).
        st_a_mid = cluster.get_txn_state("participant-a", tx_id)
        st_b_mid = cluster.get_txn_state("participant-b", tx_id)
        acc_a_mid = cluster.get_account_rpc("participant-a", "alice")
        acc_b_mid = cluster.get_account_rpc("participant-b", "bob")
        assert st_a_mid.state == pb.LOCAL_COMMITTED and st_a_mid.applied is True
        assert acc_a_mid.balance == 800 and acc_a_mid.reserved_by == ""
        assert st_b_mid.state == pb.LOCAL_PREPARED and st_b_mid.applied is False
        assert acc_b_mid.balance == 500 and acc_b_mid.reserved_by == tx_id
        mid_balances = {"alice": acc_a_mid.balance, "bob": acc_b_mid.balance}

        # 3) Stop participant-a BEFORE restarting coordinator to prove coordinator reuses A's durable ACK
        #    and ONLY sends Commit to participant-b.
        cluster.stop_node("participant-a")
        restarted_c_pid = cluster.start_node("coordinator")
        wait_until(
            lambda: json.loads(cluster.run_cli("txn", "--request-id", req_id).stdout).get("completed") is True,
            timeout=10.0, desc="T10 completion while participant-a is stopped",
        )
        coord_events_after = cluster.read_events("coordinator", tx_id)
        assert not any(e == "ACK_PENDING" and d.startswith("participant-a:") for e, d in coord_events_after), coord_events_after

        # Bring participant-a back to verify full terminal invariants across all three nodes.
        restarted_a_pid = cluster.start_node("participant-a")
        evidence = assert_terminal_invariants(cluster, req_id, tx_id, expect_commit=True, expected_balances=(800, 700))
        assert [e for e, _ in evidence["a_events"]] == ["PREPARED", "COMMITTED"]
        assert [e for e, _ in evidence["b_events"]] == ["PREPARED", "COMMITTED"]

        return {
            "scenario": "T10", "request_id": req_id, "tx_id": tx_id,
            "pids_before": pids_before, "restarted_c_pid": restarted_c_pid, "restarted_a_pid": restarted_a_pid,
            "crash_event": crash_event, "coord_row_mid": coord_row_mid, "acks_mid": acks_mid,
            "coord_events_mid": coord_events_mid, "mid_balances": mid_balances,
            "mid_states": {
                "participant-a": {"state": pb.LocalState.Name(st_a_mid.state), "reserved_by": acc_a_mid.reserved_by},
                "participant-b": {"state": pb.LocalState.Name(st_b_mid.state), "reserved_by": acc_b_mid.reserved_by},
            },
            "passed": True, **evidence,
        }
    finally:
        cluster.stop_all()


def verify_t11_abort_midway_crash() -> dict:
    cluster = ScenarioCluster(OUT_ROOT / "t11_abort_midway")
    try:
        # Step 1: Crash coordinator before decision so BOTH A and B are PREPARED with active reservations.
        pids_before = cluster.start_all(failpoints={"coordinator": "c_after_all_yes_before_decision"})
        req_id = "m5-t11-abort-midway"
        tr_proc = cluster.run_cli("transfer", "--request-id", req_id, "--from", "alice", "--to", "bob", "--amount", "200")
        assert tr_proc.returncode != 0 and "UNAVAILABLE" in tr_proc.stderr
        crash1 = cluster.read_crash_event("coordinator", "c_after_all_yes_before_decision")
        tx_id = crash1["tx_id"]

        assert cluster.get_txn_state("participant-a", tx_id).state == pb.LOCAL_PREPARED
        assert cluster.get_txn_state("participant-b", tx_id).state == pb.LOCAL_PREPARED
        assert cluster.get_account_rpc("participant-a", "alice").reserved_by == tx_id
        assert cluster.get_account_rpc("participant-b", "bob").reserved_by == tx_id

        # Step 2: Restart coordinator with c_after_first_abort_ack (do NOT wait_ready; recovery crashes before READY).
        c_pid_step2 = cluster.start_node("coordinator", failpoint="c_after_first_abort_ack", wait_ready=False)
        crash2 = cluster.read_crash_event("coordinator", "c_after_first_abort_ack")
        assert crash2["tx_id"] == tx_id

        # Verify what was persisted before second crash: ABORT decided + A's ACK persisted, B not yet notified.
        coord_row_mid = cluster.read_coord_txn(tx_id)
        acks_mid = cluster.read_acks(tx_id)
        coord_events_mid = cluster.read_events("coordinator", tx_id)
        assert coord_row_mid["decision"] == "ABORT" and coord_row_mid["completed"] == 0, coord_row_mid
        assert acks_mid == {"participant-a": "ABORT"}, acks_mid
        assert [e for e, _ in coord_events_mid] == ["PREPARING", "VOTE_YES", "VOTE_YES", "DECIDED_ABORT", "ACK"]

        # Verify intermediate window: A is ABORTED (reservation cleared), B is STILL PREPARED (reservation preserved!).
        st_a_mid = cluster.get_txn_state("participant-a", tx_id)
        st_b_mid = cluster.get_txn_state("participant-b", tx_id)
        acc_a_mid = cluster.get_account_rpc("participant-a", "alice")
        acc_b_mid = cluster.get_account_rpc("participant-b", "bob")
        assert st_a_mid.state == pb.LOCAL_ABORTED and acc_a_mid.balance == 1000 and acc_a_mid.reserved_by == ""
        assert st_b_mid.state == pb.LOCAL_PREPARED and acc_b_mid.balance == 500 and acc_b_mid.reserved_by == tx_id

        # Step 3: Stop participant-a BEFORE final coordinator restart to prove coordinator reuses A's ACK
        #         and ONLY sends Abort to participant-b.
        cluster.stop_node("participant-a")
        c_pid_step3 = cluster.start_node("coordinator")
        wait_until(
            lambda: json.loads(cluster.run_cli("txn", "--request-id", req_id).stdout).get("completed") is True,
            timeout=10.0, desc="T11 completion while participant-a is stopped",
        )
        coord_events_after = cluster.read_events("coordinator", tx_id)
        assert not any(e == "ACK_PENDING" and d.startswith("participant-a:") for e, d in coord_events_after), coord_events_after

        restarted_a_pid = cluster.start_node("participant-a")
        evidence = assert_terminal_invariants(cluster, req_id, tx_id, expect_commit=False, expected_balances=(1000, 500))
        assert [e for e, _ in evidence["a_events"]] == ["PREPARED", "ABORTED"]
        assert [e for e, _ in evidence["b_events"]] == ["PREPARED", "ABORTED"]

        return {
            "scenario": "T11", "request_id": req_id, "tx_id": tx_id,
            "pids_before": pids_before, "c_pid_step2": c_pid_step2, "c_pid_step3": c_pid_step3,
            "restarted_a_pid": restarted_a_pid, "crash1": crash1, "crash2": crash2,
            "coord_row_mid": coord_row_mid, "acks_mid": acks_mid, "coord_events_mid": coord_events_mid,
            "mid_states": {
                "participant-a": {"state": pb.LocalState.Name(st_a_mid.state), "balance": acc_a_mid.balance, "reserved_by": acc_a_mid.reserved_by},
                "participant-b": {"state": pb.LocalState.Name(st_b_mid.state), "balance": acc_b_mid.balance, "reserved_by": acc_b_mid.reserved_by},
            },
            "passed": True, **evidence,
        }
    finally:
        cluster.stop_all()


def verify_t12_compare_2pc_vs_local() -> dict:
    # Control Group: two independent local SQLite writes crashing between debit and credit.
    local_dir = OUT_ROOT / "t12_local_writes"
    if local_dir.exists():
        shutil.rmtree(local_dir)

    env = os.environ.copy()
    env["PYTHONPATH"] = str(ROOT / "src")

    def run_local(*args: str) -> subprocess.CompletedProcess:
        return subprocess.run(
            [PYTHON, str(ROOT / "scripts" / "m5_local_writes_demo.py"), "--data-dir", str(local_dir), *args],
            capture_output=True, text=True, cwd=str(ROOT), env=env, timeout=10,
        )

    p_init = run_local("init", "--alice-balance", "1000", "--bob-balance", "500")
    assert p_init.returncode == 0, p_init.stderr
    p_init_bal = run_local("balances")
    assert p_init_bal.returncode == 0
    local_initial = json.loads(p_init_bal.stdout)
    assert local_initial == {"alice": 1000, "bob": 500}

    p_crash = run_local("transfer", "--amount", "200", "--crash-after-debit")
    assert p_crash.returncode == CRASH_EXIT_CODE, (p_crash.returncode, p_crash.stdout, p_crash.stderr)
    local_crash_log = [json.loads(line) for line in p_crash.stdout.splitlines() if line.strip()]
    assert local_crash_log[0]["event"] == "DEBIT_COMMITTED" and local_crash_log[0]["balance"] == 800
    assert local_crash_log[1]["event"] == "TEST_CRASH" and local_crash_log[1]["point"] == "after_debit_commit_before_credit"

    # A fresh read-only process still observes the partial update (800, 500).
    p_after = run_local("balances")
    assert p_after.returncode == 0, p_after.stderr
    local_after = json.loads(p_after.stdout)
    assert local_after == {"alice": 800, "bob": 500}
    assert sum(local_after.values()) == 1300  # The control has no automatic compensation.

    # Experiment Group: 2PC crashing at comparable boundary (after debit A committed & ACKed, before credit B sent).
    twopc = verify_t10_commit_midway_crash(scenario_dir=OUT_ROOT / "t12_2pc", req_id="m5-t12-2pc-compare")
    assert twopc["mid_balances"] == {"alice": 800, "bob": 500}
    assert twopc["coord_row_mid"]["completed"] == 0 and twopc["coord_row_mid"]["decision"] == "COMMIT"
    assert twopc["balances"] == {"alice": 800, "bob": 700}

    return {
        "scenario": "T12",
        "local_writes": {
            "data_dir": str(local_dir),
            "initial_balances": local_initial,
            "crash_exit_code": p_crash.returncode,
            "crash_log": local_crash_log,
            "after_restart_balances": local_after,
            "total_after_restart": sum(local_after.values()),
        },
        "twopc": {
            "request_id": twopc["request_id"],
            "tx_id": twopc["tx_id"],
            "initial_balances": {"alice": 1000, "bob": 500},
            "crash_event": twopc["crash_event"],
            "during_crash_balances": twopc["mid_balances"],
            "during_crash_completed": bool(twopc["coord_row_mid"]["completed"]),
            "after_restart_balances": twopc["balances"],
            "total_after_restart": sum(twopc["balances"].values()),
        },
        "passed": True,
    }


def main() -> int:
    OUT_ROOT.mkdir(parents=True, exist_ok=True)
    t10 = verify_t10_commit_midway_crash()
    print(f"[PASS] T10_commit_midway | request_id={t10['request_id']} | tx_id={t10['tx_id']} | "
          f"mid={t10['mid_balances']} -> final={t10['balances']} | completed={t10['txn_cli']['completed']}")

    t11 = verify_t11_abort_midway_crash()
    print(f"[PASS] T11_abort_midway  | request_id={t11['request_id']} | tx_id={t11['tx_id']} | "
          f"mid_B={t11['mid_states']['participant-b']['state']} -> final={t11['balances']} | completed={t11['txn_cli']['completed']}")

    t12 = verify_t12_compare_2pc_vs_local()
    print(f"[PASS] T12_compare       | local_after={t12['local_writes']['after_restart_balances']} (sum={t12['local_writes']['total_after_restart']}) "
          f"vs 2pc_mid={t12['twopc']['during_crash_balances']} -> 2pc_after={t12['twopc']['after_restart_balances']} (sum={t12['twopc']['total_after_restart']})")

    summary_path = OUT_ROOT / "summary.json"
    summary_path.write_text(json.dumps([t10, t11, t12], indent=2, ensure_ascii=False), encoding="utf-8")
    print(f"\nAll 3 M5 scenarios (T10-T12) passed. Detailed evidence saved to: {summary_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())