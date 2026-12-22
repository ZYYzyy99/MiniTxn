#!/usr/bin/env python3
"""M4 independent verification script for the four mandatory 2PC scenarios."""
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
OUT_ROOT = ROOT / "runs" / "m4-verify"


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
    """Manages three independent OS processes for one isolated M4 scenario."""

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

    def start_node(self, node_id: str, failpoint: str | None = None) -> int:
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
    """Verify all atomicity and durability invariants across coordinator and both participants."""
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


def verify_s1_all_yes() -> dict:
    cluster = ScenarioCluster(OUT_ROOT / "s1_all_yes")
    try:
        pids = cluster.start_all()
        health_proc = cluster.run_cli("health")
        assert health_proc.returncode == 0, health_proc.stderr

        req_id = "m4-s1-all-yes"
        tr_proc = cluster.run_cli("transfer", "--request-id", req_id, "--from", "alice", "--to", "bob", "--amount", "200")
        assert tr_proc.returncode == 0, tr_proc.stderr
        tr_json = json.loads(tr_proc.stdout)
        tx_id = tr_json["txId"]

        evidence = assert_terminal_invariants(cluster, req_id, tx_id, expect_commit=True, expected_balances=(800, 700))
        assert evidence["coord_votes"] == {"participant-a": "YES", "participant-b": "YES"}
        assert [e for e, _ in evidence["coord_events"]] == [
            "PREPARING", "VOTE_YES", "VOTE_YES", "DECIDED_COMMIT", "ACK", "ACK", "DONE",
        ]
        assert [e for e, _ in evidence["a_events"]] == ["PREPARED", "COMMITTED"]
        assert [e for e, _ in evidence["b_events"]] == ["PREPARED", "COMMITTED"]

        return {"scenario": "S1", "request_id": req_id, "tx_id": tx_id, "pids": pids, "passed": True, **evidence}
    finally:
        cluster.stop_all()


def verify_s2_b_rejects() -> dict:
    cluster = ScenarioCluster(OUT_ROOT / "s2_b_rejects")
    try:
        pids = cluster.start_all(failpoints={"participant-b": "p_reject_prepare"})
        req_id = "m4-s2-b-rejects"
        tr_proc = cluster.run_cli("transfer", "--request-id", req_id, "--from", "alice", "--to", "bob", "--amount", "200")
        assert tr_proc.returncode == 0, tr_proc.stderr
        tr_json = json.loads(tr_proc.stdout)
        tx_id = tr_json["txId"]

        evidence = assert_terminal_invariants(cluster, req_id, tx_id, expect_commit=False, expected_balances=(1000, 500))
        # Distinguish explicit business/prepare rejection from RPC transport failure:
        # 1) coordinator votes table explicitly records participant-b -> NO;
        # 2) DECIDED_ABORT detail contains 'p_reject_prepare' (not UNAVAILABLE/DEADLINE_EXCEEDED);
        # 3) participant-b.db records VOTE_NO with reason 'p_reject_prepare'.
        assert evidence["coord_votes"] == {"participant-a": "YES", "participant-b": "NO"}
        abort_details = [d for e, d in evidence["coord_events"] if e == "DECIDED_ABORT"]
        assert len(abort_details) == 1 and "p_reject_prepare" in abort_details[0], abort_details
        assert ("VOTE_NO", "p_reject_prepare") in evidence["b_events"], evidence["b_events"]
        # Confirm A truly entered PREPARED before ABORTED and released its reservation.
        assert [e for e, _ in evidence["a_events"]] == ["PREPARED", "ABORTED"]

        return {"scenario": "S2", "request_id": req_id, "tx_id": tx_id, "pids": pids, "passed": True, **evidence}
    finally:
        cluster.stop_all()


def verify_s3_participant_crash_before_yes() -> dict:
    cluster = ScenarioCluster(OUT_ROOT / "s3_a_crash_before_yes")
    try:
        pids_before = cluster.start_all(failpoints={"participant-a": "p_after_prepared_before_vote"})
        req_id = "m4-s3-a-crash-before-yes"
        tr_proc = cluster.run_cli("transfer", "--request-id", req_id, "--from", "alice", "--to", "bob", "--amount", "200")
        assert tr_proc.returncode == 0, tr_proc.stderr
        tr_json = json.loads(tr_proc.stdout)
        crash_event = cluster.read_crash_event("participant-a", "p_after_prepared_before_vote")
        tx_id = crash_event["tx_id"]
        assert tr_json["txId"] == tx_id
        assert tr_json["decision"] == "DECISION_ABORT"
        assert tr_json.get("completed", False) is False

        # Verify exact crash boundary while A is down:
        # 1) A persisted PREPARED + reservation before exiting;
        # 2) Coordinator never received YES from A (votes has no participant-a) and decided ABORT.
        a_events_mid = cluster.read_events("participant-a", tx_id)
        assert a_events_mid == [("PREPARED", "alice")], a_events_mid
        with connection(cluster.data_dir / "participant-a.db") as db:
            res_mid = db.execute("SELECT count(*) FROM reservations WHERE tx_id = ?", (tx_id,)).fetchone()[0]
            assert res_mid == 1, f"Expected A reservation to exist while crashed, got {res_mid}"
        votes_mid = cluster.read_votes(tx_id)
        assert "participant-a" not in votes_mid, votes_mid
        coord_events_mid = cluster.read_events("coordinator", tx_id)

        # Restart A without failpoint and wait for convergence.
        new_a_pid = cluster.start_node("participant-a")
        wait_until(
            lambda: json.loads(cluster.run_cli("txn", "--request-id", req_id).stdout).get("completed") is True,
            timeout=10.0, desc="S3 convergence after A restart",
        )
        evidence = assert_terminal_invariants(cluster, req_id, tx_id, expect_commit=False, expected_balances=(1000, 500))
        assert [e for e, _ in evidence["a_events"]] == ["PREPARED", "ABORTED"]

        return {
            "scenario": "S3", "request_id": req_id, "tx_id": tx_id,
            "pids_before": pids_before, "restarted_a_pid": new_a_pid,
            "crash_event": crash_event, "a_events_while_crashed": a_events_mid,
            "votes_while_crashed": votes_mid, "coord_events_while_crashed": coord_events_mid,
            "passed": True, **evidence,
        }
    finally:
        cluster.stop_all()


def verify_s4_coordinator_crash_before_decision() -> dict:
    cluster = ScenarioCluster(OUT_ROOT / "s4_c_crash_before_decision")
    try:
        pids_before = cluster.start_all(failpoints={"coordinator": "c_after_all_yes_before_decision"})
        req_id = "m4-s4-c-crash-before-decision"
        tr_proc = cluster.run_cli("transfer", "--request-id", req_id, "--from", "alice", "--to", "bob", "--amount", "200")
        assert tr_proc.returncode != 0 and "UNAVAILABLE" in tr_proc.stderr, (tr_proc.returncode, tr_proc.stderr)
        crash_event = cluster.read_crash_event("coordinator", "c_after_all_yes_before_decision")
        tx_id = crash_event["tx_id"]

        # Verify exact crash boundary: both YES persisted, decision is still NULL, no DECIDED_* event.
        coord_row_mid = cluster.read_coord_txn(tx_id)
        assert coord_row_mid["decision"] is None and coord_row_mid["completed"] == 0, coord_row_mid
        coord_events_mid = cluster.read_events("coordinator", tx_id)
        assert coord_events_mid == [
            ("PREPARING", ""), ("VOTE_YES", "participant-a"), ("VOTE_YES", "participant-b"),
        ], coord_events_mid

        # Observe blocking while coordinator is down:
        # Restart participant-a so its recovery loop actively queries GetDecision and logs BLOCKED(UNAVAILABLE).
        cluster.stop_node("participant-a")
        restarted_a_pid = cluster.start_node("participant-a")
        wait_until(
            lambda: ("BLOCKED", "UNAVAILABLE") in cluster.read_events("participant-a", tx_id),
            timeout=8.0, desc="participant-a logs BLOCKED(UNAVAILABLE)",
        )
        # Hold briefly to confirm neither participant self-aborts on timeout.
        time.sleep(0.5)
        st_a_mid = cluster.get_txn_state("participant-a", tx_id)
        st_b_mid = cluster.get_txn_state("participant-b", tx_id)
        acc_a_mid = cluster.get_account_rpc("participant-a", "alice")
        acc_b_mid = cluster.get_account_rpc("participant-b", "bob")
        assert st_a_mid.state == pb.LOCAL_PREPARED and acc_a_mid.balance == 1000 and acc_a_mid.reserved_by == tx_id
        assert st_b_mid.state == pb.LOCAL_PREPARED and acc_b_mid.balance == 500 and acc_b_mid.reserved_by == tx_id
        a_events_blocked = cluster.read_events("participant-a", tx_id)

        # Restart coordinator without failpoint -> conservative recovery persists ABORT and finishes both participants.
        restarted_c_pid = cluster.start_node("coordinator")
        wait_until(
            lambda: json.loads(cluster.run_cli("txn", "--request-id", req_id).stdout).get("completed") is True,
            timeout=10.0, desc="S4 convergence after coordinator restart",
        )
        evidence = assert_terminal_invariants(cluster, req_id, tx_id, expect_commit=False, expected_balances=(1000, 500))
        assert [e for e, _ in evidence["coord_events"] if e.startswith("DECIDED_")] == ["DECIDED_ABORT"]
        a_ev_types = [e for e, _ in evidence["a_events"]]
        assert a_ev_types[0] == "PREPARED" and "BLOCKED" in a_ev_types and a_ev_types[-1] == "ABORTED", evidence["a_events"]

        return {
            "scenario": "S4", "request_id": req_id, "tx_id": tx_id,
            "pids_before": pids_before, "restarted_a_pid": restarted_a_pid, "restarted_c_pid": restarted_c_pid,
            "crash_event": crash_event, "coord_row_while_crashed": coord_row_mid,
            "coord_events_while_crashed": coord_events_mid, "a_events_while_blocked": a_events_blocked,
            "passed": True, **evidence,
        }
    finally:
        cluster.stop_all()


def main() -> int:
    OUT_ROOT.mkdir(parents=True, exist_ok=True)
    results = []
    for name, fn in (
        ("S1_all_yes", verify_s1_all_yes),
        ("S2_b_rejects", verify_s2_b_rejects),
        ("S3_a_crash_before_yes", verify_s3_participant_crash_before_yes),
        ("S4_c_crash_before_decision", verify_s4_coordinator_crash_before_decision),
    ):
        res = fn()
        results.append(res)
        print(f"[PASS] {name} | request_id={res['request_id']} | tx_id={res['tx_id']} | "
              f"decision={res['txn_cli']['decision']} | completed={res['txn_cli']['completed']} | "
              f"balances={res['balances']}")

    summary_path = OUT_ROOT / "summary.json"
    summary_path.write_text(json.dumps(results, indent=2, ensure_ascii=False), encoding="utf-8")
    print(f"\nAll 4 M4 scenarios passed. Detailed evidence saved to: {summary_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())