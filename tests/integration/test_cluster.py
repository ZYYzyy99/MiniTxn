import json
import os
import socket
import subprocess
import sys
import time
from pathlib import Path
import grpc
import pytest
from minitxn.generated import txn_pb2 as pb, txn_pb2_grpc as rpc
from minitxn.storage import connection

ROOT = Path(__file__).resolve().parents[2]

@pytest.fixture
def cluster(tmp_path, request):
    reject_prepare = getattr(request, "param", False)
    config = json.loads((ROOT / "config/cluster.json").read_text())
    # Allocate distinct free loopback ports. Release only after choosing all three.
    sockets = []
    try:
        for node in config["nodes"].values():
            s = socket.socket()
            s.bind(("127.0.0.1", 0))
            sockets.append(s)
            node["address"] = f"127.0.0.1:{s.getsockname()[1]}"
    finally:
        for s in sockets:
            s.close()
    cfg = tmp_path / "config.json"
    cfg.write_text(json.dumps(config))
    data = tmp_path / "data"
    nodes = config["nodes"]
    procs = {}
    def stop(node_id, crash=False):
        child = procs.pop(node_id)
        if child.poll() is None:
            child.kill() if crash else child.terminate()
        try:
            child.wait(timeout=5)
        except subprocess.TimeoutExpired:
            child.kill()
            child.wait()
        child.stdout.close()
    def stub(node_id, ch):
        return rpc.CoordinatorStub(ch) if nodes[node_id]["role"] == "coordinator" else rpc.ParticipantStub(ch)
    def start(node_id):
        command = [sys.executable, "-m", "minitxn.server", "--node", node_id,
                   "--config", str(cfg), "--data-dir", str(data)]
        if reject_prepare and node_id == "participant-b":
            command.extend(["--test-failpoint", "p_reject_prepare"])
        child = subprocess.Popen(command, cwd=ROOT, env={**os.environ, "PYTHONPATH": str(ROOT / "src")},
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        procs[node_id] = child
        deadline = time.monotonic() + 8
        while time.monotonic() < deadline:
            if child.poll() is not None:
                pytest.fail(f"{node_id} exited: {child.stdout.read()}")
            try:
                # Fresh channel prevents connection backoff from delaying startup polling.
                with grpc.insecure_channel(nodes[node_id]["address"]) as ch:
                    h = stub(node_id,ch).Health(pb.Empty(), timeout=.3)
                assert h.pid == child.pid and h.node_id == node_id and h.ready
                return h
            except grpc.RpcError:
                time.sleep(.05)
        pytest.fail(f"{node_id} never became ready")
    def call(node_id, method, request):
        with grpc.insecure_channel(nodes[node_id]["address"]) as ch:
            return getattr(stub(node_id,ch),method)(request, timeout=2)
    try:
        health = {node: start(node) for node in nodes}
        yield health, start, stop, call, data
    finally:
        for node_id in list(procs):
            stop(node_id)

def test_real_processes_rpc_and_node_ownership(cluster):
    health, _, _, call, data = cluster
    assert len({h.pid for h in health.values()}) == 3
    assert all(h.pid != os.getpid() for h in health.values())
    assert call("participant-a", "GetAccount", pb.AccountQuery(account_id="alice")).balance == 1000
    assert call("participant-b", "GetAccount", pb.AccountQuery(account_id="bob")).balance == 500
    with pytest.raises(grpc.RpcError) as error:
        call("participant-a", "GetAccount", pb.AccountQuery(account_id="bob"))
    assert error.value.code() == grpc.StatusCode.NOT_FOUND
    assert {p.name for p in data.glob("*.db")} == {"coordinator.db", "participant-a.db", "participant-b.db"}

def test_crash_restart_preserves_local_state(cluster):
    _, start, stop, call, data = cluster
    stop("participant-a", crash=True)
    # Test fixture only: seed a changed durable row while server stopped.
    with connection(data / "participant-a.db") as db:
        db.execute("UPDATE accounts SET balance=800 WHERE account_id='alice'")
    start("participant-a")
    assert call("participant-a", "GetAccount", pb.AccountQuery(account_id="alice")).balance == 800
    assert call("participant-b", "GetAccount", pb.AccountQuery(account_id="bob")).balance == 500


@pytest.mark.parametrize(("cluster", "aborted"), [(False, False), (True, True)], indirect=["cluster"],
                         ids=["T01-commit", "T02-b-rejects"])
def test_transfer_reaches_expected_terminal_state(cluster, aborted):
    _, _, _, call, data = cluster
    transfer = pb.TransferRequest(request_id="m2-transfer", from_account="alice", to_account="bob", amount=200)
    result = call("coordinator", "SubmitTransfer", transfer)
    expected_decision = pb.DECISION_ABORT if aborted else pb.DECISION_COMMIT
    assert result.completed and result.decision == expected_decision
    assert result.votes == {"participant-a": pb.VOTE_YES, "participant-b": pb.VOTE_NO if aborted else pb.VOTE_YES}
    assert set(result.acknowledgements) == {"participant-a", "participant-b"}
    if aborted:
        assert "p_reject_prepare" in result.reason

    txn = pb.TxnId(tx_id=result.tx_id)
    assert call("coordinator", "GetTxn", pb.TxnQuery(request_id=transfer.request_id)) == result
    assert call("coordinator", "SubmitTransfer", transfer) == result
    conflict = pb.TransferRequest(request_id=transfer.request_id, from_account="alice", to_account="bob", amount=201)
    with pytest.raises(grpc.RpcError) as error:
        call("coordinator", "SubmitTransfer", conflict)
    assert error.value.code() == grpc.StatusCode.ALREADY_EXISTS
    assert call("coordinator", "GetDecision", txn).decision == expected_decision
    with connection(data / "coordinator.db") as db:
        votes = dict(db.execute("SELECT participant_id, vote FROM votes WHERE tx_id = ?", (result.tx_id,)))
        assert votes == {"participant-a": "YES", "participant-b": "NO" if aborted else "YES"}
        events = [r["event_type"] for r in db.execute(
            "SELECT event_type FROM events WHERE tx_id = ? ORDER BY seq", (result.tx_id,),
        )]
        assert events == ["PREPARING", "VOTE_YES", "VOTE_NO" if aborted else "VOTE_YES",
                          "DECIDED_ABORT" if aborted else "DECIDED_COMMIT", "ACK", "ACK", "DONE"]

    expected_state = pb.LOCAL_ABORTED if aborted else pb.LOCAL_COMMITTED
    balances = (1000, 500) if aborted else (800, 700)
    for (node_id, account), balance in zip((("participant-a", "alice"), ("participant-b", "bob")), balances):
        duplicate = call(node_id, "Abort" if aborted else "Commit", txn)
        assert duplicate.ack and duplicate.state == expected_state
        local = call(node_id, "GetTxnState", txn)
        assert local.state == expected_state and local.applied == (not aborted)
        account_state = call(node_id, "GetAccount", pb.AccountQuery(account_id=account))
        assert account_state.balance == balance and account_state.reserved_by == ""
        with connection(data / (node_id + ".db")) as db:
            assert db.execute("SELECT count(*) FROM reservations WHERE tx_id = ?", (result.tx_id,)).fetchone()[0] == 0
            applied = db.execute("SELECT count(*) FROM applied_transactions WHERE tx_id = ?",
                                 (result.tx_id,)).fetchone()[0]
            assert applied == (0 if aborted else 1)

    with connection(data / "participant-a.db") as db:
        events = [r["event_type"] for r in db.execute(
            "SELECT event_type FROM events WHERE tx_id = ? ORDER BY seq", (result.tx_id,),
        )]
    assert events == ["PREPARED", "ABORTED" if aborted else "COMMITTED"]
    if aborted:
        # A new request against the same B process must pass the consumed test point.
        transfer.request_id = "after-one-shot"
        retry = call("coordinator", "SubmitTransfer", transfer)
        assert retry.decision == pb.DECISION_COMMIT and retry.completed


def test_insufficient_funds_aborts_before_second_prepare(cluster):
    _, _, _, call, data = cluster
    result = call("coordinator", "SubmitTransfer", pb.TransferRequest(
        request_id="insufficient-funds", from_account="alice", to_account="bob", amount=1200,
    ))
    assert result.completed and result.decision == pb.DECISION_ABORT
    assert result.votes == {"participant-a": pb.VOTE_NO}
    assert set(result.acknowledgements) == {"participant-a", "participant-b"}
    assert call("participant-a", "GetAccount", pb.AccountQuery(account_id="alice")).balance == 1000
    assert call("participant-b", "GetAccount", pb.AccountQuery(account_id="bob")).balance == 500

    with connection(data / "participant-b.db") as db:
        events = list(db.execute("SELECT event_type, detail FROM events WHERE tx_id = ?", (result.tx_id,)))
        assert [tuple(event) for event in events] == [("ABORTED", "tombstone")]


def test_reordered_and_conflicting_participant_messages(cluster):
    _, _, _, call, _ = cluster
    node_id = "participant-a"
    tombstone = pb.TxnId(tx_id="abort-first")
    assert call(node_id, "Abort", tombstone).ack
    request = pb.PrepareRequest(tx_id=tombstone.tx_id, account_id="alice", delta=-200, payload_hash="hash")
    assert call(node_id, "Prepare", request).vote == pb.VOTE_NO
    assert not call(node_id, "Commit", tombstone).ack

    request.tx_id = "prepared"
    assert call(node_id, "Prepare", request).vote == pb.VOTE_YES
    assert call(node_id, "Prepare", request).vote == pb.VOTE_YES
    request.delta = -300
    with pytest.raises(grpc.RpcError) as error:
        call(node_id, "Prepare", request)
    assert error.value.code() == grpc.StatusCode.ALREADY_EXISTS
    account = call(node_id, "GetAccount", pb.AccountQuery(account_id="alice"))
    assert account.balance == 1000 and account.reserved_by == request.tx_id
    assert call(node_id, "Abort", pb.TxnId(tx_id=request.tx_id)).ack
