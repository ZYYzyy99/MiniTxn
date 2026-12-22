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
def cluster(tmp_path):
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
        child = subprocess.Popen([sys.executable, "-m", "minitxn.server", "--node", node_id,
            "--config", str(cfg), "--data-dir", str(data)],
            cwd=ROOT, env={**os.environ, "PYTHONPATH": str(ROOT / "src")},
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

def test_no_false_success_for_unimplemented_protocol(cluster):
    _, _, _, call, _ = cluster
    with pytest.raises(grpc.RpcError) as error:
        call("coordinator","SubmitTransfer",pb.TransferRequest(request_id="m1",from_account="alice",to_account="bob",amount=200))
    assert error.value.code() == grpc.StatusCode.UNIMPLEMENTED
