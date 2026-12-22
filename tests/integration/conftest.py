import json
import os
import socket
import subprocess
import sys
import time
from pathlib import Path

import grpc
import pytest

from minitxn.fault_injection import CRASH_EXIT_CODE
from minitxn.generated import txn_pb2 as pb, txn_pb2_grpc as rpc

ROOT = Path(__file__).resolve().parents[2]


class RunningCluster:
    def __init__(self, tmp_path):
        config = json.loads((ROOT / "config/cluster.json").read_text())
        sockets = []
        try:
            for node in config["nodes"].values():
                sock = socket.socket()
                sockets.append(sock)
                sock.bind(("127.0.0.1", 0))
                node["address"] = f"127.0.0.1:{sock.getsockname()[1]}"
        finally:
            for sock in sockets:
                sock.close()
        self.config = tmp_path / "config.json"
        self.config.write_text(json.dumps(config))
        self.data = tmp_path / "data"
        self.nodes = config["nodes"]
        self.processes = {}
        self.logs = {}
        self.launches = 0

    def call(self, node_id, method, request, timeout=4):
        node = self.nodes[node_id]
        with grpc.insecure_channel(node["address"]) as channel:
            stub = rpc.CoordinatorStub(channel) if node["role"] == "coordinator" else rpc.ParticipantStub(channel)
            return getattr(stub, method)(request, timeout=timeout)

    def start(self, node_id, *, failpoint=None, pause=None):
        assert node_id not in self.processes
        command = [sys.executable, "-m", "minitxn.server", "--node", node_id,
                   "--config", str(self.config), "--data-dir", str(self.data)]
        if failpoint is not None:
            command.extend(["--test-failpoint", failpoint])
        if pause is not None:
            point, resume_file = pause
            command.extend(["--test-pause-point", point, "--test-resume-file", str(resume_file)])
        self.launches += 1
        log = self.config.parent / f"{node_id}-{self.launches}.log"
        with log.open("wb") as out:
            child = subprocess.Popen(command, cwd=ROOT, env={**os.environ, "PYTHONPATH": str(ROOT / "src")},
                                     stdout=out, stderr=subprocess.STDOUT)
        self.processes[node_id] = child
        self.logs[node_id] = log

        deadline = time.monotonic() + 8
        while time.monotonic() < deadline:
            if child.poll() is not None:
                pytest.fail(f"{node_id} exited: {log.read_text()}")
            try:
                health = self.call(node_id, "Health", pb.Empty(), timeout=.3)
                assert health.pid == child.pid and health.node_id == node_id
                if health.ready or pause is not None:
                    return health
            except grpc.RpcError:
                pass
            time.sleep(.025)
        pytest.fail(f"{node_id} never became reachable: {log.read_text()}")

    def stop(self, node_id, crash=False):
        child = self.processes.pop(node_id)
        if child.poll() is None:
            child.kill() if crash else child.terminate()
        try:
            child.wait(timeout=5)
        except subprocess.TimeoutExpired:
            child.kill()
            child.wait()

    def diagnostic(self, node_id, event, point):
        for line in self.logs[node_id].read_text().splitlines():
            if not line.startswith("{"):
                continue
            try:
                payload = json.loads(line)
            except json.JSONDecodeError:
                continue
            if payload.get("event") == event and payload.get("point") == point:
                return payload
        return None

    def expect_crash(self, node_id, point):
        child = self.processes[node_id]
        assert child.wait(timeout=5) == CRASH_EXIT_CODE, self.logs[node_id].read_text()
        diagnostic = self.diagnostic(node_id, "TEST_CRASH", point)
        assert diagnostic is not None, self.logs[node_id].read_text()
        self.stop(node_id)
        return diagnostic["tx_id"]


@pytest.fixture
def cluster_factory(tmp_path):
    env = RunningCluster(tmp_path)
    try:
        yield env
    finally:
        for node_id in list(env.processes):
            env.stop(node_id)


@pytest.fixture
def cluster(cluster_factory, request):
    env = cluster_factory
    reject_prepare = getattr(request, "param", False)
    health = {
        node_id: env.start(node_id, failpoint="p_reject_prepare" if reject_prepare and node_id == "participant-b" else None)
        for node_id in env.nodes
    }
    return health, env.start, env.stop, env.call, env.data


@pytest.fixture
def cluster_env(cluster_factory):
    env = cluster_factory
    for node_id in env.nodes:
        env.start(node_id)
    return env
