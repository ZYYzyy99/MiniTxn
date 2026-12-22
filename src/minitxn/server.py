"""Run exactly one node per OS process."""
import argparse
import json
import os
import signal
import threading
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import grpc

from .config import load_config
from .coordinator import Coordinator
from .fault_injection import CRASH_POINTS, PAUSE_POINTS, FaultInjection
from .generated import txn_pb2_grpc as rpc
from .participant import Participant
from .storage import initialize


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", default="config/cluster.json")
    parser.add_argument("--data-dir", default="runs/default")
    parser.add_argument("--node", required=True)
    parser.add_argument("--test-failpoint", choices=["p_reject_prepare", *CRASH_POINTS["coordinator"],
                                                      *CRASH_POINTS["participant"]], help=argparse.SUPPRESS)
    parser.add_argument("--test-pause-point", choices=PAUSE_POINTS, help=argparse.SUPPRESS)
    parser.add_argument("--test-resume-file", type=Path, help=argparse.SUPPRESS)
    args = parser.parse_args()
    nodes = load_config(args.config)
    node = nodes[args.node]
    role = node["role"]
    allowed = CRASH_POINTS[role] + (("p_reject_prepare",) if role == "participant" else ())
    if args.test_failpoint and args.test_failpoint not in allowed:
        parser.error("--test-failpoint is not supported by this node role")
    if args.test_pause_point and (role != "coordinator" or not args.test_resume_file):
        parser.error("--test-pause-point requires a coordinator and --test-resume-file")

    db = Path(args.data_dir).resolve() / (args.node + ".db")
    shutdown = threading.Event()
    hooks = FaultInjection(args.node, shutdown, crash_point=args.test_failpoint, pause_point=args.test_pause_point,
                           resume_file=args.test_resume_file)
    initialize(db, args.node, role, node.get("accounts", {}))

    # Disable SO_REUSEPORT: two instances must not silently share a port.
    server = grpc.server(ThreadPoolExecutor(max_workers=8), options=[("grpc.so_reuseport", 0)])
    if role == "coordinator":
        service = Coordinator(args.node, db, nodes, hooks)
        rpc.add_CoordinatorServicer_to_server(service, server)
    else:
        coordinator_address = next(config["address"] for config in nodes.values() if config["role"] == "coordinator")
        service = Participant(args.node, db, coordinator_address, hooks, args.test_failpoint)
        rpc.add_ParticipantServicer_to_server(service, server)
    if not server.add_insecure_port(node["address"]):
        raise RuntimeError("cannot bind node")

    recovery_failed = threading.Event()

    def recover():
        try:
            service.recover(shutdown)
        except Exception:
            recovery_failed.set()
            shutdown.set()
            raise

    signal.signal(signal.SIGTERM, lambda *_: shutdown.set())
    signal.signal(signal.SIGINT, lambda *_: shutdown.set())
    server.start()
    worker = threading.Thread(target=recover, name="recovery", daemon=True)
    worker.start()

    # During coordinator startup, Health.ready is false but diagnostic RPCs work.
    if role == "coordinator":
        while not shutdown.is_set() and not service.recovery_ready.wait(0.1):
            pass
    if not shutdown.is_set():
        print(json.dumps({"event": "READY", "node_id": args.node, "pid": os.getpid(),
                          "address": node["address"], "db": str(db)}), flush=True)
    shutdown.wait()
    server.stop(0).wait(timeout=3)
    worker.join(timeout=3)
    return int(recovery_failed.is_set())


if __name__ == "__main__":
    raise SystemExit(main())
