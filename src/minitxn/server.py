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
from .participant import Participant
from .storage import initialize
from .generated import txn_pb2_grpc as rpc

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", default="config/cluster.json")
    parser.add_argument("--data-dir", default="runs/default")
    parser.add_argument("--node", required=True)
    parser.add_argument("--test-failpoint", choices=["p_reject_prepare"], help=argparse.SUPPRESS)
    args = parser.parse_args()
    nodes = load_config(args.config)
    node = nodes[args.node]
    if args.test_failpoint and node["role"] != "participant":
        parser.error("--test-failpoint requires a participant")
    db = Path(args.data_dir).resolve() / (args.node + ".db")
    # Disable SO_REUSEPORT: two instances must not silently share a port.
    server = grpc.server(ThreadPoolExecutor(max_workers=8), options=[("grpc.so_reuseport", 0)])
    if node["role"] == "coordinator":
        rpc.add_CoordinatorServicer_to_server(Coordinator(args.node, db, nodes), server)
    else:
        rpc.add_ParticipantServicer_to_server(Participant(args.node, db, args.test_failpoint), server)
    if not server.add_insecure_port(node["address"]):
        raise RuntimeError("cannot bind node")
    initialize(db, args.node, node["role"], node.get("accounts", {}))
    shutdown = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_: shutdown.set())
    signal.signal(signal.SIGINT, lambda *_: shutdown.set())
    server.start()
    print(json.dumps({"event":"READY","node_id":args.node,"pid":os.getpid(),"address":node["address"],"db":str(db)}), flush=True)
    # Signal handlers only notify; gRPC shutdown happens in regular control flow.
    while not shutdown.wait(0.2):
        pass
    server.stop(0).wait(timeout=3)

if __name__ == "__main__":
    main()
