"""Client communicates exclusively via gRPC."""
import argparse
import json
import sys
import grpc
from google.protobuf.json_format import MessageToDict
from .config import load_config
from .generated import txn_pb2 as pb, txn_pb2_grpc as rpc

def main():
    p = argparse.ArgumentParser()
    p.add_argument("--config", default="config/cluster.json")
    sub = p.add_subparsers(dest="command", required=True)
    sub.add_parser("health")
    a = sub.add_parser("account")
    a.add_argument("--id", required=True)
    t = sub.add_parser("transfer")
    t.add_argument("--request-id", required=True)
    t.add_argument("--from", dest="source", required=True)
    t.add_argument("--to", dest="target", required=True)
    t.add_argument("--amount", type=int, required=True)
    q = sub.add_parser("txn")
    q.add_argument("--request-id", required=True)
    args = p.parse_args()
    nodes = load_config(args.config)
    try:
        if args.command == "health":
            for node in nodes.values():
                with grpc.insecure_channel(node["address"]) as ch:
                    stub = rpc.CoordinatorStub(ch) if node["role"] == "coordinator" else rpc.ParticipantStub(ch)
                    print(json.dumps(MessageToDict(stub.Health(pb.Empty(), timeout=3)), ensure_ascii=False))
        elif args.command == "account":
            owner = next((n for n in nodes.values() if args.id in n.get("accounts", {})), None)
            if owner is None:
                p.error("unknown account")
            with grpc.insecure_channel(owner["address"]) as ch:
                reply = rpc.ParticipantStub(ch).GetAccount(pb.AccountQuery(account_id=args.id), timeout=3)
                print(json.dumps(MessageToDict(reply), ensure_ascii=False))
        else:
            coordinator = next(n for n in nodes.values() if n["role"] == "coordinator")
            with grpc.insecure_channel(coordinator["address"]) as ch:
                stub = rpc.CoordinatorStub(ch)
                if args.command == "transfer":
                    reply = stub.SubmitTransfer(pb.TransferRequest(request_id=args.request_id, from_account=args.source,
                        to_account=args.target, amount=args.amount), timeout=5)
                else:
                    reply = stub.GetTxn(pb.TxnQuery(request_id=args.request_id), timeout=5)
                print(json.dumps(MessageToDict(reply), ensure_ascii=False))
    except grpc.RpcError as exc:
        print(f"{exc.code().name}: {exc.details()}", file=sys.stderr)
        return 1
    return 0

if __name__ == "__main__":
    sys.exit(main())
