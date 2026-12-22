"""Load fixed membership. Each account belongs to exactly one participant."""
import json
from pathlib import Path

def load_config(path: str | Path) -> dict:
    nodes = json.loads(Path(path).read_text(encoding="utf-8"))["nodes"]
    if len(nodes) != 3 or sum(n["role"] == "coordinator" for n in nodes.values()) != 1:
        raise ValueError("M1 requires one coordinator and two participants")
    if sum(n["role"] == "participant" for n in nodes.values()) != 2:
        raise ValueError("M1 requires two participants")
    if len({n["address"] for n in nodes.values()}) != len(nodes):
        raise ValueError("duplicate RPC addresses")
    owners = set()
    for node_id, node in nodes.items():
        if not node_id or any(c not in "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_" for c in node_id):
            raise ValueError("unsafe node ID")
        if not node["address"].startswith("127.0.0.1:"):
            raise ValueError("local addresses only")
        for account, balance in node.get("accounts", {}).items():
            if node["role"] != "participant" or account in owners or type(balance) is not int or balance < 0:
                raise ValueError("invalid account mapping")
            owners.add(account)
    return nodes
