#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
python -m grpc_tools.protoc -Iproto --python_out=src/minitxn/generated --grpc_python_out=src/minitxn/generated proto/txn.proto
python - <<'PY'
from pathlib import Path
p = Path("src/minitxn/generated/txn_pb2_grpc.py")
p.write_text(p.read_text().replace("import txn_pb2 as txn__pb2", "from . import txn_pb2 as txn__pb2"))
PY
