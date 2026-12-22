"""M1: health RPC only. Generated base methods reject unimplemented protocol RPCs."""
import os
from .generated import txn_pb2 as pb, txn_pb2_grpc as rpc

class Coordinator(rpc.CoordinatorServicer):
    def __init__(self, node_id):
        self.node_id = node_id

    def Health(self, request, context):
        return pb.HealthReply(node_id=self.node_id, role="coordinator", pid=os.getpid(), ready=True)
