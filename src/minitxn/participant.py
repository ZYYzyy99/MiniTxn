"""M1: health and diagnostic account reads; writes remain UNIMPLEMENTED."""
import os
import grpc
from .generated import txn_pb2 as pb, txn_pb2_grpc as rpc
from .storage import get_account

class Participant(rpc.ParticipantServicer):
    def __init__(self, node_id, db):
        self.node_id, self.db = node_id, db

    def Health(self, request, context):
        return pb.HealthReply(node_id=self.node_id, role="participant", pid=os.getpid(), ready=True)

    def GetAccount(self, request, context):
        row = get_account(self.db, request.account_id)
        if row is None:
            context.abort(grpc.StatusCode.NOT_FOUND, "account not owned by this node")
        return pb.AccountReply(account_id=row["account_id"], balance=row["balance"],
                               reserved_by=row["reserved_by"] or "")
