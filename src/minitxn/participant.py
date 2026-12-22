"""Participant-side state transitions and durable account reservations."""
import os

import grpc

from .generated import txn_pb2 as pb, txn_pb2_grpc as rpc
from .storage import connection, get_account, record_event, write_transaction

DECISION_QUERY_INTERVAL = 0.25
DECISION_QUERY_TIMEOUT = 1.0
MAX_BALANCE = (1 << 63) - 1
LOCAL_STATES = {
    "PREPARED": pb.LOCAL_PREPARED,
    "COMMITTED": pb.LOCAL_COMMITTED,
    "ABORTED": pb.LOCAL_ABORTED,
}


class Participant(rpc.ParticipantServicer):
    def __init__(self, node_id, db, coordinator_address, hooks, test_failpoint=None):
        self.node_id = node_id
        self.db = db
        self.coordinator_address = coordinator_address
        self.hooks = hooks
        self.test_failpoint = test_failpoint
        with connection(db) as conn:
            self.recovery_tx_ids = {
                row["tx_id"] for row in conn.execute("SELECT tx_id FROM local_transactions WHERE state = 'PREPARED'")
            }

    def Health(self, request, context):
        return pb.HealthReply(node_id=self.node_id, role="participant", pid=os.getpid(), ready=True)

    def GetAccount(self, request, context):
        row = get_account(self.db, request.account_id)
        if row is None:
            context.abort(grpc.StatusCode.NOT_FOUND, "account not owned by this node")
        return pb.AccountReply(account_id=row["account_id"], balance=row["balance"],
                               reserved_by=row["reserved_by"] or "")

    def GetTxnState(self, request, context):
        with connection(self.db) as db:
            row = db.execute(
                """SELECT t.state, a.tx_id AS applied FROM local_transactions t
                   LEFT JOIN applied_transactions a USING(tx_id) WHERE t.tx_id = ?""",
                (request.tx_id,),
            ).fetchone()
        if row is None:
            return pb.LocalTxnReply(tx_id=request.tx_id, state=pb.LOCAL_UNKNOWN)
        return pb.LocalTxnReply(tx_id=request.tx_id, state=LOCAL_STATES[row["state"]],
                                applied=row["applied"] is not None)

    def Prepare(self, request, context):
        tx_id = request.tx_id
        if not tx_id or not request.account_id or not request.payload_hash or not request.delta:
            context.abort(grpc.StatusCode.INVALID_ARGUMENT, "incomplete Prepare payload")
        payload = (request.account_id, request.delta, request.payload_hash)

        with write_transaction(self.db) as db:
            existing = db.execute(
                "SELECT state, account_id, delta, payload_hash FROM local_transactions WHERE tx_id = ?",
                (tx_id,),
            ).fetchone()
            if existing is not None:
                if existing["state"] == "PREPARED":
                    recorded = (existing["account_id"], existing["delta"], existing["payload_hash"])
                    if recorded != payload:
                        context.abort(grpc.StatusCode.ALREADY_EXISTS, "Prepare payload disagrees with reservation")
                    return pb.PrepareReply(vote=pb.VOTE_YES, state=pb.LOCAL_PREPARED)
                if existing["state"] == "ABORTED":
                    return pb.PrepareReply(vote=pb.VOTE_NO, state=pb.LOCAL_ABORTED, reason="already aborted")
                return pb.PrepareReply(state=pb.LOCAL_COMMITTED, reason="already committed")

            account = db.execute(
                """SELECT a.balance, r.tx_id FROM accounts a LEFT JOIN reservations r
                   USING(account_id) WHERE a.account_id = ?""",
                (request.account_id,),
            ).fetchone()
            reason = self._prepare_rejection(db, account, request.delta)
            state, vote = ("ABORTED", "NO") if reason else ("PREPARED", "YES")
            db.execute(
                """INSERT INTO local_transactions(tx_id, account_id, delta, payload_hash, state, vote)
                   VALUES (?, ?, ?, ?, ?, ?)""",
                (tx_id, *payload, state, vote),
            )
            if reason:
                record_event(db, tx_id, "VOTE_NO", reason)
                record_event(db, tx_id, "ABORTED")
                return pb.PrepareReply(vote=pb.VOTE_NO, state=pb.LOCAL_ABORTED, reason=reason)

            db.execute("INSERT INTO reservations(account_id, tx_id, delta) VALUES (?, ?, ?)",
                       (request.account_id, tx_id, request.delta))
            record_event(db, tx_id, "PREPARED", request.account_id)
        self.hooks.crash("p_after_prepared_before_vote", tx_id)
        return pb.PrepareReply(vote=pb.VOTE_YES, state=pb.LOCAL_PREPARED)

    def _prepare_rejection(self, db, account, delta):
        if account is None:
            return "account not owned by this node"
        if account["tx_id"] is not None:
            return "account already reserved"
        if not 0 <= account["balance"] + delta <= MAX_BALANCE:
            return "resulting balance out of range"
        if self.test_failpoint == "p_reject_prepare" and not db.execute(
            "SELECT 1 FROM events WHERE event_type = 'VOTE_NO' AND detail = 'p_reject_prepare'"
        ).fetchone():
            return "p_reject_prepare"
        return ""

    def Commit(self, request, context):
        if not request.tx_id:
            context.abort(grpc.StatusCode.INVALID_ARGUMENT, "tx_id is required")
        reply = self._finish(request.tx_id, "COMMITTED")
        if reply.state == pb.LOCAL_UNKNOWN:
            context.abort(grpc.StatusCode.FAILED_PRECONDITION, reply.reason)
        return reply

    def Abort(self, request, context):
        if not request.tx_id:
            context.abort(grpc.StatusCode.INVALID_ARGUMENT, "tx_id is required")
        return self._finish(request.tx_id, "ABORTED")

    def recover(self, shutdown):
        blocked = {}
        while self.recovery_tx_ids and not shutdown.is_set():
            for tx_id in sorted(self.recovery_tx_ids):
                if shutdown.is_set():
                    return
                if self._recover_one(tx_id, blocked):
                    self.recovery_tx_ids.remove(tx_id)
                    blocked.pop(tx_id, None)
            shutdown.wait(DECISION_QUERY_INTERVAL)

    def _recover_one(self, tx_id, blocked):
        with connection(self.db) as db:
            row = db.execute("SELECT state FROM local_transactions WHERE tx_id = ?", (tx_id,)).fetchone()
        if row is None or row["state"] != "PREPARED":
            return True

        try:
            with grpc.insecure_channel(self.coordinator_address) as channel:
                reply = rpc.CoordinatorStub(channel).GetDecision(pb.TxnId(tx_id=tx_id),
                                                                 timeout=DECISION_QUERY_TIMEOUT)
            target = {pb.DECISION_COMMIT: "COMMITTED", pb.DECISION_ABORT: "ABORTED"}.get(reply.decision)
            if reply.tx_id == tx_id and target is not None:
                self._finish(tx_id, target)
                return True
            reason = pb.Decision.Name(reply.decision) if reply.tx_id == tx_id else "mismatched transaction"
        except grpc.RpcError as exc:
            reason = exc.code().name

        if blocked.get(tx_id) != reason:
            with write_transaction(self.db) as db:
                row = db.execute("SELECT state FROM local_transactions WHERE tx_id = ?", (tx_id,)).fetchone()
                if row is None or row["state"] != "PREPARED":
                    return True
                record_event(db, tx_id, "BLOCKED", reason)
            blocked[tx_id] = reason
        return False

    def _finish(self, tx_id, target):
        applied = False
        with write_transaction(self.db) as db:
            row = db.execute(
                "SELECT state, account_id, delta FROM local_transactions WHERE tx_id = ?", (tx_id,),
            ).fetchone()
            if row is None:
                if target == "COMMITTED":
                    return pb.PhaseReply(state=pb.LOCAL_UNKNOWN, reason="Commit requires a prepared transaction")
                db.execute("INSERT INTO local_transactions(tx_id, state) VALUES (?, 'ABORTED')", (tx_id,))
                record_event(db, tx_id, "ABORTED", "tombstone")
            elif row["state"] == "PREPARED":
                if target == "COMMITTED":
                    db.execute("UPDATE accounts SET balance = balance + ? WHERE account_id = ?",
                               (row["delta"], row["account_id"]))
                    db.execute("INSERT INTO applied_transactions(tx_id, delta) VALUES (?, ?)",
                               (tx_id, row["delta"]))
                    applied = True
                db.execute("DELETE FROM reservations WHERE tx_id = ?", (tx_id,))
                db.execute("UPDATE local_transactions SET state = ? WHERE tx_id = ?", (target, tx_id))
                record_event(db, tx_id, target)
            elif row["state"] != target:
                record_event(db, tx_id, "PROTOCOL_ERROR", f"{row['state']} cannot change to {target}")
                return pb.PhaseReply(ack=False, state=LOCAL_STATES[row["state"]], reason="conflicting decision")
        if applied:
            self.hooks.crash("p_after_commit_before_ack", tx_id)
        return pb.PhaseReply(ack=True, state=LOCAL_STATES[target])
