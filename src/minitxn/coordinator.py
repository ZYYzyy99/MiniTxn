"""Coordinate a single active two-phase commit transaction."""
import hashlib
import json
import os
from threading import Event, Lock
from uuid import uuid4

import grpc

from .generated import txn_pb2 as pb, txn_pb2_grpc as rpc
from .storage import connection, record_event, write_transaction

RPC_TIMEOUT = 1.0
MIN_RETRY_DELAY = 0.25
MAX_RETRY_DELAY = 2.0
DECISIONS = {None: pb.DECISION_PENDING, "COMMIT": pb.DECISION_COMMIT, "ABORT": pb.DECISION_ABORT}
VOTES = {"YES": pb.VOTE_YES, "NO": pb.VOTE_NO}


class Coordinator(rpc.CoordinatorServicer):
    def __init__(self, node_id, db, nodes, hooks):
        self.node_id = node_id
        self.db = db
        self.nodes = nodes
        self.hooks = hooks
        self.recovery_ready = Event()
        self.delivery_lock = Lock()
        self.owners = {
            account: participant_id
            for participant_id, node in nodes.items()
            for account in node.get("accounts", {})
        }

    def Health(self, request, context):
        return pb.HealthReply(node_id=self.node_id, role="coordinator", pid=os.getpid(),
                              ready=self.recovery_ready.is_set())

    def SubmitTransfer(self, request, context):
        source = self.owners.get(request.from_account)
        target = self.owners.get(request.to_account)

        operations = (
            (source, request.from_account, -request.amount),
            (target, request.to_account, request.amount),
        )
        payload = json.dumps(operations, separators=(",", ":"))
        payload_hash = hashlib.sha256(payload.encode()).hexdigest()

        # WAL readers can serve replays while the recovery scan holds the write lock.
        with connection(self.db) as db:
            db.execute("BEGIN")
            existing = self._replay(db, request.request_id, payload_hash, payload, context)
            if existing is not None:
                return existing
        if not self.recovery_ready.is_set():
            context.abort(grpc.StatusCode.RESOURCE_EXHAUSTED, "BUSY")

        with write_transaction(self.db) as db:
            existing = self._replay(db, request.request_id, payload_hash, payload, context)
            if existing is not None:
                return existing
            if db.execute("SELECT 1 FROM transactions WHERE completed = 0").fetchone():
                context.abort(grpc.StatusCode.RESOURCE_EXHAUSTED, "BUSY")
            if not request.request_id.strip() or request.amount <= 0 or request.from_account == request.to_account:
                context.abort(grpc.StatusCode.INVALID_ARGUMENT, "request ID, positive amount and distinct accounts required")
            if source is None or target is None or source == target:
                context.abort(grpc.StatusCode.INVALID_ARGUMENT, "accounts must belong to two distinct participants")

            tx_id = uuid4().hex
            db.execute(
                "INSERT INTO transactions(tx_id, request_id, payload_hash, payload_json) VALUES (?, ?, ?, ?)",
                (tx_id, request.request_id, payload_hash, payload),
            )
            record_event(db, tx_id, "PREPARING")

        decision, reason = self._prepare(tx_id, payload_hash, operations)
        if decision == "COMMIT":
            self.hooks.crash("c_after_all_yes_before_decision", tx_id)
        # Keep the first delivery pass and the retry worker from sending concurrently.
        with self.delivery_lock:
            with write_transaction(self.db) as db:
                self._record_decision(db, tx_id, decision, reason)
            self.hooks.crash("c_after_decision_before_send", tx_id)
            complete = self._deliver(tx_id)
            if complete:
                self.hooks.crash("c_after_done_before_client_reply", tx_id)
        return self.GetTxn(pb.TxnQuery(tx_id=tx_id), context)

    def _replay(self, db, request_id, payload_hash, payload, context):
        row = db.execute(
            "SELECT tx_id, payload_hash, payload_json FROM transactions WHERE request_id = ?", (request_id,),
        ).fetchone()
        if row is None:
            return None
        if (row["payload_hash"], row["payload_json"]) != (payload_hash, payload):
            context.abort(grpc.StatusCode.ALREADY_EXISTS, "request_id already used with different transfer")
        return self._txn_reply(db, row["tx_id"])

    def _record_decision(self, db, tx_id, decision, reason):
        updated = db.execute("UPDATE transactions SET decision = ? WHERE tx_id = ? AND decision IS NULL",
                             (decision, tx_id))
        if updated.rowcount != 1:
            raise RuntimeError(f"transaction {tx_id} already has a decision")
        record_event(db, tx_id, "DECIDED_" + decision, reason)

    def recover(self, shutdown):
        with write_transaction(self.db) as db:
            self.hooks.pause("c_before_recovery_scan")
            if shutdown.is_set():
                return
            undecided = db.execute("SELECT tx_id FROM transactions WHERE completed = 0 AND decision IS NULL")
            for row in undecided:
                self._record_decision(db, row["tx_id"], "ABORT", "coordinator restarted before recording a decision")
        self.recovery_ready.set()

        delay = MIN_RETRY_DELAY
        while not shutdown.is_set():
            with connection(self.db) as db:
                row = db.execute(
                    "SELECT tx_id FROM transactions WHERE completed = 0 AND decision IS NOT NULL",
                ).fetchone()
            if row is not None:
                with self.delivery_lock:
                    complete = self._deliver(row["tx_id"])
                delay = MIN_RETRY_DELAY if complete else min(delay * 2, MAX_RETRY_DELAY)
            else:
                delay = MIN_RETRY_DELAY
            shutdown.wait(delay)

    def _prepare(self, tx_id, payload_hash, operations):
        for node_id, account_id, delta in operations:
            request = pb.PrepareRequest(tx_id=tx_id, account_id=account_id, delta=delta, payload_hash=payload_hash)
            try:
                with grpc.insecure_channel(self.nodes[node_id]["address"]) as channel:
                    reply = rpc.ParticipantStub(channel).Prepare(request, timeout=RPC_TIMEOUT)
            except grpc.RpcError as exc:
                return "ABORT", f"{node_id} Prepare RPC: {exc.code().name}"

            if (reply.vote, reply.state) == (pb.VOTE_YES, pb.LOCAL_PREPARED):
                vote = "YES"
            elif (reply.vote, reply.state) == (pb.VOTE_NO, pb.LOCAL_ABORTED):
                vote = "NO"
            else:
                return "ABORT", f"{node_id} returned an invalid Prepare response"
            with write_transaction(self.db) as db:
                db.execute("INSERT INTO votes(tx_id, participant_id, vote) VALUES (?, ?, ?)", (tx_id, node_id, vote))
                record_event(db, tx_id, "VOTE_" + vote, node_id)
            if vote == "NO":
                return "ABORT", f"{node_id}: {reply.reason or 'voted NO'}"
            if node_id == operations[0][0]:
                self.hooks.pause("c_after_first_yes", tx_id)
        return "COMMIT", ""

    def _deliver(self, tx_id):
        with connection(self.db) as db:
            row = db.execute("SELECT decision, completed, payload_json FROM transactions WHERE tx_id = ?",
                             (tx_id,)).fetchone()
            decision = row["decision"]
            if row["completed"]:
                return True
            confirmed = {
                ack["participant_id"]
                for ack in db.execute("SELECT participant_id FROM acknowledgements WHERE tx_id = ? AND decision = ?",
                                      (tx_id, decision))
            }
        participants = [node_id for node_id, _, _ in json.loads(row["payload_json"])]
        request = pb.TxnId(tx_id=tx_id)
        expected = pb.LOCAL_COMMITTED if decision == "COMMIT" else pb.LOCAL_ABORTED
        complete = True
        for node_id in participants:
            if node_id in confirmed:
                continue
            try:
                with grpc.insecure_channel(self.nodes[node_id]["address"]) as channel:
                    stub = rpc.ParticipantStub(channel)
                    send = stub.Commit if decision == "COMMIT" else stub.Abort
                    reply = send(request, timeout=RPC_TIMEOUT)
                if reply.ack and reply.state == expected:
                    with write_transaction(self.db) as db:
                        db.execute(
                            "INSERT INTO acknowledgements(tx_id, participant_id, decision) VALUES (?, ?, ?)",
                            (tx_id, node_id, decision),
                        )
                        record_event(db, tx_id, "ACK", node_id)
                    if node_id == participants[0] and participants[1] not in confirmed:
                        self.hooks.crash(f"c_after_first_{decision.lower()}_ack", tx_id)
                    continue
                reason = reply.reason or "unexpected ACK state"
            except grpc.RpcError as exc:
                reason = exc.code().name
            complete = False
            with write_transaction(self.db) as db:
                record_event(db, tx_id, "ACK_PENDING", f"{node_id}: {reason}")

        if complete:
            with write_transaction(self.db) as db:
                db.execute("UPDATE transactions SET completed = 1 WHERE tx_id = ?", (tx_id,))
                record_event(db, tx_id, "DONE")
        return complete

    def GetTxn(self, request, context):
        key = request.WhichOneof("key")
        if key is None or not getattr(request, key):
            context.abort(grpc.StatusCode.INVALID_ARGUMENT, "tx_id or request_id is required")
        with connection(self.db) as db:
            db.execute("BEGIN")
            tx_id = request.tx_id
            if key == "request_id":
                row = db.execute("SELECT tx_id FROM transactions WHERE request_id = ?", (request.request_id,)).fetchone()
                if row is None:
                    context.abort(grpc.StatusCode.NOT_FOUND, "unknown transaction")
                tx_id = row["tx_id"]
            reply = self._txn_reply(db, tx_id)
        if reply is None:
            context.abort(grpc.StatusCode.NOT_FOUND, "unknown transaction")
        return reply

    def GetDecision(self, request, context):
        with connection(self.db) as db:
            row = db.execute("SELECT decision FROM transactions WHERE tx_id = ?", (request.tx_id,)).fetchone()
        decision = pb.DECISION_UNKNOWN if row is None else DECISIONS[row["decision"]]
        return pb.DecisionReply(tx_id=request.tx_id, decision=decision)

    def _txn_reply(self, db, tx_id):
        row = db.execute("SELECT decision, completed FROM transactions WHERE tx_id = ?", (tx_id,)).fetchone()
        if row is None:
            return None
        decision = row["decision"]
        if row["completed"]:
            status = "COMMITTED" if decision == "COMMIT" else "ABORTED"
        elif decision:
            status = decision + "_DECIDED_PENDING_ACK"
        else:
            status = "IN_PROGRESS"
        votes = db.execute("SELECT participant_id, vote FROM votes WHERE tx_id = ?", (tx_id,))
        acks = db.execute(
            "SELECT participant_id FROM acknowledgements WHERE tx_id = ? ORDER BY participant_id", (tx_id,),
        )
        reason = db.execute("SELECT detail FROM events WHERE tx_id = ? AND event_type = 'DECIDED_ABORT'",
                            (tx_id,)).fetchone()
        return pb.TxnReply(tx_id=tx_id, decision=DECISIONS[decision], completed=bool(row["completed"]),
                           status=status, reason=reason["detail"] if reason else "",
                           votes={vote["participant_id"]: VOTES[vote["vote"]] for vote in votes},
                           acknowledgements=[ack["participant_id"] for ack in acks])
