import time
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from threading import Barrier

import grpc
import pytest

from minitxn.generated import txn_pb2 as pb
from minitxn.storage import connection

COORDINATOR = "coordinator"
A = "participant-a"
B = "participant-b"


def transfer(request_id, amount=200):
    return pb.TransferRequest(request_id=request_id, from_account="alice", to_account="bob", amount=amount)


def submit(env, request):
    return env.call(COORDINATOR, "SubmitTransfer", request)


def query(env, request_id):
    return env.call(COORDINATOR, "GetTxn", pb.TxnQuery(request_id=request_id))


def rpc_error(call, code, detail=None):
    with pytest.raises(grpc.RpcError) as error:
        call()
    assert error.value.code() == code
    if detail is not None:
        assert error.value.details() == detail


def eventually(condition, timeout=8):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = condition()
        if value:
            return value
        time.sleep(.025)
    pytest.fail("condition did not become true before deadline")


def events(env, node, tx_id):
    with connection(env.data / (node + ".db")) as db:
        return [tuple(row) for row in db.execute(
            "SELECT event_type, detail FROM events WHERE tx_id = ? ORDER BY seq", (tx_id,),
        )]


def assert_prepared(env, node_id, account, tx_id, balance):
    state = env.call(node_id, "GetTxnState", pb.TxnId(tx_id=tx_id))
    assert state.state == pb.LOCAL_PREPARED and not state.applied
    reply = env.call(node_id, "GetAccount", pb.AccountQuery(account_id=account))
    assert reply.balance == balance and reply.reserved_by == tx_id


def assert_completed(env, request_id, tx_id, committed):
    def completed_result():
        reply = query(env, request_id)
        return reply if reply.completed else None

    reply = eventually(completed_result)
    decision = pb.DECISION_COMMIT if committed else pb.DECISION_ABORT
    state = pb.LOCAL_COMMITTED if committed else pb.LOCAL_ABORTED
    assert reply.tx_id == tx_id and reply.decision == decision
    assert set(reply.acknowledgements) == {A, B}
    assert env.call(COORDINATOR, "GetDecision", pb.TxnId(tx_id=tx_id)).decision == decision
    balances = (800, 700) if committed else (1000, 500)
    for (node_id, account), balance in zip(((A, "alice"), (B, "bob")), balances):
        local = env.call(node_id, "GetTxnState", pb.TxnId(tx_id=tx_id))
        assert local.state == state and local.applied == committed
        reply_account = env.call(node_id, "GetAccount", pb.AccountQuery(account_id=account))
        assert reply_account.balance == balance and reply_account.reserved_by == ""
        with connection(env.data / (node_id + ".db")) as db:
            assert db.execute("SELECT count(*) FROM reservations WHERE tx_id = ?", (tx_id,)).fetchone()[0] == 0
            assert db.execute("SELECT count(*) FROM applied_transactions WHERE tx_id = ?",
                              (tx_id,)).fetchone()[0] == int(committed)
    return reply


def test_T03_participant_exits_before_yes(cluster_env):
    env = cluster_env
    point = "p_after_prepared_before_vote"
    env.stop(A)
    env.start(A, failpoint=point)
    result = submit(env, transfer("t03-before-yes"))
    tx_id = env.expect_crash(A, point)
    assert result.tx_id == tx_id and result.decision == pb.DECISION_ABORT and not result.completed
    assert A not in result.votes
    assert events(env, A, tx_id) == [("PREPARED", "alice")]

    env.start(A)
    assert_completed(env, "t03-before-yes", tx_id, committed=False)


def test_T03_participant_exits_after_yes(cluster_env, tmp_path):
    env = cluster_env
    point = "c_after_first_yes"
    resume = tmp_path / "resume-first-yes"
    env.stop(COORDINATOR)
    env.start(COORDINATOR, pause=(point, resume))
    with ThreadPoolExecutor(max_workers=1) as pool:
        submission = pool.submit(submit, env, transfer("t03-after-yes"))
        try:
            gate = eventually(lambda: env.diagnostic(COORDINATOR, "TEST_PAUSE", point))
            tx_id = gate["tx_id"]
            assert query(env, "t03-after-yes").votes == {A: pb.VOTE_YES}
            assert_prepared(env, A, "alice", tx_id, 1000)
            env.stop(A, crash=True)
        finally:
            resume.touch()
        result = submission.result(timeout=5)
    assert result.decision == pb.DECISION_COMMIT and not result.completed
    assert result.votes == {A: pb.VOTE_YES, B: pb.VOTE_YES}

    env.start(A)
    assert_completed(env, "t03-after-yes", tx_id, committed=True)


def test_T04_coordinator_exits_before_decision(cluster_env):
    env = cluster_env
    point = "c_after_all_yes_before_decision"
    env.stop(COORDINATOR)
    env.start(COORDINATOR, failpoint=point)
    rpc_error(lambda: submit(env, transfer("t04")), grpc.StatusCode.UNAVAILABLE)
    tx_id = env.expect_crash(COORDINATOR, point)
    assert events(env, COORDINATOR, tx_id) == [
        ("PREPARING", ""), ("VOTE_YES", A), ("VOTE_YES", B),
    ]
    env.stop(A)
    env.start(A)
    eventually(lambda: ("BLOCKED", "UNAVAILABLE") in events(env, A, tx_id))
    assert_prepared(env, A, "alice", tx_id, 1000)
    assert_prepared(env, B, "bob", tx_id, 500)

    env.start(COORDINATOR)
    reply = assert_completed(env, "t04", tx_id, committed=False)
    assert reply.votes == {A: pb.VOTE_YES, B: pb.VOTE_YES}
    assert [event for event, _ in events(env, COORDINATOR, tx_id) if event.startswith("DECIDED_")] == ["DECIDED_ABORT"]


def test_T04_restarted_participant_waits_on_pending_decision(cluster_env, tmp_path):
    env = cluster_env
    point = "c_after_first_yes"
    resume = tmp_path / "resume-pending"
    env.stop(COORDINATOR)
    env.start(COORDINATOR, pause=(point, resume))
    with ThreadPoolExecutor(max_workers=1) as pool:
        submission = pool.submit(submit, env, transfer("t04-pending"))
        try:
            gate = eventually(lambda: env.diagnostic(COORDINATOR, "TEST_PAUSE", point))
            tx_id = gate["tx_id"]
            env.stop(A)
            env.start(A)
            eventually(lambda: ("BLOCKED", "DECISION_PENDING") in events(env, A, tx_id))
            assert_prepared(env, A, "alice", tx_id, 1000)
        finally:
            resume.touch()
        assert submission.result(timeout=5).decision == pb.DECISION_COMMIT
    assert_completed(env, "t04-pending", tx_id, committed=True)


def test_T04_restarted_participant_waits_on_unknown_decision(cluster_env):
    env = cluster_env
    tx_id = "unknown-to-coordinator"
    prepare = pb.PrepareRequest(tx_id=tx_id, account_id="alice", delta=-200, payload_hash="test")
    assert env.call(A, "Prepare", prepare).vote == pb.VOTE_YES
    env.stop(A)
    env.start(A)
    eventually(lambda: ("BLOCKED", "DECISION_UNKNOWN") in events(env, A, tx_id))
    assert_prepared(env, A, "alice", tx_id, 1000)


@pytest.mark.parametrize("committed", [True, False], ids=["commit", "abort"])
def test_T05_coordinator_preserves_durable_decision(cluster_env, committed):
    env = cluster_env
    if not committed:
        env.stop(B)
        env.start(B, failpoint="p_reject_prepare")
    point = "c_after_decision_before_send"
    env.stop(COORDINATOR)
    env.start(COORDINATOR, failpoint=point)
    rpc_error(lambda: submit(env, transfer("t05")), grpc.StatusCode.UNAVAILABLE)
    tx_id = env.expect_crash(COORDINATOR, point)
    before = events(env, COORDINATOR, tx_id)
    assert [event for event, _ in before] == [
        "PREPARING", "VOTE_YES", "VOTE_YES" if committed else "VOTE_NO",
        "DECIDED_COMMIT" if committed else "DECIDED_ABORT",
    ]
    assert_prepared(env, A, "alice", tx_id, 1000)
    if committed:
        assert_prepared(env, B, "bob", tx_id, 500)

    env.start(COORDINATOR)
    assert_completed(env, "t05", tx_id, committed=committed)
    after = events(env, COORDINATOR, tx_id)
    assert after[:len(before)] == before
    assert [event for event, _ in after[len(before):]] == ["ACK", "ACK", "DONE"]


def test_T06_resends_only_to_participant_missing_ack(cluster_env):
    env = cluster_env
    point = "p_after_commit_before_ack"
    env.stop(A)
    env.start(A, failpoint=point)
    result = submit(env, transfer("t06"))
    tx_id = env.expect_crash(A, point)
    assert result.tx_id == tx_id and result.decision == pb.DECISION_COMMIT and not result.completed
    assert list(result.acknowledgements) == [B]
    assert events(env, A, tx_id) == [("PREPARED", "alice"), ("COMMITTED", "")]
    env.stop(COORDINATOR)
    env.stop(B)
    before = len(events(env, COORDINATOR, tx_id))
    env.start(COORDINATOR)
    eventually(lambda: len(events(env, COORDINATOR, tx_id)) > before)
    assert query(env, "t06").acknowledgements == [B]
    env.start(A)
    eventually(lambda: query(env, "t06").completed)
    # Completion while B remains offline confirms that its durable ACK is reused.
    assert not any(event == "ACK_PENDING" and detail.startswith(B + ":")
                   for event, detail in events(env, COORDINATOR, tx_id))
    env.start(B)
    assert_completed(env, "t06", tx_id, committed=True)
    assert events(env, A, tx_id) == [("PREPARED", "alice"), ("COMMITTED", "")]


def test_T07_lost_response_replays_original_transaction(cluster_env):
    env = cluster_env
    point = "c_after_done_before_client_reply"
    env.stop(COORDINATOR)
    env.start(COORDINATOR, failpoint=point)
    request = transfer("t07")
    rpc_error(lambda: submit(env, request), grpc.StatusCode.UNAVAILABLE)
    tx_id = env.expect_crash(COORDINATOR, point)
    env.start(COORDINATOR)
    result = assert_completed(env, "t07", tx_id, committed=True)
    assert submit(env, request) == result
    rpc_error(lambda: submit(env, transfer("t07", amount=201)), grpc.StatusCode.ALREADY_EXISTS)
    assert_completed(env, "t07", tx_id, committed=True)


def test_T08_durable_terminal_states_reject_conflicting_messages(cluster_env):
    env = cluster_env
    committed = submit(env, transfer("t08"))
    aborted_id = pb.TxnId(tx_id="abort-before-prepare")
    assert env.call(A, "Abort", aborted_id).ack
    env.stop(A)
    env.start(A)

    request = pb.PrepareRequest(tx_id=aborted_id.tx_id, account_id="alice", delta=-200, payload_hash="test")
    assert env.call(A, "Prepare", request).vote == pb.VOTE_NO
    assert env.call(A, "Abort", aborted_id).ack
    assert not env.call(A, "Commit", aborted_id).ack
    local = env.call(A, "GetTxnState", aborted_id)
    assert local.state == pb.LOCAL_ABORTED and not local.applied
    committed_id = pb.TxnId(tx_id=committed.tx_id)
    assert env.call(A, "Commit", committed_id).ack
    assert not env.call(A, "Abort", committed_id).ack
    assert_completed(env, "t08", committed.tx_id, committed=True)


def test_T09_admission_during_scan_and_recovery(cluster_env, tmp_path):
    env = cluster_env
    source_point = "c_after_all_yes_before_decision"
    env.stop(COORDINATOR)
    env.start(COORDINATOR, failpoint=source_point)
    request = transfer("t09-original")
    rpc_error(lambda: submit(env, request), grpc.StatusCode.UNAVAILABLE)
    tx_id = env.expect_crash(COORDINATOR, source_point)
    env.stop(B)
    pause_point = "c_before_recovery_scan"
    resume = tmp_path / "resume-scan"
    health = env.start(COORDINATOR, pause=(pause_point, resume))
    assert not health.ready
    try:
        eventually(lambda: env.diagnostic(COORDINATOR, "TEST_PAUSE", pause_point))
        assert env.call(COORDINATOR, "GetDecision", pb.TxnId(tx_id=tx_id)).decision == pb.DECISION_PENDING
        existing = query(env, request.request_id)
        assert existing.tx_id == tx_id and submit(env, request) == existing
        rpc_error(lambda: submit(env, transfer("t09-original", amount=201)), grpc.StatusCode.ALREADY_EXISTS)
        rpc_error(lambda: submit(env, transfer("t09-new")), grpc.StatusCode.RESOURCE_EXHAUSTED, "BUSY")
        rpc_error(lambda: submit(env, transfer("t09-new", amount=0)), grpc.StatusCode.RESOURCE_EXHAUSTED, "BUSY")
    finally:
        resume.touch()
    eventually(lambda: env.call(COORDINATOR, "Health", pb.Empty()).ready)
    assert query(env, request.request_id).decision == pb.DECISION_ABORT
    assert submit(env, request).tx_id == tx_id
    rpc_error(lambda: submit(env, transfer("t09-new")), grpc.StatusCode.RESOURCE_EXHAUSTED, "BUSY")
    env.start(B)
    assert_completed(env, request.request_id, tx_id, committed=False)
    assert submit(env, transfer("t09-new")).decision == pb.DECISION_COMMIT


def test_T09_concurrent_new_requests_register_only_one_active(cluster_env, tmp_path):
    env = cluster_env
    point = "c_after_first_yes"
    resume = tmp_path / "resume-concurrent"
    env.stop(COORDINATOR)
    env.start(COORDINATOR, pause=(point, resume))
    barrier = Barrier(2)

    def submit_at_barrier(request_id):
        barrier.wait(timeout=3)
        return submit(env, transfer(request_id))

    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(submit_at_barrier, request_id) for request_id in ("t09-a", "t09-b")]
        try:
            gate = eventually(lambda: env.diagnostic(COORDINATOR, "TEST_PAUSE", point))
            done, pending = wait(futures, timeout=3, return_when=FIRST_COMPLETED)
            assert len(done) == len(pending) == 1
            rpc_error(next(iter(done)).result, grpc.StatusCode.RESOURCE_EXHAUSTED, "BUSY")
            with connection(env.data / "coordinator.db") as db:
                rows = list(db.execute("SELECT tx_id, completed FROM transactions"))
                assert [tuple(row) for row in rows] == [(gate["tx_id"], 0)]
        finally:
            resume.touch()
        result = next(iter(pending)).result(timeout=5)
    assert result.completed and result.tx_id == gate["tx_id"]
