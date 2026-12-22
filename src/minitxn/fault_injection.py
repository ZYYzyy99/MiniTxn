"""Explicit test-only process crashes and synchronization gates."""
import json
import os

CRASH_EXIT_CODE = 86
CRASH_POINTS = {
    "coordinator": (
        "c_after_all_yes_before_decision",
        "c_after_decision_before_send",
        "c_after_first_commit_ack",
        "c_after_first_abort_ack",
        "c_after_done_before_client_reply",
    ),
    "participant": ("p_after_prepared_before_vote", "p_after_commit_before_ack"),
}
PAUSE_POINTS = ("c_before_recovery_scan", "c_after_first_yes")


class FaultInjection:
    def __init__(self, node_id, shutdown, *, crash_point=None, pause_point=None, resume_file=None):
        self.node_id = node_id
        self.crash_point = crash_point
        self.resume_file = resume_file
        self.pause_point = pause_point
        self.shutdown = shutdown

    def crash(self, point, tx_id):
        if point == self.crash_point:
            try:
                self._diagnostic("TEST_CRASH", point, tx_id)
            finally:
                os._exit(CRASH_EXIT_CODE)

    def pause(self, point, tx_id=None):
        if point == self.pause_point:
            self._diagnostic("TEST_PAUSE", point, tx_id)
            while not self.resume_file.exists() and not self.shutdown.wait(0.02):
                pass

    def _diagnostic(self, event, point, tx_id):
        print(json.dumps({"event": event, "node_id": self.node_id, "point": point, "tx_id": tx_id}),
              flush=True)
