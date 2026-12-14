"""
Sequential client for the two-group protocol.

The client sends one request at a time, retries the same request ID on
timeout, and verifies the nested A/B result certificates.
"""

from collections import deque

from common.Certificates import verify_qc, verify_result_qc
from common.Command import Command
from common.QC import QC


class Client:
    def __init__(
        self,
        client_id,
        crypto,
        network,
        config_a,
        config_b,
        operations=None,
        retry_interval=15,
        logging=False
    ):
        self.id = client_id
        self.crypto = crypto
        self.network = network
        self.config_a = config_a
        self.config_b = config_b

        self.operations = deque(operations or [])
        self.retry_interval = retry_interval
        self.logging = logging

        self.next_request_id = 1
        self.pending_command = None
        self.pending_deadline = None

        self.results = {}
        self.received_order = []
        self.rejected = []

        self.now = 0

    # ---------------------------------------------------------
    # Logging
    # ---------------------------------------------------------

    def log(self, message):
        if self.logging:
            print(f"[Client {self.id}] {message}")

    # ---------------------------------------------------------
    # Sending requests
    # ---------------------------------------------------------

    def enqueue(self, operation):
        self.operations.append(operation)

    def start(self):
        if self.pending_command is None:
            self._send_next_request()

    def _send_next_request(self):
        if self.pending_command is not None:
            return

        if not self.operations:
            return

        operation = self.operations.popleft()

        command = Command(
            client_id=self.id,
            request_id=self.next_request_id,
            operation=operation
        )
        self.next_request_id += 1

        self.pending_command = command
        self.pending_deadline = self.now + self.retry_interval

        self.log(f"Sending request {command.request_id}: {operation}")

        self.network.send_client_request_to_all(
            command,
            self.config_a
        )

    def on_tick(self, now):
        self.now = now

        if (
            self.pending_command is not None
            and self.pending_deadline is not None
            and now >= self.pending_deadline
        ):
            self.log(
                f"Retrying request {self.pending_command.request_id}"
            )
            self.network.send_client_request_to_all(
                self.pending_command,
                self.config_a
            )
            self.pending_deadline = now + self.retry_interval

    # ---------------------------------------------------------
    # Receiving results
    # ---------------------------------------------------------

    def receive_result(self, result_qc):
        if result_qc.client_id != self.id:
            return

        request_id = result_qc.request_id

        if request_id in self.results:
            return

        if (
            self.pending_command is not None
            and self.pending_command.request_id != request_id
        ):
            return

        if not self.verify_result(result_qc):
            self.rejected.append(result_qc)
            self.log(
                f"Rejected invalid result for request {request_id}"
            )
            return

        self.results[request_id] = result_qc.result
        self.received_order.append(request_id)

        self.log(
            f"Received result for request {request_id}: "
            f"{result_qc.result!r}"
        )

        if (
            self.pending_command is not None
            and self.pending_command.request_id == request_id
        ):
            self.pending_command = None
            self.pending_deadline = None
            self._send_next_request()

    # ---------------------------------------------------------
    # Verification
    # ---------------------------------------------------------

    def verify_result(self, result_qc):
        # Final A certificate.
        if not verify_result_qc(
            self.crypto,
            result_qc,
            self.config_a.quorum_size,
            self.config_a.replica_ids,
            group="A",
            stage="ANSWER"
        ):
            return False

        if result_qc.commit_qc is None:
            return False

        if not verify_qc(
            self.crypto,
            result_qc.commit_qc,
            self.config_a.quorum_size,
            self.config_a.replica_ids,
            expected_type="COMMIT"
        ):
            return False

        b_result_qc = result_qc.nested_qc

        if b_result_qc is None:
            return False

        if not verify_result_qc(
            self.crypto,
            b_result_qc,
            self.config_b.quorum_size,
            self.config_b.replica_ids,
            group="B",
            stage="EXECUTE"
        ):
            return False

        if b_result_qc.result != result_qc.result:
            return False

        if (
            b_result_qc.client_id,
            b_result_qc.request_id
        ) != (
            result_qc.client_id,
            result_qc.request_id
        ):
            return False

        if b_result_qc.commit_qc is None:
            return False

        if not verify_qc(
            self.crypto,
            b_result_qc.commit_qc,
            self.config_b.quorum_size,
            self.config_b.replica_ids,
            expected_type="COMMIT"
        ):
            return False

        a1_qc = b_result_qc.nested_qc

        if not isinstance(a1_qc, QC):
            return False

        if not verify_qc(
            self.crypto,
            a1_qc,
            self.config_a.quorum_size,
            self.config_a.replica_ids,
            expected_type="COMMIT"
        ):
            return False

        return True

    # ---------------------------------------------------------
    # State
    # ---------------------------------------------------------

    def is_done(self):
        return (
            self.pending_command is None
            and not self.operations
            and len(self.results) == self.next_request_id - 1
        )

    def has_pending_request(self):
        return self.pending_command is not None

    def __repr__(self):
        return (
            f"Client(id={self.id}, next={self.next_request_id}, "
            f"results={len(self.results)})"
        )
