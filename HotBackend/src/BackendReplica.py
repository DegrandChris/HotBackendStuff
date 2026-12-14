"""
Group B replica.

B executes requests committed by A.  Its consensus is the reduced
PREPARE -> COMMIT -> DECIDE variant, and it uses sequence watermarks to
reject replays and to let replicas that missed a request catch up during
view changes.
"""

from common.Certificates import verify_qc, verify_result_qc
from common.QC import QC

from .GroupReplica import GroupReplica
from .Messages import BackendReply, BackendRequest


class BackendReplica(GroupReplica):
    def __init__(
        self,
        replica_id,
        config,
        peer_config,
        network,
        crypto,
        genesis,
        genesis_qc,
        mode,
        logging=False,
        retry_interval=5,
        view_timeout=20,
        reply_retry_interval=10
    ):
        super().__init__(
            replica_id=replica_id,
            config=config,
            network=network,
            crypto=crypto,
            genesis=genesis,
            genesis_qc=genesis_qc,
            group="B",
            logging=logging,
            retry_interval=retry_interval,
            view_timeout=view_timeout
        )

        self.peer_config = peer_config
        self.mode = mode
        self.reply_retry_interval = reply_retry_interval

        # The reduced protocol is the optimized mode.
        self.reduced = mode.reduced_phases

        self.stage = "IDLE"
        self.pending_request = None
        self.current_seq = None
        self.last_committed_seq = 0

        self.committed_requests = {}
        self.executed_results = {}
        self.replies = {}
        self.reply_deadline = None

    # ---------------------------------------------------------
    # Stage metadata
    # ---------------------------------------------------------

    def result_group(self):
        return "B"

    def result_stage(self):
        return "EXECUTE"

    # ---------------------------------------------------------
    # Incoming messages
    # ---------------------------------------------------------

    def handle_extra_message(self, message):
        if isinstance(message, BackendRequest):
            self.handle_backend_request(message)
            return

        if isinstance(message, BackendReply):
            self.handle_backend_reply_share(message)
            return

        super().handle_extra_message(message)

    # ---------------------------------------------------------
    # Request validation
    # ---------------------------------------------------------

    def _validate_backend_request(self, request):
        if not self.peer_config.is_member(request.sender):
            return False

        if not self.crypto.verify_partial(
            request.sender,
            request.get_tuple_string(),
            request.partial_sig
        ):
            return False

        if not self.mode.cross_group_all_to_all:
            expected_leader = self.peer_config.get_leader(request.a_view)

            if request.sender != expected_leader:
                return False

        if not verify_qc(
            self.crypto,
            request.a_commit_qc,
            self.peer_config.quorum_size,
            self.peer_config.replica_ids,
            expected_type="COMMIT"
        ):
            return False

        certified_command = request.a_commit_qc.node.command

        if certified_command is None:
            return False

        if (
            certified_command.get_request_key()
            != request.command.get_request_key()
        ):
            return False

        if certified_command.operation != request.command.operation:
            return False

        if request.seq != request.command.request_id:
            return False

        if request.prev_seq > request.seq:
            return False

        return True

    def handle_backend_request(self, request):
        if not self._validate_backend_request(request):
            self.log(
                f"Rejected BACKEND_REQUEST from {request.sender}"
            )
            return

        seq = request.seq

        if seq <= self.watermark:
            self.log(f"Ignoring stale request seq {seq}")
            self._resend_cached_reply(seq)
            return

        if (
            self.pending_request is not None
            and seq == self.pending_request.seq
        ):
            self.log(f"Ignoring duplicate request seq {seq}")
            return

        if (
            self.pending_request is not None
            and seq < self.pending_request.seq
        ):
            self.log(f"Ignoring old request seq {seq}")
            return

        # A fresh request implicitly acknowledges the previous answer.
        if (
            self.pending_request is not None
            and seq > self.pending_request.seq
        ):
            self.log(
                f"Fresh request {seq} acknowledges "
                f"request {self.pending_request.seq}"
            )

        self.watermark = max(self.watermark, request.prev_seq)

        self.pending_request = request
        self.current_seq = seq
        self.stage = "CONSENSUS"

        self.committed_requests[
            (request.command.client_id, request.command.request_id)
        ] = {
            "request": request,
            "seq": seq,
            "result": None,
            "reply": None,
        }

        self.pendingCommands = [request.command]
        self.reply_deadline = None
        self.retry_deadline = self.now + self.retry_interval
        self.view_deadline = self.now + self.view_timeout

        self.log(f"Accepted BACKEND_REQUEST seq {seq}")

        if (
            self.get_leader() == self.id
            and len(self.newViewMessages) >= self.config.quorum_size
        ):
            self.run_prepare_as_leader()

    # ---------------------------------------------------------
    # Prepare payload hooks
    # ---------------------------------------------------------

    def decorate_prepare_message(self, message):
        message.backend_request = self.pending_request
        return message

    def validate_prepare_payload(self, message):
        request = getattr(message, "backend_request", None)

        if request is None:
            return False

        if not self._validate_backend_request(request):
            return False

        if (
            message.node is None
            or message.node.command is None
            or message.node.command.get_request_key()
            != request.command.get_request_key()
        ):
            return False

        if request.seq <= self.watermark:
            return False

        if self.pending_request is None:
            self.pending_request = request
            self.current_seq = request.seq
            self.committed_requests[
                (request.command.client_id, request.command.request_id)
            ] = {
                "request": request,
                "seq": request.seq,
                "result": None,
                "reply": None,
            }

        if request.seq != self.pending_request.seq:
            return False

        self.watermark = max(self.watermark, request.prev_seq)

        return True

    # ---------------------------------------------------------
    # DECIDE hook
    # ---------------------------------------------------------

    def on_decide(self, commit_qc):
        command = commit_qc.node.command

        if command is None:
            return

        request_key = command.get_request_key()
        request_info = self.committed_requests.get(request_key)

        if request_info is None and self.pending_request is not None:
            request_info = self.committed_requests.get(
                self.pending_request.command.get_request_key()
            )

        self.execute_through(commit_qc.node, commit_qc)

        result = self.requestResults.get(request_key)

        if result is None:
            self.log(f"No execution result for {request_key}")
            return

        seq = command.request_id

        self.executed_results[seq] = result
        self.last_committed_seq = max(self.last_committed_seq, seq)
        self.watermark = max(self.watermark, seq)

        if request_info is not None:
            request_info["result"] = result

        self.stage = "WAIT_NEXT"
        self.view_deadline = self.now + self.view_timeout
        self.retry_deadline = self.now + self.retry_interval
        self.reply_deadline = self.now + self.reply_retry_interval

        self.log(f"Executed request seq {seq}: {result}")

    # ---------------------------------------------------------
    # Result certification
    # ---------------------------------------------------------

    def send_result_vote(
        self,
        command,
        result,
        commit_qc,
        nested_qc=None
    ):
        request_info = self.committed_requests.get(
            command.get_request_key()
        )

        if request_info is not None:
            nested_qc = request_info["request"].a_commit_qc

        return super().send_result_vote(
            command,
            result,
            commit_qc,
            nested_qc=nested_qc
        )

    def validate_result_vote(self, vote):
        if vote.nested_qc is None:
            return False

        a_commit_qc = vote.nested_qc

        if not isinstance(a_commit_qc, QC):
            return False

        if not verify_qc(
            self.crypto,
            a_commit_qc,
            self.peer_config.quorum_size,
            self.peer_config.replica_ids,
            expected_type="COMMIT"
        ):
            return False

        request_info = self.committed_requests.get(
            (vote.client_id, vote.request_id)
        )

        if request_info is None:
            return False

        expected = request_info["request"].a_commit_qc

        if a_commit_qc.node.id != expected.node.id:
            return False

        if (
            a_commit_qc.node.command is None
            or a_commit_qc.node.command.get_request_key()
            != (vote.client_id, vote.request_id)
        ):
            return False

        return True

    def on_result_certified(self, request_key, result_qc):
        seq = result_qc.request_id

        reply = BackendReply(
            sender=self.id,
            b_view=result_qc.commit_qc.viewNumber,
            seq=seq,
            client_id=result_qc.client_id,
            request_id=result_qc.request_id,
            result=result_qc.result,
            b_commit_qc=result_qc.commit_qc,
            b_result_qc=result_qc
        )

        reply.sign(self.crypto)

        self.replies[seq] = reply
        self.reply_deadline = self.now + self.reply_retry_interval
        self.stage = "WAIT_NEXT"

        self.log(f"Created BACKEND_REPLY for seq {seq}")

        self._publish_reply(reply)

    # ---------------------------------------------------------
    # Reply publication
    # ---------------------------------------------------------

    def _publish_reply(self, reply):
        # Share the certificate with B so a future leader can resend it.
        self.network.broadcast_group(
            self.config,
            self.id,
            reply,
            preserve_sender=True
        )

        if not self.mode.cross_group_all_to_all:
            if self.id == reply.sender or self.get_leader() == self.id:
                self._send_reply_to_a(reply)

    def handle_backend_reply_share(self, reply):
        seq = reply.seq

        if seq in self.replies:
            if self.mode.cross_group_all_to_all:
                self._send_reply_to_a(reply)
            return

        self.replies[seq] = reply

        if self.mode.cross_group_all_to_all:
            self._send_reply_to_a(reply)

    def _send_reply_to_a(self, reply):
        self.network.broadcast_group(
            self.peer_config,
            self.id,
            reply,
            preserve_sender=True
        )

    def _resend_cached_reply(self, seq):
        reply = self.replies.get(seq)

        if reply is None:
            if seq in self.executed_results:
                if self.get_leader() == self.id:
                    self.request_result_votes(seq, self.result_stage())
            return

        if self.mode.cross_group_all_to_all:
            self._send_reply_to_a(reply)
        elif self.get_leader() == self.id:
            self._send_reply_to_a(reply)

    # ---------------------------------------------------------
    # NEW_VIEW hook
    # ---------------------------------------------------------

    def on_new_view_quorum(self):
        if self.get_leader() != self.id:
            return

        if self.pending_request is None:
            return

        seq = self.pending_request.seq

        if seq in self.replies:
            # The reply is already certified.  Do not resend it merely
            # because the view changed; wait for A's retry or timeout.
            return

        if seq in self.executed_results:
            # The old leader may still be collecting result votes.
            # Wait for a timeout before starting recovery.
            return

        self.pendingCommands = [self.pending_request.command]
        self.run_prepare_as_leader()

    # ---------------------------------------------------------
    # Timers
    # ---------------------------------------------------------

    def on_tick(self, now):
        self.now = now

        if self.pending_request is None:
            return

        seq = self.pending_request.seq

        if seq in self.replies:
            if (
                self.get_leader() == self.id
                and self.reply_deadline is not None
                and now >= self.reply_deadline
            ):
                self._publish_reply(self.replies[seq])
                self.reply_deadline = now + self.reply_retry_interval

            if (
                self.view_deadline is not None
                and now >= self.view_deadline
            ):
                self.view_deadline = now + self.view_timeout
                self.reply_deadline = now + self.reply_retry_interval
                self.log("B reply unacknowledged; changing view")
                self.start_new_view()

            return

        if seq in self.executed_results:
            if (
                self.get_leader() == self.id
                and self.retry_deadline is not None
                and now >= self.retry_deadline
            ):
                self.request_result_votes(seq, self.result_stage())
                self.retry_deadline = now + self.retry_interval

            if (
                self.view_deadline is not None
                and now >= self.view_deadline
            ):
                self.view_deadline = now + self.view_timeout
                self.retry_deadline = now + self.retry_interval
                self.log("B result certificate missing; changing view")
                self.start_new_view()

            return

        if (
            self.view_deadline is not None
            and now >= self.view_deadline
        ):
            self.view_deadline = now + self.view_timeout
            self.retry_deadline = now + self.retry_interval
            self.log("B consensus timed out; changing view")
            self.start_new_view()
