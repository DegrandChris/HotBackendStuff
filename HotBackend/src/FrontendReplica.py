"""
Group A replica.

It runs normal HotStuff for the client request, forwards the committed
request to B, and then runs reduced HotStuff to certify B's answer.
"""

from common.Certificates import verify_qc, verify_result_qc
from common.QC import QC

from .GroupReplica import GroupReplica
from .Messages import (
    AnswerCommand,
    BackendReply,
    BackendRequest,
    FinalResultMessage,
    FinalResultRequest,
    NewViewMessage
)


class FrontendReplica(GroupReplica):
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
        view_timeout=20
    ):
        super().__init__(
            replica_id=replica_id,
            config=config,
            network=network,
            crypto=crypto,
            genesis=genesis,
            genesis_qc=genesis_qc,
            group="A",
            logging=logging,
            retry_interval=retry_interval,
            view_timeout=view_timeout
        )

        self.peer_config = peer_config
        self.mode = mode

        # Lifecycle stages: REQUEST, WAIT_BACKEND, ANSWER, WAIT_FINAL, IDLE.
        self.stage = "IDLE"
        self.current_request = None
        self.queued_commands = []

        # Request state indexed by (client_id, request_id).
        self.committed_requests = {}
        self.a1_commit_qcs = {}
        self.backend_requests = {}
        self.backend_replies = {}
        self.final_results = {}
        self.current_answer = None
        self.early_backend_replies = {}
        self.answer_view_started = False

        # A1 (request ordering) and A2 (answer certification) use
        # independent branches, QCs and locks.  This prevents a reduced
        # A2 consensus from changing the safety state of A1.
        self.request_prepareQC = genesis_qc
        self.answer_prepareQC = None
        self.request_lockedQC = genesis_qc
        self.answer_lockedQC = genesis_qc

        # Once a branch commits a request, this replica must not vote
        # for a second competing A1/A2 proposal for the same request.
        self.a1_committed_requests = set()
        self.answer_committed_requests = set()

    # ---------------------------------------------------------
    # Stage metadata
    # ---------------------------------------------------------

    def result_group(self):
        return "A"

    def result_stage(self):
        return "ANSWER"

    def is_reduced_stage(self):
        return self.mode.reduced_phases

    def _stage_locked_qc(self):
        if self.stage == "ANSWER":
            return self.answer_lockedQC
        return self.request_lockedQC

    @staticmethod
    def _usable_high_qc(qc):
        if qc is None:
            return None

        if qc.type not in ("PREPARE", "GENESIS"):
            return None

        return qc

    def select_high_qc(self):
        if self.stage == "ANSWER":
            answer_qcs = [
                getattr(message, "answer_qc", None)
                for message in self.newViewMessages.values()
            ]
            answer_qcs.append(self.answer_prepareQC)
            answer_qcs.append(self.answer_lockedQC)
            answer_qcs = [
                qc for qc in map(self._usable_high_qc, answer_qcs)
                if qc is not None
            ]

            if answer_qcs:
                return max(answer_qcs, key=lambda qc: qc.viewNumber)

        request_qcs = [
            getattr(message, "request_qc", None)
            for message in self.newViewMessages.values()
        ]
        request_qcs.append(self.request_prepareQC)
        request_qcs = [
            qc for qc in map(self._usable_high_qc, request_qcs)
            if qc is not None
        ]

        if request_qcs:
            return max(request_qcs, key=lambda qc: qc.viewNumber)

        return super().select_high_qc()

    def build_new_view_message(self, view_number):
        if self.stage == "ANSWER" and self.answer_prepareQC is not None:
            justify = self.answer_prepareQC
        else:
            justify = self.request_prepareQC

        return NewViewMessage(
            qc=justify,
            view_number=view_number,
            sender=self.id,
            watermark=self.watermark,
            request_qc=self.request_prepareQC,
            answer_qc=self.answer_prepareQC
        )

    def run_prepare_as_leader(self):
        # A1 proposals are only allowed while ordering a client request.
        # A2 proposals are only allowed while certifying B's answer.
        if self.stage not in ("REQUEST", "ANSWER"):
            return

        if len(self.newViewMessages) < self.config.quorum_size:
            return

        if self.stage == "ANSWER":
            self._ensure_answer_pending()
            self.pendingCommands = [
                command
                for command in self.pendingCommands
                if isinstance(command, AnswerCommand)
            ]
        else:
            self.pendingCommands = [
                command
                for command in self.pendingCommands
                if not isinstance(command, AnswerCommand)
            ]

        self.lockedQC = self._stage_locked_qc()

        return super().run_prepare_as_leader()

    def handle_prepare(self, message):
        self.lockedQC = self._stage_locked_qc()
        return super().handle_prepare(message)

    def finish_prepare_phase(self):
        super().finish_prepare_phase()

        if not self.preparePhaseFinished:
            return

        if self.stage == "ANSWER":
            self.answer_prepareQC = self.prepareQC
        else:
            self.request_prepareQC = self.prepareQC

    def handle_precommit(self, message):
        self.lockedQC = self._stage_locked_qc()
        super().handle_precommit(message)

        if self.viewNumber not in self.hasVotedPrecommit:
            return

        if self.stage == "ANSWER":
            self.answer_prepareQC = self.prepareQC
        else:
            self.request_prepareQC = self.prepareQC

    def handle_commit(self, message):
        self.lockedQC = self._stage_locked_qc()
        super().handle_commit(message)

        if self.viewNumber not in self.hasVotedCommit:
            return

        if self.stage == "ANSWER":
            self.answer_lockedQC = self.lockedQC
        else:
            self.request_lockedQC = self.lockedQC

    # ---------------------------------------------------------
    # Client requests
    # ---------------------------------------------------------

    def handle_client_message(self, command):
        request_key = command.get_request_key()

        if request_key in self.final_results:
            self._deliver_cached_result(request_key)
            return

        if (
            self.current_request is not None
            and self.current_request.get_request_key() == request_key
        ):
            self.log(f"Ignoring duplicate in-flight request {request_key}")
            return

        if self.current_request is not None:
            if request_key not in {
                queued.get_request_key() for queued in self.queued_commands
            }:
                self.queued_commands.append(command)

            # A lagging replica may be waiting for the previous final
            # certificate.  Ask the group for it so it can catch up.
            self._request_final_result(
                self.current_request.get_request_key()
            )
            return

        self.current_request = command
        self.stage = "REQUEST"
        self.reduced = False
        self.current_answer = None
        self.answer_view_started = False
        self.pendingCommands = []
        self.early_backend_replies.pop(request_key, None)
        self.view_deadline = self.now + self.view_timeout
        self.retry_deadline = self.now + self.retry_interval

        super().handle_client_message(command)

    def _request_final_result(self, request_key):
        if request_key in self.final_results:
            return

        request = FinalResultRequest(
            sender=self.id,
            client_id=request_key[0],
            request_id=request_key[1]
        )

        self.broadcast(request)

    def _deliver_cached_result(self, request_key):
        result_qc = self.final_results.get(request_key)

        if result_qc is None:
            return

        leader = self.get_leader()

        if leader == self.id or self.network.is_crashed(leader):
            self.network.send_to_client(
                self.id,
                result_qc.client_id,
                result_qc
            )
        else:
            self.send(
                leader,
                FinalResultMessage(self.id, result_qc)
            )

    # ---------------------------------------------------------
    # DECIDE hooks
    # ---------------------------------------------------------

    def on_decide(self, commit_qc):
        command = commit_qc.node.command

        if command is None:
            self.log("Decided node has no command")
            return

        operation = getattr(command, "operation", None)
        is_answer = (
            isinstance(command, AnswerCommand)
            or (
                isinstance(operation, (tuple, list))
                and len(operation) > 0
                and operation[0] == "BACKEND_ANSWER"
            )
        )

        if is_answer:
            self._handle_answer_decide(commit_qc, command)
        else:
            self._handle_request_decide(commit_qc, command)

    def _handle_request_decide(self, commit_qc, command):
        request_key = command.get_request_key()

        self.log(f"A1 committed request {request_key}")

        self.committed_requests[request_key] = {
            "command": command,
            "a1_commit_qc": commit_qc,
            "a_view": commit_qc.viewNumber,
            "seq": command.request_id,
            "prev_seq": self.watermark,
        }
        self.a1_commit_qcs[request_key] = commit_qc
        self.a1_committed_requests.add(request_key)

        self.current_request = command
        self.stage = "WAIT_BACKEND"
        self.retry_deadline = self.now + self.retry_interval
        self.view_deadline = self.now + self.view_timeout

        early_reply = self.early_backend_replies.pop(request_key, None)

        if early_reply is not None:
            self.backend_replies[request_key] = early_reply
            self._prepare_answer_stage()
            self._enter_answer_view()
            if self.get_leader() == self.id:
                self._try_start_answer()
            return

        if self.mode.cross_group_all_to_all:
            self._send_backend_request()
        elif self.get_leader(commit_qc.viewNumber) == self.id:
            self._send_backend_request()

    def _handle_answer_decide(self, commit_qc, command):
        request_key = command.get_request_key()

        self.log(f"A2 committed answer for {request_key}")

        self.answer_committed_requests.add(request_key)
        self.stage = "ANSWER"

        reply = self.backend_replies.get(request_key)
        result = getattr(command, "result", None)

        if result is None and reply is not None:
            result = reply.result

        if isinstance(command, AnswerCommand):
            nested_qc = command.b_result_qc
        elif reply is not None:
            nested_qc = reply.b_result_qc
        else:
            nested_qc = None

        if result is not None:
            self.send_result_vote(
                command,
                result,
                commit_qc,
                nested_qc=nested_qc
            )

        self.stage = "WAIT_FINAL"
        self.view_deadline = self.now + self.view_timeout
        self.retry_deadline = self.now + self.retry_interval

    def should_advance_after_decide(self, commit_qc):
        command = commit_qc.node.command
        operation = getattr(command, "operation", None)

        is_answer = (
            isinstance(command, AnswerCommand)
            or (
                isinstance(operation, (tuple, list))
                and len(operation) > 0
                and operation[0] == "BACKEND_ANSWER"
            )
        )

        # A1 deliberately stays in its commit view while waiting for B.
        # It advances only when B replies or a timeout starts a view change.
        return is_answer

    # ---------------------------------------------------------
    # Backend communication
    # ---------------------------------------------------------

    def _make_backend_request(self, request_key):
        request_info = self.committed_requests.get(request_key)

        if request_info is None:
            return None

        command = request_info["command"]

        request = BackendRequest(
            sender=self.id,
            a_view=self.viewNumber,
            seq=command.request_id,
            prev_seq=self.watermark,
            command=command,
            a_commit_qc=request_info["a1_commit_qc"]
        )

        request.sign(self.crypto)
        self.backend_requests[request_key] = request

        return request

    def _send_backend_request(self):
        if self.stage != "WAIT_BACKEND":
            return

        request_key = self.current_request.get_request_key()

        if request_key in self.backend_replies:
            return

        request = self._make_backend_request(request_key)

        if request is None:
            return

        if not self.mode.cross_group_all_to_all:
            if self.get_leader() != self.id:
                return

        self.log(f"Sending BACKEND_REQUEST for {request_key}")

        self.network.broadcast_group(
            self.peer_config,
            self.id,
            request
        )

        self.retry_deadline = self.now + self.retry_interval

    def handle_extra_message(self, message):
        if isinstance(message, BackendReply):
            self._handle_backend_reply(message)
            return

        if isinstance(message, FinalResultRequest):
            request_key = message.get_request_key()
            result_qc = self.final_results.get(request_key)

            if result_qc is not None:
                self.send(
                    message.sender,
                    FinalResultMessage(self.id, result_qc)
                )
            return

        if isinstance(message, FinalResultMessage):
            request_key = message.result_qc.get_request_key()
            self.final_results[request_key] = message.result_qc

            if (
                self.current_request is not None
                and self.current_request.get_request_key() == request_key
            ):
                self.stage = "IDLE"
                self.current_request = None
                self.current_answer = None
                self.pendingCommands = []
                self.reduced = False
                self.retry_deadline = None
                self.view_deadline = None

            if self.get_leader() == self.id:
                self._deliver_cached_result(request_key)

            if self.stage == "IDLE" and self.queued_commands:
                next_command = self.queued_commands.pop(0)
                self.handle_client_message(next_command)

            return

        super().handle_extra_message(message)

    def _handle_backend_reply(self, reply):
        if self.current_request is None:
            self.log("Ignoring BACKEND_REPLY without an active request")
            return

        request_key = self.current_request.get_request_key()

        if (
            reply.client_id,
            reply.request_id
        ) != request_key:
            self.log("Ignoring BACKEND_REPLY for another request")
            return

        if reply.seq <= self.watermark:
            self.log("Ignoring stale BACKEND_REPLY")
            return

        if not self._verify_backend_reply(reply):
            self.log("Rejected invalid BACKEND_REPLY")
            return

        if self.stage == "REQUEST":
            # B may answer before this replica processed A1's DECIDE.
            self.early_backend_replies[request_key] = reply
            return

        self.backend_replies[request_key] = reply

        if self.stage == "WAIT_BACKEND":
            self._prepare_answer_stage()
            self._enter_answer_view()

            if self.get_leader() == self.id:
                self._try_start_answer()

    def _verify_backend_reply(self, reply):
        if not self.peer_config.is_member(reply.sender):
            return False

        if not self.crypto.verify_partial(
            reply.sender,
            reply.get_tuple_string(),
            reply.partial_sig
        ):
            return False

        b_result_qc = reply.b_result_qc

        if not verify_result_qc(
            self.crypto,
            b_result_qc,
            self.peer_config.quorum_size,
            self.peer_config.replica_ids,
            group="B",
            stage="EXECUTE"
        ):
            return False

        if (
            b_result_qc.client_id,
            b_result_qc.request_id
        ) != (reply.client_id, reply.request_id):
            return False

        if b_result_qc.result != reply.result:
            return False

        if not verify_qc(
            self.crypto,
            reply.b_commit_qc,
            self.peer_config.quorum_size,
            self.peer_config.replica_ids,
            expected_type="COMMIT"
        ):
            return False

        if b_result_qc.commit_qc is None:
            return False

        if (
            b_result_qc.commit_qc.get_tuple_string()
            != reply.b_commit_qc.get_tuple_string()
        ):
            return False

        a1_qc = b_result_qc.nested_qc

        if not isinstance(a1_qc, QC):
            return False

        if not verify_qc(
            self.crypto,
            a1_qc,
            self.config.quorum_size,
            self.config.replica_ids,
            expected_type="COMMIT"
        ):
            return False

        expected_a1 = self.a1_commit_qcs.get(
            (reply.client_id, reply.request_id)
        )

        if expected_a1 is None:
            return False

        # The same request node can be certified in a later view.  What
        # matters is that B committed the same ordered node, not that the
        # signatures or view number are byte-for-byte identical.
        if a1_qc.node.id != expected_a1.node.id:
            return False

        if (
            a1_qc.node.command is None
            or a1_qc.node.command.get_request_key()
            != (reply.client_id, reply.request_id)
        ):
            return False

        return True

    def _prepare_answer_stage(self):
        if self.stage != "WAIT_BACKEND":
            return False

        if self.current_request is None:
            return False

        request_key = self.current_request.get_request_key()
        reply = self.backend_replies.get(request_key)

        if reply is None:
            return False

        request_info = self.committed_requests.get(request_key)

        if request_info is None:
            return False

        answer = AnswerCommand(
            client_id=reply.client_id,
            request_id=reply.request_id,
            result=reply.result,
            b_result_qc=reply.b_result_qc,
            a_commit_qc=request_info["a1_commit_qc"]
        )

        self.stage = "ANSWER"
        self.reduced = self.is_reduced_stage()
        self.current_answer = answer
        self.pendingCommands = [answer]

        self.log(f"Entering A2 for {request_key}")

        return True

    def _enter_answer_view(self):
        if self.answer_view_started:
            return

        self.answer_view_started = True

        if self.current_request is None:
            return

        request_key = self.current_request.get_request_key()
        request_info = self.committed_requests.get(request_key)

        if request_info is None:
            return

        # If A already moved to a later view because of a timeout, stay in
        # that view.  Otherwise enter a fresh view for the answer stage.
        if self.viewNumber == request_info["a_view"]:
            self.start_new_view()

    def _try_start_answer(self):
        if self.stage == "WAIT_BACKEND":
            self._prepare_answer_stage()

        if self.stage != "ANSWER":
            return

        if self.get_leader() != self.id:
            return

        if len(self.newViewMessages) < self.config.quorum_size:
            return

        self._ensure_answer_pending()
        self.run_prepare_as_leader()

    # ---------------------------------------------------------
    # A2 proposal hooks
    # ---------------------------------------------------------

    def decorate_prepare_message(self, message):
        if self.stage == "ANSWER" and self.current_answer is not None:
            reply = self.backend_replies.get(
                self.current_answer.get_request_key()
            )
            if reply is not None:
                message.backend_reply = reply

        return message

    def validate_prepare_payload(self, message):
        operation = getattr(message.node.command, "operation", None)

        is_answer = (
            isinstance(message.node.command, AnswerCommand)
            or (
                isinstance(operation, (tuple, list))
                and len(operation) > 0
                and operation[0] == "BACKEND_ANSWER"
            )
        )

        if not is_answer:
            if self.stage != "REQUEST":
                return False

            request_key = message.node.command.get_request_key()

            if request_key in self.a1_committed_requests:
                return False

            if (
                self.current_request is None
                or self.current_request.get_request_key() != request_key
            ):
                return False

            return True

        answer = message.node.command

        if not isinstance(answer, AnswerCommand):
            return False

        request_key = answer.get_request_key()

        if request_key in self.answer_committed_requests:
            return False

        if (
            self.current_request is None
            or self.current_request.get_request_key() != request_key
        ):
            return False

        b_result_qc = answer.b_result_qc

        if not verify_result_qc(
            self.crypto,
            b_result_qc,
            self.peer_config.quorum_size,
            self.peer_config.replica_ids,
            group="B",
            stage="EXECUTE"
        ):
            return False

        if (
            b_result_qc.client_id,
            b_result_qc.request_id
        ) != request_key:
            return False

        if b_result_qc.result != answer.result:
            return False

        if b_result_qc.commit_qc is None:
            return False

        if not verify_qc(
            self.crypto,
            b_result_qc.commit_qc,
            self.peer_config.quorum_size,
            self.peer_config.replica_ids,
            expected_type="COMMIT"
        ):
            return False

        a1_qc = b_result_qc.nested_qc

        if not isinstance(a1_qc, QC):
            return False

        if not verify_qc(
            self.crypto,
            a1_qc,
            self.config.quorum_size,
            self.config.replica_ids,
            expected_type="COMMIT"
        ):
            return False

        expected_a1 = self.a1_commit_qcs.get(request_key)

        if expected_a1 is None:
            return False

        if a1_qc.node.id != expected_a1.node.id:
            return False

        expected_operation = (
            "BACKEND_ANSWER",
            answer.result,
            b_result_qc.commit_qc.node.id,
            a1_qc.node.id
        )

        if tuple(answer.operation) != expected_operation:
            return False

        if self.stage == "WAIT_BACKEND":
            if not self._prepare_answer_stage():
                # The A2 proposal is self-contained, so a replica that
                # missed B's broadcast can still join the answer stage.
                self.stage = "ANSWER"
                self.reduced = self.is_reduced_stage()
                self.current_answer = answer
                self.pendingCommands = [answer]
                self.answer_view_started = True

        if self.stage != "ANSWER":
            return False

        # Adopt the leader's certificate for this answer.  A replica may
        # have received a different valid B result certificate earlier.
        self.current_answer = answer

        reply = getattr(message, "backend_reply", None)
        if reply is not None:
            self.backend_replies[request_key] = reply

        return True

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
        if isinstance(command, AnswerCommand):
            nested_qc = command.b_result_qc

        return super().send_result_vote(
            command,
            result,
            commit_qc,
            nested_qc=nested_qc
        )

    def validate_result_vote(self, vote):
        if vote.nested_qc is None:
            return False

        b_result_qc = vote.nested_qc

        if not verify_result_qc(
            self.crypto,
            b_result_qc,
            self.peer_config.quorum_size,
            self.peer_config.replica_ids,
            group="B",
            stage="EXECUTE"
        ):
            return False

        if (
            b_result_qc.client_id,
            b_result_qc.request_id
        ) != (vote.client_id, vote.request_id):
            return False

        if b_result_qc.result != vote.result:
            return False

        if b_result_qc.commit_qc is None:
            return False

        if not verify_qc(
            self.crypto,
            b_result_qc.commit_qc,
            self.peer_config.quorum_size,
            self.peer_config.replica_ids,
            expected_type="COMMIT"
        ):
            return False

        a1_qc = b_result_qc.nested_qc

        if not isinstance(a1_qc, QC):
            return False

        if not verify_qc(
            self.crypto,
            a1_qc,
            self.config.quorum_size,
            self.config.replica_ids,
            expected_type="COMMIT"
        ):
            return False

        expected_a1 = self.a1_commit_qcs.get(
            (vote.client_id, vote.request_id)
        )

        if expected_a1 is None:
            return False

        if a1_qc.node.id != expected_a1.node.id:
            return False

        if (
            a1_qc.node.command is None
            or a1_qc.node.command.get_request_key()
            != (vote.client_id, vote.request_id)
        ):
            return False

        return True

    def on_result_certified(self, request_key, result_qc):
        self.final_results[request_key] = result_qc

        self.watermark = max(self.watermark, result_qc.request_id)

        self.log(f"Final result certified for {request_key}")

        self.stage = "IDLE"
        self.current_request = None
        self.current_answer = None
        self.pendingCommands = []
        self.reduced = False
        self.retry_deadline = None
        self.view_deadline = None

        if self.get_leader() == self.id:
            self.network.send_to_client(
                self.id,
                result_qc.client_id,
                result_qc
            )

        self.broadcast(FinalResultMessage(self.id, result_qc))

        if self.queued_commands:
            next_command = self.queued_commands.pop(0)
            self.handle_client_message(next_command)

    # ---------------------------------------------------------
    # NEW_VIEW hook
    # ---------------------------------------------------------

    def on_new_view_quorum(self):
        if self.stage == "WAIT_BACKEND":
            if self.current_request is None:
                return

            request_key = self.current_request.get_request_key()

            if request_key in self.backend_replies:
                self._try_start_answer()
            elif self.get_leader() == self.id:
                self._send_backend_request()

        elif self.stage == "ANSWER":
            if self.get_leader() == self.id:
                self._ensure_answer_pending()
                self.run_prepare_as_leader()

        elif self.stage == "WAIT_FINAL":
            if self.current_request is None:
                return

            if self.get_leader() == self.id:
                self.request_result_votes(
                    self.current_request.request_id,
                    self.result_stage()
                )
            else:
                self._request_final_result(
                    self.current_request.get_request_key()
                )

        elif self.stage == "REQUEST":
            if (
                self.get_leader() == self.id
                and self.current_request is not None
            ):
                request_key = self.current_request.get_request_key()

                if request_key not in self.a1_commit_qcs:
                    pending_keys = {
                        command.get_request_key()
                        for command in self.pendingCommands
                    }

                    if request_key not in pending_keys:
                        self.pendingCommands.append(
                            self.current_request
                        )

                    self.run_prepare_as_leader()

    def _ensure_answer_pending(self):
        if self.current_answer is None:
            return

        request_key = self.current_answer.get_request_key()

        if request_key in self.executedRequests:
            return

        if self.current_answer not in self.pendingCommands:
            self.pendingCommands.append(self.current_answer)

    # ---------------------------------------------------------
    # Timers
    # ---------------------------------------------------------

    def on_tick(self, now):
        self.now = now

        if self.stage == "WAIT_BACKEND":
            if (
                self.get_leader() == self.id
                and self.retry_deadline is not None
                and now >= self.retry_deadline
            ):
                self._send_backend_request()

            if (
                self.view_deadline is not None
                and now >= self.view_deadline
            ):
                self.log("A is waiting too long for B; changing view")
                self.view_deadline = now + self.view_timeout
                self.retry_deadline = now + self.retry_interval
                self.start_new_view()

        elif self.stage == "ANSWER":
            if self.get_leader() == self.id:
                self._ensure_answer_pending()
                self.run_prepare_as_leader()

            if (
                self.view_deadline is not None
                and now >= self.view_deadline
            ):
                self.view_deadline = now + self.view_timeout
                self.start_new_view()

        elif self.stage == "WAIT_FINAL":
            if self.current_request is None:
                return

            if (
                self.retry_deadline is not None
                and now >= self.retry_deadline
            ):
                if self.get_leader() == self.id:
                    self.request_result_votes(
                        self.current_request.request_id,
                        self.result_stage()
                    )
                else:
                    self._request_final_result(
                        self.current_request.get_request_key()
                    )

                self.retry_deadline = now + self.retry_interval

            if (
                self.view_deadline is not None
                and now >= self.view_deadline
            ):
                self.view_deadline = now + self.view_timeout
                self.retry_deadline = now + self.retry_interval
                self.start_new_view()

        elif self.stage == "REQUEST":
            if (
                self.current_request is not None
                and self.view_deadline is not None
                and now >= self.view_deadline
            ):
                self.view_deadline = now + self.view_timeout
                self.start_new_view()

    # ---------------------------------------------------------
    # Client result verification helper
    # ---------------------------------------------------------

    def cached_final_result(self, request_key):
        return self.final_results.get(request_key)
