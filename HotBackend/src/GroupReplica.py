"""
Group-aware HotStuff replica.

This is the shared consensus engine for group A and group B.  It supports:

  * normal HotStuff: PREPARE -> PRECOMMIT -> COMMIT -> DECIDE
  * reduced HotStuff: PREPARE -> COMMIT -> DECIDE

The reduced mode skips the PRECOMMIT phase and locks on the PREPARE QC.
"""

from common.BlockTree import BlockTree
from common.Certificates import verify_qc, verify_result_qc
from common.HotStuffUtils import HotStuffUtils
from common.ResultQC import ResultQC
from common.ResultVote import ResultVote, result_statement

from .Messages import NewViewMessage, ResultRequest


class GroupReplica:
    def __init__(
        self,
        replica_id,
        config,
        network,
        crypto,
        genesis,
        genesis_qc,
        group,
        logging=False,
        retry_interval=5,
        view_timeout=20
    ):
        self.id = replica_id
        self.group = group
        self.config = config
        self.network = network
        self.crypto = crypto

        self.tree = BlockTree(genesis)
        self.genesis = genesis
        self.genesis_qc = genesis_qc

        self.viewNumber = 1
        self.prepareQC = genesis_qc
        self.lockedQC = genesis_qc

        self.lastExecuted = genesis
        self.executedCommands = []
        self.executedRequests = set()

        self.utils = HotStuffUtils(self)

        self.logging = logging
        self.message_queue = []

        self.pendingCommands = []
        self.currentProposal = None
        self.currentHighQC = None
        self.balance = 0

        self.newViewMessages = {}

        self.prepareVotes = {}
        self.hasVotedPrepare = set()
        self.preparePhaseFinished = False

        self.precommitVotes = {}
        self.precommitQC = None
        self.hasVotedPrecommit = set()
        self.precommitPhaseFinished = False

        self.commitVotes = {}
        self.commitQC = None
        self.hasVotedCommit = set()
        self.commitPhaseFinished = False

        self.resultVotes = {}
        self.resultQCs = {}
        self.requestResults = {}
        self.localResultVotes = {}

        self.completedViews = set()

        # The reduced flag is switched when A enters its answer stage.
        self.reduced = False

        # Sequence watermark.  It is published in NEW_VIEW messages so a
        # replica that missed a request can safely skip it.
        self.watermark = 0

        # Timer configuration.
        self.retry_interval = retry_interval
        self.view_timeout = view_timeout
        self.now = 0
        self.retry_deadline = None
        self.view_deadline = None

    # ---------------------------------------------------------
    # Logging
    # ---------------------------------------------------------

    def log(self, message):
        if self.logging:
            print(
                f"[{self.group} {self.id} | View {self.viewNumber}] "
                f"{message}"
            )

    # ---------------------------------------------------------
    # Communication
    # ---------------------------------------------------------

    def send(self, receiver, message):
        self.network.send(self.id, receiver, message)

    def broadcast(self, message):
        self.network.broadcast_group(
            self.config,
            self.id,
            message
        )

    def receive_message(self, message):
        self.message_queue.append(message)

    def process_messages(self):
        while self.message_queue:
            message = self.message_queue.pop(0)
            self.handle_message(message)

    # ---------------------------------------------------------
    # Leader selection
    # ---------------------------------------------------------

    def get_leader(self, view=None):
        if view is None:
            view = self.viewNumber

        return self.config.get_leader(view)

    # ---------------------------------------------------------
    # General helpers
    # ---------------------------------------------------------

    def same_node(self, node_a, node_b):
        if node_a is None or node_b is None:
            return False

        return node_a.id == node_b.id

    def is_valid_qc(self, qc, expected_type, view=None):
        return verify_qc(
            self.crypto,
            qc,
            self.config.quorum_size,
            self.config.replica_ids,
            expected_type=expected_type,
            expected_view=view
        )

    def is_valid_prepare_qc(self, qc):
        if qc is None:
            return False

        if qc.type == "GENESIS":
            return self.same_node(qc.node, self.tree.genesis)

        return self.is_valid_qc(qc, "PREPARE")

    # ---------------------------------------------------------
    # Message processing
    # ---------------------------------------------------------

    def handle_message(self, message):
        self.log(
            f"Processing {getattr(message, 'type', type(message).__name__)} "
            f"from {getattr(message, 'sender', '?')}"
        )

        self.maybe_sync_view(message)

        message_type = getattr(message, "type", None)

        if message_type == "NEW_VIEW":
            self.handle_new_view(message)

        elif message_type == "PREPARE":
            if getattr(message, "partialSig", None) is not None:
                self.handle_prepare_vote(message)
            else:
                self.handle_prepare(message)

        elif message_type == "PRECOMMIT":
            if getattr(message, "partialSig", None) is not None:
                self.handle_precommit_vote(message)
            else:
                self.handle_precommit(message)

        elif message_type == "COMMIT":
            if getattr(message, "partialSig", None) is not None:
                self.handle_commit_vote(message)
            else:
                self.handle_commit(message)

        elif message_type == "DECIDE":
            self.handle_decide(message)

        elif message_type == "RESULT":
            self.handle_result_vote(message)

        elif message_type == "RESULT_REQUEST":
            self.handle_result_request(message)

        else:
            self.handle_extra_message(message)

    def handle_extra_message(self, message):
        self.log(
            f"Ignoring unknown message type: "
            f"{getattr(message, 'type', type(message).__name__)}"
        )

    # ---------------------------------------------------------
    # View synchronisation
    # ---------------------------------------------------------

    def maybe_sync_view(self, message):
        """
        Jump to a higher view advertised by a valid leader message.

        Without this, one dropped view-change message can leave replicas
        stuck in different views, so no NEW_VIEW quorum ever forms.
        """
        message_type = getattr(message, "type", None)
        message_view = getattr(message, "viewNumber", None)

        if message_view is None:
            return

        if message_type == "NEW_VIEW":
            target_view = message_view + 1
        else:
            target_view = message_view

        if target_view <= self.viewNumber:
            return

        # Votes are only meaningful in the view in which they were cast.
        if getattr(message, "partialSig", None) is not None:
            return

        if message_type == "NEW_VIEW":
            if not self.config.is_member(message.sender):
                return
        elif message_type in (
            "PREPARE",
            "PRECOMMIT",
            "COMMIT",
            "DECIDE"
        ):
            if message.sender != self.config.get_leader(message_view):
                return
        else:
            return

        high_qc = getattr(message, "justify", None)
        self.sync_to_view(target_view, high_qc)

    def _reset_phase_state(self):
        self.newViewMessages = {}

        self.prepareVotes = {}
        self.preparePhaseFinished = False

        self.precommitVotes = {}
        self.precommitQC = None
        self.precommitPhaseFinished = False

        self.commitVotes = {}
        self.commitQC = None
        self.commitPhaseFinished = False

        self.currentProposal = None
        self.currentHighQC = None

    def sync_to_view(self, target_view, high_qc=None):
        if target_view <= self.viewNumber:
            return

        self.log(
            f"Syncing view {self.viewNumber} -> {target_view}"
        )

        if (
            high_qc is not None
            and high_qc.type in ("PREPARE", "GENESIS")
            and high_qc.viewNumber > self.prepareQC.viewNumber
        ):
            self.prepareQC = high_qc

        self.viewNumber = target_view
        self._reset_phase_state()

        next_leader = self.get_leader(target_view)

        message = self.build_new_view_message(target_view - 1)
        self.send(next_leader, message)

    # ---------------------------------------------------------
    # Client requests
    # ---------------------------------------------------------

    def handle_client_message(self, command):
        self.pendingCommands.append(command)
        self.log(f"Received client command: {command}")

        if self.get_leader() == self.id:
            self.run_prepare_as_leader()

    def get_next_command(self):
        if not self.pendingCommands:
            return None

        return self.pendingCommands.pop(0)

    # ---------------------------------------------------------
    # Hooks for subclasses
    # ---------------------------------------------------------

    def decorate_prepare_message(self, message):
        return message

    def validate_prepare_payload(self, message):
        return True

    def on_decide(self, commit_qc):
        pass

    def on_result_certified(self, request_key, result_qc):
        pass

    def on_new_view_quorum(self):
        pass

    def validate_result_vote(self, vote):
        return True

    def result_group(self):
        return self.group

    def result_stage(self):
        return "EXECUTE"

    def should_advance_after_decide(self, commit_qc):
        return True

    def select_high_qc(self):
        return max(
            (
                message.justify
                for message in self.newViewMessages.values()
            ),
            key=lambda qc: qc.viewNumber
        )

    def build_new_view_message(self, view_number):
        return NewViewMessage(
            qc=self.prepareQC,
            view_number=view_number,
            sender=self.id,
            watermark=self.watermark
        )

    # ---------------------------------------------------------
    # PREPARE phase
    # ---------------------------------------------------------

    def run_prepare_as_leader(self):
        if self.get_leader() != self.id:
            return

        if self.currentProposal is not None:
            return

        if len(self.newViewMessages) < self.config.quorum_size:
            return

        highQC = self.select_high_qc()

        self.currentHighQC = highQC

        command = None
        while self.pendingCommands:
            candidate = self.get_next_command()
            request_key = candidate.get_request_key()

            if request_key in self.executedRequests:
                self.log(f"Command already executed: {candidate}")
                continue

            if (
                self.group == self.result_group()
                and getattr(self, "stage", None) == "ANSWER"
                and request_key in self.resultQCs
            ):
                self.log(f"Answer already certified: {candidate}")
                continue

            command = candidate
            break

        if command is None:
            self.log("No client command available. Waiting.")
            return

        self.log(f"Preparing command {command}")

        if not self.tree.contains(highQC.node):
            self.tree.add_subtree(highQC.node)

        proposal = self.utils.createLeaf(highQC.node, command)
        self.currentProposal = proposal

        message = self.utils.Msg("PREPARE", proposal, highQC)
        message = self.decorate_prepare_message(message)

        self.log("Broadcasting PREPARE")
        self.broadcast(message)

    def handle_prepare(self, message):
        self.log("Handling PREPARE proposal")

        if not self.utils.matchingMsg(
            message,
            "PREPARE",
            self.viewNumber
        ):
            self.log("Rejected PREPARE: incorrect type or view")
            return

        leader = self.get_leader()

        if message.sender != leader:
            self.log("Rejected PREPARE: sender is not leader")
            return

        if message.node is None or message.justify is None:
            self.log("Rejected PREPARE: missing node or QC")
            return

        if not self.is_valid_prepare_qc(message.justify):
            self.log("Rejected PREPARE: invalid justification QC")
            return

        if not message.node.extends(message.justify.node):
            self.log("Rejected PREPARE: proposal does not extend QC node")
            return

        if not self.validate_prepare_payload(message):
            self.log("Rejected PREPARE: invalid payload")
            return

        if not self.utils.safeNode(message.node, message.justify):
            self.log("Rejected PREPARE: safeNode returned False")
            return

        if self.viewNumber in self.hasVotedPrepare:
            self.log("Already voted PREPARE in this view")
            return

        if not self.tree.contains(message.node):
            self.tree.add_subtree(message.node)

        self.hasVotedPrepare.add(self.viewNumber)

        vote = self.utils.voteMsg("PREPARE", message.node, None)

        self.log(f"Sending PREPARE vote to leader {leader}")
        self.send(leader, vote)

    def handle_prepare_vote(self, message):
        self.log("Handling PREPARE vote")

        if self.get_leader() != self.id:
            return

        if self.preparePhaseFinished:
            return

        if not self.utils.matchingMsg(
            message,
            "PREPARE",
            self.viewNumber
        ):
            return

        if self.currentProposal is None or message.node is None:
            return

        if not self.same_node(message.node, self.currentProposal):
            return

        if message.sender in self.prepareVotes:
            return

        if not self.config.is_member(message.sender):
            return

        valid = self.crypto.verify_partial(
            message.sender,
            message.get_tuple_string(),
            message.partialSig
        )

        if not valid:
            self.log("Rejected invalid PREPARE signature")
            return

        self.prepareVotes[message.sender] = message

        self.log(
            f"Collected PREPARE vote: "
            f"{len(self.prepareVotes)}/{self.config.quorum_size}"
        )

        if len(self.prepareVotes) >= self.config.quorum_size:
            self.finish_prepare_phase()

    def finish_prepare_phase(self):
        if self.preparePhaseFinished:
            return

        if len(self.prepareVotes) < self.config.quorum_size:
            return

        self.preparePhaseFinished = True

        prepareQC = self.utils.buildQC(list(self.prepareVotes.values()))
        self.prepareQC = prepareQC

        self.log(f"Created PREPARE QC: {prepareQC.get_tuple_string()}")

        if self.reduced:
            message = self.utils.Msg("COMMIT", None, prepareQC)
            self.log("Broadcasting COMMIT (PRECOMMIT skipped)")
        else:
            message = self.utils.Msg("PRECOMMIT", None, prepareQC)
            self.log("Broadcasting PRECOMMIT")

        self.broadcast(message)

    # ---------------------------------------------------------
    # PRECOMMIT phase (normal mode only)
    # ---------------------------------------------------------

    def handle_precommit(self, message):
        self.log("Handling PRECOMMIT proposal")

        if not self.utils.matchingMsg(
            message,
            "PRECOMMIT",
            self.viewNumber
        ):
            self.log("Rejected PRECOMMIT: incorrect type or view")
            return

        leader = self.get_leader()

        if message.sender != leader:
            self.log("Rejected PRECOMMIT: sender is not leader")
            return

        qc = message.justify

        if not self.utils.matchingQC(qc, "PREPARE", self.viewNumber):
            self.log("Rejected PRECOMMIT: incorrect PREPARE QC")
            return

        if not self.is_valid_prepare_qc(qc):
            self.log("Rejected PRECOMMIT: invalid PREPARE QC")
            return

        if self.viewNumber in self.hasVotedPrecommit:
            self.log("Already voted PRECOMMIT in this view")
            return

        self.prepareQC = qc
        self.hasVotedPrecommit.add(self.viewNumber)

        vote = self.utils.voteMsg("PRECOMMIT", qc.node, None)

        self.log(f"Sending PRECOMMIT vote to leader {leader}")
        self.send(leader, vote)

    def handle_precommit_vote(self, message):
        self.log("Handling PRECOMMIT vote")

        if self.get_leader() != self.id:
            return

        if self.precommitPhaseFinished:
            return

        if not self.utils.matchingMsg(
            message,
            "PRECOMMIT",
            self.viewNumber
        ):
            return

        if self.prepareQC is None or message.node is None:
            return

        if not self.same_node(message.node, self.prepareQC.node):
            return

        if message.sender in self.precommitVotes:
            return

        if not self.config.is_member(message.sender):
            return

        valid = self.crypto.verify_partial(
            message.sender,
            message.get_tuple_string(),
            message.partialSig
        )

        if not valid:
            self.log("Rejected invalid PRECOMMIT signature")
            return

        self.precommitVotes[message.sender] = message

        self.log(
            f"Collected PRECOMMIT vote: "
            f"{len(self.precommitVotes)}/{self.config.quorum_size}"
        )

        if len(self.precommitVotes) >= self.config.quorum_size:
            self.finish_precommit_phase()

    def finish_precommit_phase(self):
        if self.precommitPhaseFinished:
            return

        if len(self.precommitVotes) < self.config.quorum_size:
            return

        self.precommitPhaseFinished = True

        self.precommitQC = self.utils.buildQC(
            list(self.precommitVotes.values())
        )

        self.log(
            f"Created PRECOMMIT QC: "
            f"{self.precommitQC.get_tuple_string()}"
        )

        message = self.utils.Msg("COMMIT", None, self.precommitQC)

        self.log("Broadcasting COMMIT")
        self.broadcast(message)

    # ---------------------------------------------------------
    # COMMIT phase
    # ---------------------------------------------------------

    def handle_commit(self, message):
        self.log("Handling COMMIT proposal")

        if not self.utils.matchingMsg(
            message,
            "COMMIT",
            self.viewNumber
        ):
            self.log("Rejected COMMIT: incorrect type or view")
            return

        leader = self.get_leader()

        if message.sender != leader:
            self.log("Rejected COMMIT: sender is not leader")
            return

        qc = message.justify

        if self.reduced:
            if not self.utils.matchingQC(qc, "PREPARE", self.viewNumber):
                self.log("Rejected COMMIT: incorrect PREPARE QC")
                return

            if not self.is_valid_prepare_qc(qc):
                self.log("Rejected COMMIT: invalid PREPARE QC")
                return
        else:
            if not self.utils.matchingQC(qc, "PRECOMMIT", self.viewNumber):
                self.log("Rejected COMMIT: incorrect PRECOMMIT QC")
                return

            if not self.is_valid_qc(
                qc,
                "PRECOMMIT",
                self.viewNumber
            ):
                self.log("Rejected COMMIT: invalid PRECOMMIT QC")
                return

        if self.viewNumber in self.hasVotedCommit:
            self.log("Already voted COMMIT in this view")
            return

        self.lockedQC = qc
        self.hasVotedCommit.add(self.viewNumber)

        vote = self.utils.voteMsg("COMMIT", qc.node, None)

        self.log(f"Sending COMMIT vote to leader {leader}")
        self.send(leader, vote)

    def expected_commit_node(self):
        if self.reduced:
            return self.prepareQC.node if self.prepareQC else None

        return self.precommitQC.node if self.precommitQC else None

    def handle_commit_vote(self, message):
        self.log("Handling COMMIT vote")

        if self.get_leader() != self.id:
            return

        if self.commitPhaseFinished:
            return

        if not self.utils.matchingMsg(
            message,
            "COMMIT",
            self.viewNumber
        ):
            return

        expected_node = self.expected_commit_node()

        if expected_node is None or message.node is None:
            return

        if not self.same_node(message.node, expected_node):
            return

        if message.sender in self.commitVotes:
            return

        if not self.config.is_member(message.sender):
            return

        valid = self.crypto.verify_partial(
            message.sender,
            message.get_tuple_string(),
            message.partialSig
        )

        if not valid:
            self.log("Rejected invalid COMMIT signature")
            return

        self.commitVotes[message.sender] = message

        self.log(
            f"Collected COMMIT vote: "
            f"{len(self.commitVotes)}/{self.config.quorum_size}"
        )

        if len(self.commitVotes) >= self.config.quorum_size:
            self.finish_commit_phase()

    def finish_commit_phase(self):
        if self.commitPhaseFinished:
            return

        if len(self.commitVotes) < self.config.quorum_size:
            return

        self.commitPhaseFinished = True

        self.commitQC = self.utils.buildQC(list(self.commitVotes.values()))

        self.log(f"Created COMMIT QC: {self.commitQC.get_tuple_string()}")

        message = self.utils.Msg("DECIDE", None, self.commitQC)

        self.log("Broadcasting DECIDE")
        self.broadcast(message)

    # ---------------------------------------------------------
    # DECIDE and execution
    # ---------------------------------------------------------

    def handle_decide(self, message):
        self.log("Handling DECIDE")

        if not self.utils.matchingMsg(
            message,
            "DECIDE",
            self.viewNumber
        ):
            self.log("Rejected DECIDE: incorrect type or view")
            return

        leader = self.get_leader()

        if message.sender != leader:
            self.log("Rejected DECIDE: sender is not leader")
            return

        qc = message.justify

        if not self.utils.matchingQC(qc, "COMMIT", self.viewNumber):
            self.log("Rejected DECIDE: incorrect COMMIT QC")
            return

        if not self.is_valid_qc(qc, "COMMIT", self.viewNumber):
            self.log("Rejected DECIDE: invalid COMMIT QC")
            return

        if self.viewNumber in self.completedViews:
            self.log("This view has already been decided")
            return

        self.completedViews.add(self.viewNumber)

        self.log(f"Deciding node: {qc.node.id}")

        self.on_decide(qc)

        if self.should_advance_after_decide(qc):
            self.start_new_view()

    def execute_through(self, target_node, commit_qc):
        if self.same_node(target_node, self.lastExecuted):
            return

        nodes_to_execute = []
        current = target_node

        while (
            current is not None
            and not self.same_node(current, self.lastExecuted)
        ):
            nodes_to_execute.append(current)
            current = getattr(current, "parent", None)

        if current is None:
            self.log(
                "Cannot execute: target does not extend lastExecuted"
            )
            return

        nodes_to_execute.reverse()

        for node in nodes_to_execute:
            command = node.command

            if command is not None:
                result = self.execute_command(command)
                self.send_result_vote(
                    command,
                    result,
                    commit_qc
                )

            self.lastExecuted = node

    def execute_command(self, command):
        request_key = command.get_request_key()

        if request_key in self.requestResults:
            self.log(f"Returning cached result for request {request_key}")
            return self.requestResults[request_key]

        operation = command.operation
        result = None

        if not operation:
            result = "NO OPERATION"

        elif operation[0] == "CONCAT":
            result = "".join(str(word) for word in operation[1:])

        elif operation[0] == "REVERSE":
            if len(operation) >= 2:
                result = operation[1][::-1]
            else:
                result = "INVALID_OPERATION"

        elif operation[0] == "SET":
            if len(operation) >= 2 and isinstance(operation[1], int):
                self.balance = operation[1]
                result = self.balance
            else:
                result = "INVALID_OPERATION"

        elif operation[0] == "ADD":
            if len(operation) >= 2 and isinstance(operation[1], int):
                self.balance += operation[1]
                result = self.balance
            else:
                result = "INVALID_OPERATION"

        elif operation[0] == "MULT":
            if len(operation) >= 2 and isinstance(operation[1], int):
                self.balance *= operation[1]
                result = self.balance
            else:
                result = "INVALID_OPERATION"

        elif operation[0] == "BACKEND_ANSWER":
            result = operation[1]

        else:
            result = "UNKNOWN_OPERATION"

        self.executedRequests.add(request_key)
        self.requestResults[request_key] = result
        self.executedCommands.append(command)

        self.log(f"Executed command: {command}")
        self.log(f"Execution result: {result}")

        return result

    # ---------------------------------------------------------
    # Result certification
    # ---------------------------------------------------------

    def build_result_statement(
        self,
        client_id,
        request_id,
        node_id,
        result,
        commit_qc,
        nested_qc=None
    ):
        return result_statement(
            client_id,
            request_id,
            node_id,
            result,
            commit_qc,
            group=self.result_group(),
            stage=self.result_stage(),
            nested_qc=nested_qc
        )

    def send_result_vote(
        self,
        command,
        result,
        commit_qc,
        nested_qc=None
    ):
        request_key = command.get_request_key()

        statement = self.build_result_statement(
            command.client_id,
            command.request_id,
            commit_qc.node.id,
            result,
            commit_qc,
            nested_qc=nested_qc
        )

        signature = self.crypto.sign(self.id, statement)

        vote = ResultVote(
            sender=self.id,
            client_id=command.client_id,
            request_id=command.request_id,
            node_id=commit_qc.node.id,
            result=result,
            commit_qc=commit_qc,
            partial_signature=signature,
            group=self.result_group(),
            stage=self.result_stage(),
            nested_qc=nested_qc
        )

        self.localResultVotes[
            (command.request_id, self.result_stage())
        ] = vote

        leader = self.get_leader(commit_qc.viewNumber)

        self.log(
            f"Sending signed result for request {request_key} "
            f"to view {commit_qc.viewNumber} leader {leader}"
        )

        if leader == self.id:
            self.handle_result_vote(vote)
        else:
            self.send(leader, vote)

    def is_request_in_committed_chain(self, request_key, commit_qc):
        if commit_qc is None or commit_qc.node is None:
            return False

        current = commit_qc.node

        while current is not None:
            command = current.command

            if command is not None:
                if command.get_request_key() == request_key:
                    return True

            current = current.parent

        return False

    def handle_result_vote(self, vote):
        if vote.commit_qc is None:
            self.log("Rejected result vote: missing COMMIT QC")
            return

        committed_view = vote.commit_qc.viewNumber
        commit_leader = self.get_leader(committed_view) == self.id
        current_leader = (
            self.get_leader() == self.id
            and self.viewNumber > committed_view
        )

        # Normally result votes go to the leader of the committed view.
        # If that leader failed, a later leader may recover the result
        # certificate by requesting the cached votes again.
        if not (commit_leader or current_leader):
            self.log(
                f"Ignoring RESULT: replica {self.id} is not "
                f"the leader of committed view {committed_view}"
            )
            return

        request_key = vote.get_request_key()

        if request_key in self.resultQCs:
            self.log(f"Result already certified for {request_key}")
            return

        if not self.config.is_member(vote.sender):
            self.log("Rejected result vote: unknown sender")
            return

        if vote.group != self.result_group():
            self.log("Rejected result vote: wrong group")
            return

        if vote.stage != self.result_stage():
            self.log("Rejected result vote: wrong stage")
            return

        if not self.is_valid_qc(
            vote.commit_qc,
            "COMMIT",
            committed_view
        ):
            self.log("Rejected result vote: invalid COMMIT QC")
            return

        if vote.node_id != vote.commit_qc.node.id:
            self.log("Rejected result vote: wrong certified node")
            return

        if not self.is_request_in_committed_chain(
            request_key,
            vote.commit_qc
        ):
            self.log("Rejected result vote: request is not committed")
            return

        if not self.validate_result_vote(vote):
            self.log("Rejected result vote: invalid nested certificate")
            return

        statement = vote.get_tuple_string()

        if not self.crypto.verify_partial(
            vote.sender,
            statement,
            vote.partialSig
        ):
            self.log("Rejected result vote: invalid signature")
            return

        if request_key not in self.resultVotes:
            self.resultVotes[request_key] = {}

        vote_groups = self.resultVotes[request_key]

        if statement not in vote_groups:
            vote_groups[statement] = {}

        votes = vote_groups[statement]

        if vote.sender in votes:
            self.log(
                f"Ignoring duplicate result vote from replica "
                f"{vote.sender}"
            )
            return

        votes[vote.sender] = vote

        self.log(
            f"Collected result votes for {request_key}: "
            f"{len(votes)}/{self.config.quorum_size}"
        )

        if len(votes) >= self.config.quorum_size:
            self.finish_result_phase(request_key, statement)

    def finish_result_phase(self, request_key, statement):
        if request_key in self.resultQCs:
            return

        votes = self.resultVotes[request_key][statement]

        if len(votes) < self.config.quorum_size:
            return

        first_vote = next(iter(votes.values()))

        signatures = {
            sender: vote.partialSig
            for sender, vote in votes.items()
        }

        aggregate = self.crypto.combine(statement, signatures)

        result_qc = ResultQC(
            client_id=first_vote.client_id,
            request_id=first_vote.request_id,
            node_id=first_vote.node_id,
            result=first_vote.result,
            commit_qc=first_vote.commit_qc,
            signatures=signatures,
            aggregate_signature=aggregate,
            group=first_vote.group,
            stage=first_vote.stage,
            nested_qc=first_vote.nested_qc
        )

        self.resultQCs[request_key] = result_qc

        self.log(f"Created Result QC for request {request_key}")

        self.on_result_certified(request_key, result_qc)

    def handle_result_request(self, message):
        if not self.config.is_member(message.sender):
            return

        key = (message.seq, message.stage)
        vote = self.localResultVotes.get(key)

        if vote is None:
            return

        self.send(message.sender, vote)

    def request_result_votes(self, seq, stage):
        message = ResultRequest(
            sender=self.id,
            seq=seq,
            stage=stage,
            commit_view=self.viewNumber
        )
        self.broadcast(message)

    def verify_result_certificate(
        self,
        result_qc,
        group,
        stage,
        quorum_size,
        member_ids
    ):
        return verify_result_qc(
            self.crypto,
            result_qc,
            quorum_size,
            member_ids,
            group=group,
            stage=stage
        )

    # ---------------------------------------------------------
    # NEW_VIEW phase
    # ---------------------------------------------------------

    def start_new_view(self):
        old_view = self.viewNumber
        new_view = old_view + 1

        message = self.build_new_view_message(old_view)

        next_leader = self.get_leader(new_view)

        self.viewNumber = new_view

        self.log(f"Entering view {new_view}")

        self._reset_phase_state()

        self.log(f"Sending NEW_VIEW to next leader {next_leader}")

        self.send(next_leader, message)

    def on_timeout(self):
        self.log("View timeout")
        self.start_new_view()

    def handle_new_view(self, message):
        self.log(f"Received NEW_VIEW from replica {message.sender}")

        if self.get_leader() != self.id:
            self.log("Ignoring NEW_VIEW: this replica is not leader")
            return

        if message.viewNumber != self.viewNumber - 1:
            self.log(
                f"Rejected NEW_VIEW: incorrect view number "
                f"{message.viewNumber}"
            )
            return

        if message.justify is None:
            self.log("Rejected NEW_VIEW: missing QC")
            return

        if not self.is_valid_prepare_qc(message.justify):
            self.log("Rejected NEW_VIEW: invalid QC")
            return

        if not self.config.is_member(message.sender):
            self.log(
                f"Rejected NEW_VIEW: unknown sender {message.sender}"
            )
            return

        if message.sender in self.newViewMessages:
            self.log(
                f"Ignoring duplicate NEW_VIEW {message.sender}"
            )
            return

        self.watermark = max(
            self.watermark,
            getattr(message, "watermark", 0)
        )

        self.newViewMessages[message.sender] = message

        self.log(
            f"Collected NEW_VIEW messages: "
            f"{len(self.newViewMessages)}/{self.config.quorum_size}"
        )

        if len(self.newViewMessages) >= self.config.quorum_size:
            self.on_new_view_quorum()
            self.run_prepare_as_leader()
