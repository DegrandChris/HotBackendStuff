
from .HotStuffUtils import HotStuffUtils
from .BlockTree import BlockTree
from .ResultQC import ResultQC
from .ResultVote import ResultVote, result_statement
from .Node import Node
from .Network import Network
from .Config import Config
from .Crypto import CryptoProvider
from .QC import QC

class Replica:
    """
    Basic HotStuff replica with an additional result-certification phase.

    The replica participates in the four Basic HotStuff phases:

        1. PREPARE
        2. PRECOMMIT
        3. COMMIT
        4. DECIDE

    After DECIDE, replicas execute committed commands and send signed
    execution results to the leader of the view that committed them.

    That leader collects a quorum of matching result votes, constructs
    a ResultQC, and sends the certified result to the client.

    - Node provides: id, parent, command, extends().
    - Config provides: get_leader(view), quorum_size, n.
    - HotStuffUtils provides: Msg(), voteMsg(), buildQC(),
      matchingMsg(), matchingQC(), safeNode(), createLeaf().
    - Network provides: send(), broadcast(), send_to_client().
    - ResultVote provides: sender, client_id, request_id, node_id,
      result, commit_qc, partialSig, get_tuple_string().
    - ResultQC stores the result and its certificate.
    """

    def __init__(
        self,
        replica_id: int,
        config: Config,
        network: Network,
        crypto: CryptoProvider,
        genesis: Node,
        genesis_qc: QC,
        logging:bool =False
    ):
        """
        Initialise the replica and its local HotStuff state.

        Each replica maintains its own block tree, execution history,
        message queues, and vote collections.
        """

        self.id = replica_id

        # Shared infrastructure.
        self.config = config
        self.network = network
        self.crypto = crypto

        # Local block tree.
        self.tree = BlockTree(genesis)

        # Initial consensus state.
        self.viewNumber = 1
        self.prepareQC = genesis_qc
        self.lockedQC = genesis_qc

        # Execution state.
        self.lastExecuted = genesis
        self.executedCommands = []
        self.executedRequests = set()

        # HotStuff helper methods.
        self.utils = HotStuffUtils(self)

        # Logging configuration.
        self.logging = logging

        # Incoming messages waiting to be processed.
        self.message_queue = []

        # Client commands waiting to be proposed.
        self.pendingCommands = []
        self.balance = 0 # Used for the commands that use numbers

        # Current proposal and highest QC known to this replica.
        self.currentProposal = None
        self.currentHighQC = None

        # NEW_VIEW message tracking.
        self.newViewMessages = {}

        # PREPARE phase tracking.
        self.prepareVotes = {}
        self.hasVotedPrepare = set()
        self.preparePhaseFinished = False

        # PRECOMMIT phase tracking.
        self.precommitVotes = {}
        self.precommitQC = None
        self.hasVotedPrecommit = set()
        self.precommitPhaseFinished = False

        # COMMIT phase tracking.
        self.commitVotes = {}
        self.commitQC = None
        self.hasVotedCommit = set()
        self.commitPhaseFinished = False

        # Result votes are grouped by:
        #
        #   request key -> result statement -> sender -> vote
        #
        # This ensures that votes for different results are never
        # combined into the same result certificate.
        self.resultVotes = {}

        # Result certificates created by this replica.
        # Indexed by (client_id, request_id).
        self.resultQCs = {}

        # Cached execution results.
        # Indexed by (client_id, request_id).
        self.requestResults = {}

        # Prevent duplicate DECIDE processing within a view.
        self.completedViews = set()

    # ---------------------------------------------------------
    # Logging
    # ---------------------------------------------------------

    def log(self, message):
        """
        Print a log message if logging is enabled.
        """
        if self.logging:
            print(
                f"[Replica {self.id} | View {self.viewNumber}] "
                f"{message}"
            )

    # ---------------------------------------------------------
    # Communication
    # ---------------------------------------------------------

    def send(self, receiver, message):
        """
        Send a message to another replica through the network.

        Used for replica -> leader communication
        """
        self.network.send(
            sender=self.id,
            receiver=receiver,
            message=message
        )

    def broadcast(self, message):
        """
        Broadcast a message to all replicas.

        This is used for leader messages such as PREPARE,
        PRECOMMIT, COMMIT, and DECIDE.
        """
        self.network.broadcast(
            sender=self.id,
            message=message
        )

    def receive_message(self, message):
        """
        Add an incoming message to the local message queue.

        The message is processed later by process_messages().
        """
        self.message_queue.append(message)

    def process_messages(self):
        """
        Process all messages currently waiting in the local queue.

        Messages may cause additional messages to be sent through
        the network. Those messages will be processed when the
        receiving replica next calls process_messages().
        """
        while self.message_queue:
            message = self.message_queue.pop(0)
            self.handle_message(message)

    # ---------------------------------------------------------
    # Leader selection
    # ---------------------------------------------------------

    def get_leader(self, view=None):
        """
        Return the leader for a given view.

        If no view is supplied, use the replica's current view.

        Supplying an explicit view is important for result votes:
        a replica may have advanced to a newer view while the
        previous view's leader is still collecting result votes.
        """
        if view is None:
            view = self.viewNumber

        return self.config.get_leader(view)

    # ---------------------------------------------------------
    # General helpers
    # ---------------------------------------------------------

    def same_node(self, node_a, node_b):
        """
        Compare two nodes by their logical IDs.

        Useful for comparing nodes from other replicas that are different objects
        """
        if node_a is None or node_b is None:
            return False

        return node_a.id == node_b.id

    def is_valid_qc(self, qc, expected_type, view=None):
        """
        Validate a quorum certificate.

        Checks:
        - The QC exists.
        - Its type is correct.
        - It refers to a node.
        - Its view is correct, if a view was specified.
        - It contains signatures and an aggregate signature.
        - The aggregate signature is cryptographically valid.
        """
        if qc is None:
            return False

        if qc.type != expected_type:
            return False

        if qc.node is None:
            return False

        if view is not None and qc.viewNumber != view:
            return False

        if not qc.signatures:
            return False

        if not qc.aggregate_signature:
            return False

        return self.crypto.verify_qc(
            qc.get_tuple_string(),
            qc.aggregate_signature,
            qc.signatures.keys()
        )

    def is_valid_prepare_qc(self, qc):
        """
        Validate a PREPARE QC.

        The genesis QC is trusted as the initial certificate and
        does not need the usual quorum-signature validation.
        """
        if qc is None:
            return False

        if qc.type == "GENESIS":
            return self.same_node(qc.node, self.tree.genesis)

        return self.is_valid_qc(qc, "PREPARE")


    # ---------------------------------------------------------
    # Message processing
    # ---------------------------------------------------------

    def handle_message(self, message):
        """
        Dispatch an incoming message to its corresponding handler.

        Vote messages are distinguished from leader messages by
        whether partialSig is present.
        """
        self.log(
            f"Processing {message.type} from replica "
            f"{message.sender}"
        )

        if message.type == "NEW_VIEW":
            self.handle_new_view(message)

        elif message.type == "PREPARE":
            if message.partialSig is not None:
                self.handle_prepare_vote(message)
            else:
                self.handle_prepare(message)

        elif message.type == "PRECOMMIT":
            if message.partialSig is not None:
                self.handle_precommit_vote(message)
            else:
                self.handle_precommit(message)

        elif message.type == "COMMIT":
            if message.partialSig is not None:
                self.handle_commit_vote(message)
            else:
                self.handle_commit(message)

        elif message.type == "DECIDE":
            self.handle_decide(message)

        elif message.type == "RESULT":
            self.handle_result_vote(message)

        else:
            self.log(f"Ignoring unknown message type: {message.type}")

    # ---------------------------------------------------------
    # Client requests
    # ---------------------------------------------------------

    def handle_client_message(self, command):
        """
        Receive a new command from a client.

        The command is placed in the pending queue. If this replica
        is the current leader and has collected enough NEW_VIEW
        messages, it can immediately attempt to propose the command.
        """
        self.pendingCommands.append(command)

        self.log(f"Received client command: {command}")

        if self.get_leader() == self.id:
            self.run_prepare_as_leader()

    def get_next_command(self):
        """
        Return and remove the next pending command.

        Returns None if there are no commands waiting.
        """
        if not self.pendingCommands:
            return None

        return self.pendingCommands.pop(0)

    # ---------------------------------------------------------
    # PREPARE phase
    # ---------------------------------------------------------

    def run_prepare_as_leader(self):
        """
        Create and broadcast a PREPARE proposal.

        The leader:
        1. Checks that it is the leader of the current view.
        2. Waits until it has a quorum of NEW_VIEW messages.
        3. Selects the highest QC received in those messages.
        4. Finds the next command that has not already executed.
        5. Creates a new node extending the highest-QC node.
        6. Broadcasts the PREPARE proposal.
        """

        if self.get_leader() != self.id:
            return

        # Do not create a second proposal in the same view.
        if self.currentProposal is not None:
            return

        # The leader needs a quorum of NEW_VIEW messages first.
        if len(self.newViewMessages) < self.config.quorum_size:
            return

        # Select the highest QC received in NEW_VIEW messages.
        highQC = max(
            (
                message.justify
                for message in self.newViewMessages.values()
            ),
            key=lambda qc: qc.viewNumber
        )

        self.currentHighQC = highQC

        # Find the next command that has not already been executed.
        command = None

        while self.pendingCommands:
            candidate = self.get_next_command()

            request_key = candidate.get_request_key()

            if request_key in self.executedRequests:
                self.log(f"Command already executed: {candidate}")
                continue

            command = candidate
            break

        if command is None:
            self.log("No client command available. Waiting.")
            return

        self.log(f"Preparing command {command}")

        # Make sure the highest-QC node and its ancestors are
        # available in the local block tree.
        if not self.tree.contains(highQC.node):
            self.tree.add_subtree(highQC.node)

        # Create a new node extending the highest-QC node.
        proposal = self.utils.createLeaf(
            highQC.node,
            command
        )

        self.currentProposal = proposal

        self.log(f"Created proposal: {proposal.id}")

        # The PREPARE message contains both the proposal and
        # the QC that justifies extending its parent.
        prepare_message = self.utils.Msg(
            "PREPARE",
            proposal,
            highQC
        )

        self.log("Broadcasting PREPARE")
        self.broadcast(prepare_message)

    def handle_prepare(self, message):
        """
        Handle a PREPARE proposal received from the leader.

        A replica votes only if:
        - The message belongs to the current view.
        - The sender is the current leader.
        - The proposal and justification exist.
        - The justification QC is valid.
        - The proposal extends the justified node.
        - The HotStuff safeNode rule is satisfied.
        - The replica has not already voted PREPARE in this view.
        """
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

        # The proposal must extend the node certified by its QC.
        if not message.node.extends(message.justify.node):
            self.log(
                "Rejected PREPARE: proposal does not extend QC node"
            )
            return

        # Apply the HotStuff safety rule before voting.
        if not self.utils.safeNode(
            message.node,
            message.justify
        ):
            self.log("Rejected PREPARE: safeNode returned False")
            return

        # A replica must not vote twice in the same view.
        if self.viewNumber in self.hasVotedPrepare:
            self.log("Already voted PREPARE in this view")
            return

        # Store the proposal and any missing ancestors locally.
        if not self.tree.contains(message.node):
            self.tree.add_subtree(message.node)

        self.hasVotedPrepare.add(self.viewNumber)

        vote = self.utils.voteMsg(
            "PREPARE",
            message.node,
            None
        )

        self.log(f"Sending PREPARE vote to leader {leader}")
        self.send(leader, vote)

    def handle_prepare_vote(self, message):
        """
        Collect PREPARE votes as the current leader.

        A vote is counted only if:
        - This replica is the current leader.
        - The PREPARE phase has not already finished.
        - The vote belongs to the current view.
        - The vote refers to the current proposal.
        - The sender's signature is valid.
        - The sender has not already voted.

        Once a quorum is collected, finish_prepare_phase() is called.
        """
        self.log("Handling PREPARE vote")

        if self.get_leader() != self.id:
            return

        if self.preparePhaseFinished:
            self.log("PREPARE phase already finished")
            return

        if not self.utils.matchingMsg(
            message,
            "PREPARE",
            self.viewNumber
        ):
            return

        if self.currentProposal is None:
            return

        if message.node is None:
            return

        if not self.same_node(
            message.node,
            self.currentProposal
        ):
            return

        if message.sender in self.prepareVotes:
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
        """
        Create a PREPARE QC after collecting enough PREPARE votes.

        The leader broadcasts this QC in a PRECOMMIT message.
        """
        if self.preparePhaseFinished:
            return

        if len(self.prepareVotes) < self.config.quorum_size:
            return

        self.preparePhaseFinished = True

        prepareQC = self.utils.buildQC(
            list(self.prepareVotes.values())
        )

        self.prepareQC = prepareQC

        self.log(f"Created PREPARE QC: {prepareQC.get_tuple_string()}")

        message = self.utils.Msg(
            "PRECOMMIT",
            None,
            prepareQC
        )

        self.log("Broadcasting PRECOMMIT")
        self.broadcast(message)

    # ---------------------------------------------------------
    # PRECOMMIT phase
    # ---------------------------------------------------------

    def handle_precommit(self, message):
        """
        Handle a PRECOMMIT message from the leader.

        The message must contain a valid PREPARE QC for the current
        view. The replica updates its prepareQC and sends a
        PRECOMMIT vote to the leader.
        """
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

        if not self.utils.matchingQC(
            qc,
            "PREPARE",
            self.viewNumber
        ):
            self.log("Rejected PRECOMMIT: incorrect PREPARE QC")
            return

        if not self.is_valid_prepare_qc(qc):
            self.log("Rejected PRECOMMIT: invalid PREPARE QC")
            return

        if self.viewNumber in self.hasVotedPrecommit:
            self.log("Already voted PRECOMMIT in this view")
            return

        # Remember the highest PREPARE QC that this replica has seen.
        self.prepareQC = qc
        self.hasVotedPrecommit.add(self.viewNumber)

        vote = self.utils.voteMsg(
            "PRECOMMIT",
            qc.node,
            None
        )

        self.log(f"Sending PRECOMMIT vote to leader {leader}")
        self.send(leader, vote)

    def handle_precommit_vote(self, message):
        """
        Collect PRECOMMIT votes as the current leader.

        All accepted votes must refer to the node certified by
        the leader's PREPARE QC.
        """
        self.log("Handling PRECOMMIT vote")

        if self.get_leader() != self.id:
            return

        if self.precommitPhaseFinished:
            self.log("PRECOMMIT phase already finished")
            return

        if not self.utils.matchingMsg(
            message,
            "PRECOMMIT",
            self.viewNumber
        ):
            return

        if self.prepareQC is None or message.node is None:
            return

        if not self.same_node(
            message.node,
            self.prepareQC.node
        ):
            return

        if message.sender in self.precommitVotes:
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
        """
        Create a PRECOMMIT QC after collecting a quorum of votes.

        The leader broadcasts the PRECOMMIT QC in a COMMIT message.
        """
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

        message = self.utils.Msg(
            "COMMIT",
            None,
            self.precommitQC
        )

        self.log("Broadcasting COMMIT")
        self.broadcast(message)

    # ---------------------------------------------------------
    # COMMIT phase
    # ---------------------------------------------------------

    def handle_commit(self, message):
        """
        Handle a COMMIT message from the leader.

        The message must contain a valid PRECOMMIT QC. The replica
        updates its lockedQC before sending its COMMIT vote.
        """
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

        if not self.utils.matchingQC(
            qc,
            "PRECOMMIT",
            self.viewNumber
        ):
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

        # Update the lock before sending the COMMIT vote.
        self.lockedQC = qc
        self.hasVotedCommit.add(self.viewNumber)

        vote = self.utils.voteMsg(
            "COMMIT",
            qc.node,
            None
        )

        self.log(f"Sending COMMIT vote to leader {leader}")
        self.send(leader, vote)

    def handle_commit_vote(self, message):
        """
        Collect COMMIT votes as the current leader.

        Once a quorum of valid votes has been collected, the leader
        creates a COMMIT QC and proceeds to DECIDE.
        """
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

        if self.precommitQC is None or message.node is None:
            return

        if not self.same_node(
            message.node,
            self.precommitQC.node
        ):
            return

        if message.sender in self.commitVotes:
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
        """
        Create a COMMIT QC and broadcast DECIDE.

        The COMMIT QC certifies the node that replicas should
        execute, together with all of its committed ancestors.
        """
        if self.commitPhaseFinished:
            return

        if len(self.commitVotes) < self.config.quorum_size:
            return

        self.commitPhaseFinished = True

        self.commitQC = self.utils.buildQC(
            list(self.commitVotes.values())
        )

        self.log(
            f"Created COMMIT QC: "
            f"{self.commitQC.get_tuple_string()}"
        )

        message = self.utils.Msg(
            "DECIDE",
            None,
            self.commitQC
        )

        self.log("Broadcasting DECIDE")
        self.broadcast(message)

    # ---------------------------------------------------------
    # DECIDE and execution
    # ---------------------------------------------------------

    def handle_decide(self, message):
        """
        Handle a DECIDE message from the leader.

        A valid DECIDE message contains a COMMIT QC. Once validated,
        the replica executes all commands through the certified node,
        sends result votes, and advances to the next view.

        Result collection is deliberately independent of view
        advancement: the previous leader can continue collecting
        result votes after replicas enter a newer view.
        """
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

        if not self.utils.matchingQC(
            qc,
            "COMMIT",
            self.viewNumber
        ):
            self.log("Rejected DECIDE: incorrect COMMIT QC")
            return

        if not self.is_valid_qc(
            qc,
            "COMMIT",
            self.viewNumber
        ):
            self.log("Rejected DECIDE: invalid COMMIT QC")
            return

        # Prevent the same view from being decided more than once.
        if self.viewNumber in self.completedViews:
            self.log("This view has already been decided")
            return

        self.completedViews.add(self.viewNumber)

        self.log(f"Deciding node: {qc.node.id}")

        # Execute all committed commands and send result votes.
        self.execute_through(qc.node, qc)

        self.log("DECIDE completed")

        # Advance to the next view.
        #
        # Result votes sent above are routed using the COMMIT QC's
        # view number, so they still reach this view's old leader.
        self.start_new_view()

    def execute_through(self, target_node, commit_qc):
        """
        Execute commands between lastExecuted and target_node.

        Execution proceeds in ancestor-first order.

        The COMMIT QC certifies target_node and its ancestors.
        Consequently, each result vote references target_node,
        even if the command being executed belongs to an earlier
        node in the committed chain.

        This ensures that the result vote and its COMMIT QC refer
        to the same certified node.
        """
        if self.same_node(target_node, self.lastExecuted):
            return

        nodes_to_execute = []
        current = target_node

        # Walk backwards from the target until reaching lastExecuted.
        while (
            current is not None
            and not self.same_node(current, self.lastExecuted)
        ):
            nodes_to_execute.append(current)
            current = getattr(current, "parent", None)

        # The target must extend the last executed node.
        if current is None:
            self.log(
                "Cannot execute: target does not extend lastExecuted"
            )
            return

        # Reverse the list to execute commands in chronological order.
        nodes_to_execute.reverse()

        for node in nodes_to_execute:
            command = node.command

            if command is not None:
                result = self.execute_command(command)

                # The COMMIT QC certifies target_node, not necessarily
                # the individual node containing this command.
                self.send_result_vote(
                    command,
                    result,
                    commit_qc
                )

            # Advance the local execution pointer.
            self.lastExecuted = node

    def execute_command(self, command):
        """
        Execute a command and return its result.

        Results are cached using (client_id, request_id). If the
        same request is encountered again, its cached result is
        returned instead of executing it twice.

        Supported Operations:
        - CONCAT: concats the rest of the message
        - REVERSE: reverse the second word 
        """
        request_key = command.get_request_key()

        # Return the cached result if this request was executed before.
        if request_key in self.requestResults:
            self.log(
                f"Returning cached result for request {request_key}"
            )
            return self.requestResults[request_key]

        operation = command.operation

        if not operation:
            result = "NO OPERATION"

        elif operation[0] == "CONCAT":
            result = "".join(
                str(word) for word in operation[1:]
            )

        elif operation[0] == "REVERSE":
            if len(operation) >= 2:
                result = operation[1][::-1]

        elif operation[0] == "SET":
            if len(operation) >= 2 and isinstance(operation[1], int):
                self.balance = operation[1]
                result = self.balance

        elif operation[0] == "ADD":
            if len(operation) >= 2 and isinstance(operation[1], int):
                self.balance += operation[1]
                result = self.balance

        elif operation[0] == "MULT":
            if len(operation) >= 2 and isinstance(operation[1], int):
                self.balance *= operation[1]
                result = self.balance

        else:
            result = "UNKNOWN_OPERATION"

        # Record the execution and cache its result.
        self.executedRequests.add(request_key)
        self.requestResults[request_key] = result
        self.executedCommands.append(command)

        self.log(f"Executed command: {command}")
        self.log(f"Execution result: {result}")

        return result

    # ---------------------------------------------------------
    # Result certification
    # ---------------------------------------------------------

    def send_result_vote(self, command, result, commit_qc):
        """
        Sign an execution result and send it to the correct leader.

        IMPORTANT:
        The recipient is the leader of commit_qc.viewNumber, not
        necessarily the leader of this replica's current view.

        This is what allows a previous view's leader to finish
        collecting result votes after a view change.

        All commands in the committed chain use the node ID certified
        by the COMMIT QC in their result statement.
        """
        request_key = command.get_request_key()

        certified_node_id = commit_qc.node.id

        # Build the exact statement that replicas will sign.
        statement = result_statement(
            command.client_id,
            command.request_id,
            certified_node_id,
            result,
            commit_qc
        )

        # Create this replica's partial signature.
        signature = self.crypto.sign(
            self.id,
            statement
        )

        vote = ResultVote(
            sender=self.id,
            client_id=command.client_id,
            request_id=command.request_id,
            node_id=certified_node_id,
            result=result,
            commit_qc=commit_qc,
            partial_signature=signature
        )

        # Route the result vote to the leader of the committed view.
        # Do not use get_leader() without a view here.
        leader = self.get_leader(commit_qc.viewNumber)

        self.log(
            f"Sending signed result for request {request_key} "
            f"to view {commit_qc.viewNumber} leader {leader}"
        )

        if leader == self.id:
            # The leader's own signature counts as a vote too.
            self.handle_result_vote(vote)
        else:
            self.send(leader, vote)

    def is_request_in_committed_chain(self, request_key, commit_qc):
        """
        Check whether a client request appears in the ancestry
        certified by the supplied COMMIT QC.

        This prevents a result vote from being accepted for a
        request that is not part of the committed chain.
        """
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
        """
        Process a signed execution result received from a replica.

        Result votes belong to the view certified by their COMMIT QC.
        They may arrive after the receiving replica has advanced to
        a newer view.

        Therefore, this method determines the expected leader from
        vote.commit_qc.viewNumber instead of self.viewNumber.

        A vote is accepted only if:
        - This replica was the leader of the committed view.
        - The COMMIT QC is valid.
        - The sender is a known replica.
        - The request appears in the committed chain.
        - The node ID matches the COMMIT QC's node.
        - The sender's partial signature is valid.

        Votes are grouped by exact result statement so that
        conflicting results cannot be combined into one ResultQC.
        """

        # Basic checks before accessing fields in the certificate.
        if vote.commit_qc is None:
            self.log("Rejected result vote: missing COMMIT QC")
            return

        committed_view = vote.commit_qc.viewNumber

        # IMPORTANT: check the leader of the committed view.
        # The current view may already be higher.
        expected_leader = self.get_leader(committed_view)

        if expected_leader != self.id:
            self.log(
                f"Ignoring RESULT: replica {self.id} is not "
                f"the leader of committed view {committed_view}"
            )
            return

        request_key = (
            vote.client_id,
            vote.request_id
        )

        # Do not create or send the same result certificate twice.
        if request_key in self.resultQCs:
            self.log(
                f"Result already certified for {request_key}"
            )
            return

        # Only accept messages from known replicas.
        if not (0 <= vote.sender < self.config.n):
            self.log("Rejected result vote: unknown sender")
            return

        qc = vote.commit_qc

        # Validate the COMMIT QC.
        if not self.is_valid_qc(
            vote.commit_qc,
            "COMMIT",
            committed_view
        ):
            self.log("Rejected result vote: invalid COMMIT QC")
            return

        # The result vote must reference the node certified by its QC.
        if vote.node_id != vote.commit_qc.node.id:
            self.log("Rejected result vote: wrong certified node")
            return

        # Check that the request really exists in the committed chain.
        if not self.is_request_in_committed_chain(
            request_key,
            vote.commit_qc
        ):
            self.log(
                "Rejected result vote: request is not committed"
            )
            return

        # Reconstruct the statement and verify the sender's signature.
        statement = vote.get_tuple_string()

        if not self.crypto.verify_partial(
            vote.sender,
            statement,
            vote.partialSig
        ):
            self.log("Rejected result vote: invalid signature")
            return

        # Create the request's vote collection if necessary.
        if request_key not in self.resultVotes:
            self.resultVotes[request_key] = {}

        request_vote_groups = self.resultVotes[request_key]

        # Each distinct result statement gets its own vote collection.
        if statement not in request_vote_groups:
            request_vote_groups[statement] = {}

        votes = request_vote_groups[statement]

        # A replica can contribute at most one vote to this statement.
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

        # Create a certificate once a quorum agrees on the statement.
        if len(votes) >= self.config.quorum_size:
            self.finish_result_phase(
                request_key,
                statement
            )

    def finish_result_phase(self, request_key, statement):
        """
        Create a ResultQC after collecting a quorum of matching votes.

        The leader:
        1. Retrieves all votes for the matching statement.
        2. Collects their individual signatures.
        3. Combines the signatures.
        4. Creates a ResultQC.
        5. Sends the certified result to the client.
        """
        # Prevent duplicate ResultQC creation.
        if request_key in self.resultQCs:
            return

        votes = self.resultVotes[request_key][statement]

        if len(votes) < self.config.quorum_size:
            return

        # All votes in this group attest to the same statement.
        first_vote = next(iter(votes.values()))

        # Extract the individual signatures.
        signatures = {
            sender: vote.partialSig
            for sender, vote in votes.items()
        }

        # Combine the signatures into an aggregate signature.
        aggregate = self.crypto.combine(
            statement,
            signatures
        )

        # Construct the result certificate.
        result_qc = ResultQC(
            client_id=first_vote.client_id,
            request_id=first_vote.request_id,
            node_id=first_vote.node_id,
            result=first_vote.result,
            commit_qc=first_vote.commit_qc,
            signatures=signatures,
            aggregate_signature=aggregate
        )

        self.resultQCs[request_key] = result_qc

        self.log(
            f"Created Result QC for request {request_key}"
        )

        self.send_result_to_client(result_qc)

    def send_result_to_client(self, result_qc):
        """
        Send the certified execution result to the client.

        The client should verify:
        - The ResultQC's aggregate signature.
        - The individual signers and quorum size.
        - The COMMIT QC included in the ResultQC.
        - The client ID and request ID match its outstanding request.
        """
        self.log(
            f"Sending result to client {result_qc.client_id}: "
            f"{result_qc.result}"
        )

        self.network.send_to_client(
            sender=self.id,
            client_id=result_qc.client_id,
            result_qc=result_qc
        )

    # ---------------------------------------------------------
    # NEW_VIEW phase
    # ---------------------------------------------------------

    def start_new_view(self):
        """
        Advance to the next view and send a NEW_VIEW message.

        The NEW_VIEW message carries the replica's latest prepareQC.

        It is constructed before incrementing viewNumber because
        its view number refers to the view being left.
        """
        old_view = self.viewNumber
        new_view = old_view + 1

        # Construct NEW_VIEW while still in the old view.
        message = self.utils.Msg(
            "NEW_VIEW",
            None,
            self.prepareQC
        )

        next_leader = self.get_leader(new_view)

        # Advance to the next view.
        self.viewNumber = new_view

        self.log(f"Entering view {new_view}")

        # Reset state that belongs only to the previous view.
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

        # Result votes and ResultQCs are deliberately NOT reset here.
        # They belong to the view certified by their COMMIT QC and
        # may still be arriving after this replica changes views.

        self.log(
            f"Sending NEW_VIEW to next leader {next_leader}"
        )

        self.send(next_leader, message)

    def on_timeout(self):
        """
        Handle a view timeout.

        In a real implementation, this method should be called
        by the replica's timeout mechanism.

        The replica advances to the next view and sends NEW_VIEW.
        """
        self.log("View timeout")

        self.start_new_view()

    def handle_new_view(self, message):
        """
        Handle a NEW_VIEW message received by the current leader.

        The leader:
        - Checks that it is the leader of the current view.
        - Checks that the message refers to the previous view.
        - Validates the sender and its QC.
        - Counts each sender only once.
        - Starts PREPARE after receiving a quorum of messages.
        """
        self.log(
            f"Received NEW_VIEW from replica {message.sender}"
        )

        if self.get_leader() != self.id:
            self.log(
                "Ignoring NEW_VIEW: this replica is not leader"
            )
            return

        # NEW_VIEW messages refer to the view being left.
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

        # Only count known replica IDs.
        if not (0 <= message.sender < self.config.n):
            self.log(
                f"Rejected NEW_VIEW: unknown sender {message.sender}"
            )
            return

        # Do not count the same replica twice.
        if message.sender in self.newViewMessages:
            self.log(
                f"Ignoring duplicate NEW_VIEW {message.sender}"
            )
            return

        self.newViewMessages[message.sender] = message

        self.log(
            f"Collected NEW_VIEW messages: "
            f"{len(self.newViewMessages)}/{self.config.quorum_size}"
        )

        if len(self.newViewMessages) >= self.config.quorum_size:
            self.run_prepare_as_leader()
