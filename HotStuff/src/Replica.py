
from .HotStuffUtils import HotStuffUtils
from .BlockTree import BlockTree


class Replica:
    """
    Basic HotStuff replica.

    Assumptions:
    - Node has: id, parent, command, extends(parent).
    - Config has: get_leader(view), quorum_size, n.
    - HotStuffUtils has: Msg, voteMsg, buildQC, matchingMsg,
      matchingQC, safeNode, createLeaf.
    - Network has: send(sender, receiver, message) and
      broadcast(sender, message).
    """

    def __init__(
        self,
        replica_id,
        config,
        network,
        crypto,
        genesis,
        genesis_qc,
        logging=False
    ):
        self.id = replica_id

        # Shared infrastructure
        self.config = config
        self.network = network
        self.crypto = crypto

        # Local block tree
        self.tree = BlockTree(genesis)

        # Initial state
        self.viewNumber = 1
        self.prepareQC = genesis_qc
        self.lockedQC = genesis_qc

        # Last executed block
        self.lastExecuted = genesis
        self.executedCommands = []
        self.executedRequests = set()

        self.utils = HotStuffUtils(self)

        # Logging
        self.logging = logging

        # Communication
        self.message_queue = []

        # Client commands waiting to be proposed
        self.pendingCommands = []

        # Current proposal and highest QC
        self.currentProposal = None
        self.currentHighQC = None

        # NEW_VIEW tracking
        self.newViewMessages = {}

        # PREPARE tracking
        self.prepareVotes = {}
        self.hasVotedPrepare = set()
        self.preparePhaseFinished = False

        # PRECOMMIT tracking
        self.precommitVotes = {}
        self.precommitQC = None
        self.hasVotedPrecommit = set()
        self.precommitPhaseFinished = False

        # COMMIT tracking
        self.commitVotes = {}
        self.commitQC = None
        self.hasVotedCommit = set()
        self.commitPhaseFinished = False

        # Prevent duplicate execution and view advancement
        self.completedViews = set()

    # ---------------------------------
    # Logging
    # ---------------------------------

    def log(self, message):
        if self.logging:
            print(f"[Replica {self.id} | View {self.viewNumber}] {message}")

    # ---------------------------------
    # Communication
    # ---------------------------------

    def send(self, receiver, message):
        self.network.send(
            sender=self.id,
            receiver=receiver,
            message=message
        )

    def broadcast(self, message):
        self.network.broadcast(
            sender=self.id,
            message=message
        )

    def receive_message(self, message):
        self.message_queue.append(message)

    def process_messages(self):
        while self.message_queue:
            message = self.message_queue.pop(0)
            self.handle_message(message)

    # ---------------------------------
    # Leader selection
    # ---------------------------------

    def get_leader(self, view=None):
        if view is None:
            view = self.viewNumber

        return self.config.get_leader(view)

    # ---------------------------------
    # General helpers
    # ---------------------------------

    def same_node(self, node_a, node_b):
        if node_a is None or node_b is None:
            return False

        return node_a.id == node_b.id
    

    def is_valid_qc(self, qc, expected_type, view=None):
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
        if qc is None:
            return False

        # The genesis QC is trusted as the initial certificate.
        if qc.type == "GENESIS":
            return self.same_node(
                qc.node,
                self.tree.genesis
            )

        return self.is_valid_qc(qc, "PREPARE")

    def is_valid_precommit_qc(self, qc, view=None):
        return self.is_valid_qc(
            qc,
            "PRECOMMIT",
            view
        )

    def is_valid_commit_qc(self, qc, view=None):
        return self.is_valid_qc(
            qc,
            "COMMIT",
            view
        )

    # ---------------------------------
    # Message processing
    # ---------------------------------

    def handle_message(self, message):
        self.log(
            f"Processing {message.type} from replica "
            f"{message.sender}"
        )

        if message.type == "NEW_VIEW":
            self.handle_new_view(message)

        elif message.type == "PREPARE":
            # Message from other replica to leader
            if message.partialSig is not None:
                self.handle_prepare_vote(message)
            else:
                # Message from the leader
                self.handle_prepare(message)

        elif message.type == "PRECOMMIT":
            # Message from other replica to leader
            if message.partialSig is not None:
                self.handle_precommit_vote(message)
            else:
                # Message from the leader
                self.handle_precommit(message)

        elif message.type == "COMMIT":
            # Message from other replica to leader
            if message.partialSig is not None:
                self.handle_commit_vote(message)
            else:
                # Message from the leader
                self.handle_commit(message)

        elif message.type == "DECIDE":
            self.handle_decide(message)

        else:
            self.log(f"Ignoring unknown message type: {message.type}")

    # ---------------------------------
    # Client Requests
    # ---------------------------------

    def handle_client_message(self, command):
        """
        Add a client command to the queue.

        The leader takes the next command when it creates a proposal.
        """
        self.pendingCommands.append(command)
        self.log(f"Received client command: {command}")

        # Propose a command once we get one
        if self.get_leader() == self.id:
            self.run_prepare_as_leader()

    def get_next_command(self):
        """
        Return the next command to propose.

        If there are no client commands, return None.
        """
        if not self.pendingCommands:
            return None

        return self.pendingCommands.pop(0)

    # ---------------------------------
    # PREPARE Phase
    # ---------------------------------

    def run_prepare_as_leader(self):
        if self.get_leader() != self.id:
            return

        if self.currentProposal is not None:
            return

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

        # Get next command that hasn't been executed yet.
        command = None

        while self.pendingCommands:
            candidate = self.get_next_command()

            request_key = candidate.get_request_key()

            if request_key in self.executedRequests:
                self.log(f"Command already executed: {candidate}")
                continue

            command = candidate
            break


        self.log(f"Preparing command {command}")

        # Do nothing if no command is available
        # Once a Client request arrives, handle_client_message()
        # will call this function again
        if command is None:
            self.log("No client command available. Waiting.")
            return

        # Add node to tree if not present 
        if not self.tree.contains(highQC.node):
            self.tree.add_subtree(highQC.node)

        proposal = self.utils.createLeaf(
            highQC.node,
            command
        )

        self.currentProposal = proposal

        self.log(f"Created proposal: {proposal.id}")

        prepare_message = self.utils.Msg(
            "PREPARE",
            proposal,
            highQC
        )

        self.log("Broadcasting PREPARE")
        self.broadcast(prepare_message)

    def handle_prepare(self, message):
        self.log("Handling PREPARE proposal")

        # Check message type and view.
        if not self.utils.matchingMsg(
            message,
            "PREPARE",
            self.viewNumber
        ):
            self.log("Rejected PREPARE: incorrect type or view")
            return

        # Only accept proposals from the current leader.
        leader = self.get_leader()

        if message.sender != leader:
            self.log("Rejected PREPARE: sender is not leader")
            return

        # Check proposal and justification.
        if message.node is None or message.justify is None:
            self.log("Rejected PREPARE: missing node or QC")
            return

        # Validate the justification.
        if not self.is_valid_prepare_qc(message.justify):
            self.log("Rejected PREPARE: invalid justification QC")
            return

        # The proposal must extend the justified node.
        if not message.node.extends(message.justify.node):
            self.log("Rejected PREPARE: proposal does not extend QC node")
            return

        # Check the HotStuff safety rule.
        if not self.utils.safeNode(
            message.node,
            message.justify
        ):
            self.log("Rejected PREPARE: safeNode returned False")
            return

        # Do not vote twice in the same view.
        if self.viewNumber in self.hasVotedPrepare:
            self.log("Already voted PREPARE in this view")
            return

       
        #  Store the proposal locally.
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
        self.log("Handling PREPARE vote")

        # Only the leader collects votes.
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

        # Count each sender only once.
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

        # Start PRECOMMIT by broadcasting the PREPARE QC.
        message = self.utils.Msg(
            "PRECOMMIT",
            None,
            prepareQC
        )

        self.log("Broadcasting PRECOMMIT")
        self.broadcast(message)

    # ---------------------------------
    # PRECOMMIT Phase
    # ---------------------------------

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

        # PRECOMMIT must contain a PREPARE QC.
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

        # Update our highest prepare QC.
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

        # Start COMMIT by broadcasting the PRECOMMIT QC.
        message = self.utils.Msg(
            "COMMIT",
            None,
            self.precommitQC
        )

        self.log("Broadcasting COMMIT")
        self.broadcast(message)

    # ---------------------------------
    # COMMIT Phase
    # ---------------------------------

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

        # COMMIT must contain a PRECOMMIT QC.
        qc = message.justify

        if not self.utils.matchingQC(
            qc,
            "PRECOMMIT",
            self.viewNumber
        ):
            self.log("Rejected COMMIT: incorrect PRECOMMIT QC")
            return

        if not self.is_valid_precommit_qc(
            qc,
            self.viewNumber
        ):
            self.log("Rejected COMMIT: invalid PRECOMMIT QC")
            return

        if self.viewNumber in self.hasVotedCommit:
            self.log("Already voted COMMIT in this view")
            return

        # The PRECOMMIT QC certifies the node we are committing.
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
        self.log("Handling COMMIT vote")

        if self.get_leader() != self.id:
            return

        if self.commitPhaseFinished:
            self.log("COMMIT phase already finished")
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

        # DECIDE carries the COMMIT QC.
        message = self.utils.Msg(
            "DECIDE",
            None,
            self.commitQC
        )

        self.log("Broadcasting DECIDE")
        self.broadcast(message)

    # ---------------------------------
    # DECIDE Phase
    # ---------------------------------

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

        # DECIDE must contain a COMMIT QC.
        qc = message.justify

        if not self.utils.matchingQC(
            qc,
            "COMMIT",
            self.viewNumber
        ):
            self.log("Rejected DECIDE: incorrect COMMIT QC")
            return

        if not self.is_valid_commit_qc(
            qc,
            self.viewNumber
        ):
            self.log("Rejected DECIDE: invalid COMMIT QC")
            return

        if self.viewNumber in self.completedViews:
            self.log("This view has already been decided")
            return

        self.completedViews.add(self.viewNumber)

        # The committed node is the node certified by the COMMIT QC.
        self.log(f"Deciding node: {qc.node.id}")

        self.execute_through(qc.node)

        self.log("DECIDE completed")

        # Move to the next view and announce our latest prepare QC.
        self.start_new_view()

    def execute_through(self, target_node):
        """
        Execute commands from the block after lastExecuted through
        target_node, in ancestor-first order.

        This assumes each Node has a parent and command attribute.
        """

        if self.same_node(target_node, self.lastExecuted):
            return

        nodes_to_execute = []
        current = target_node

        # Walk backwards until we reach the last executed node.
        while (
            current is not None
            and not self.same_node(current, self.lastExecuted)
        ):
            nodes_to_execute.append(current)
            current = getattr(current, "parent", None)

        # We reached the last executed node.
        if current is None:
            self.log("Cannot execute: target node does not extend the last executed node")
            return

        # Execute in forward order.
        nodes_to_execute.reverse()

        for node in nodes_to_execute:
            command = node.command

            if command is not None:
                self.execute_command(command)
            else:
                self.log("Trying to execute empty command")

            self.lastExecuted = node


    def execute_command(self, command):

        request_key = command.get_request_key()

        # Prevent executing the same client request twice.
        if request_key in self.executedRequests:
            self.log(f"Skipping duplicate request: {request_key}")
            return

        self.executedRequests.add(request_key)

        self.executedCommands.append(command)

        self.log(f"Executed command: {command}")


    # ---------------------------------
    # NEW_VIEW Phase
    # ---------------------------------

    def start_new_view(self):
        """
        Advance to the next view and send NEW_VIEW to its leader.

        The NEW_VIEW message carries the view number we are leaving.
        """

        old_view = self.viewNumber
        new_view = old_view + 1

        # Create the message before incrementing, so its viewNumber refers to the previous view.
        message = self.utils.Msg(
            "NEW_VIEW",
            None,
            self.prepareQC
        )

        next_leader = self.get_leader(new_view)

        self.viewNumber = new_view

        self.log(f"Entering view {new_view}")

        # Reset per-view message and vote tracking.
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

        self.log(
            f"Sending NEW_VIEW to next leader {next_leader}"
        )

        self.send(next_leader, message)

    def on_timeout(self):
        """
        Call this when the replica's view timer expires.

        In a real implementation, this should be triggered by
        your timer or timeout mechanism.
        """
        self.log("View timeout")

        self.start_new_view()

    def handle_new_view(self, message):
        self.log(
            f"Received NEW_VIEW from replica {message.sender}"
        )

        # Only the leader of the current view collects NEW_VIEW.
        if self.get_leader() != self.id:
            self.log("Ignoring NEW_VIEW: this replica is not leader")
            return

        # NEW_VIEW messages refer to the previous view.
        if message.viewNumber != self.viewNumber - 1:
            self.log(f"Rejected NEW_VIEW: incorrect view number {message.viewNumber}")
            return

        if message.justify is None:
            self.log("Rejected NEW_VIEW: missing QC")
            return

        if not self.is_valid_prepare_qc(message.justify):
            self.log("Rejected NEW_VIEW: invalid QC")
            return

        # Only count known replica IDs.
        if not (0 <= message.sender < self.config.n):
            self.log(f"Rejected NEW_VIEW: unknown sender {message.sender}")
            return

        # Do not count the same replica twice.
        if message.sender in self.newViewMessages:
            self.log(f"Ignoring duplicate NEW_VIEW {message.sender}")
            return

        self.newViewMessages[message.sender] = message

        self.log(
            f"Collected NEW_VIEW messages: {len(self.newViewMessages)}/{self.config.quorum_size}"
        )

        if len(self.newViewMessages) >= self.config.quorum_size:
            self.run_prepare_as_leader()
