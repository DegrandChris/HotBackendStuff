
from .HotStuffUtils import HotStuffUtils
from .BlockTree import BlockTree
from .QC import QC


class Replica:
    """
        replica_id: int, Identity of the replica
        config: Config, System parameters
        network: Network
        crypto: Cryptoprovider, contains cryptographic functions
        tree: BlockTree, Replica's local block tree
        viewNumber: int, Current View
        prepareQC: QC, Highest prepare QC for which this replica voted pre-commit
        lockedQC: QC, Highest QC for which this replica voted commit
        utils: HotStuffUtilsm Algorithm 1 utilities
        message_queue: list, Buffer with incoming messages
        self.proposals: dict, proposals received or created by this replica
        self.votes: dict, votes collected by the leader.
        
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

        self.utils = HotStuffUtils(self)

        self.message_queue = []

        self.proposals = {}
        self.votes = {}

        # Vote Tracking
        self.newViewMessages = {}  # sender ID -> NEW_VIEW message
        self.prepareVotes = {}     # sender ID -> PREPARE vote

        self.currentProposal = None
        self.currentHighQC = None

        self.hasVotedPrepare = set()

        # Print messages throughout
        self.logging = logging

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


    # ---------------------------------
    # Leader selection
    # ---------------------------------
    
    def get_leader(self, view=None):
        if view is None:
            view = self.viewNumber

        return self.config.get_leader(view)

    # ---------------------------------
    # Message processing
    # ---------------------------------

    def process_messages(self):

        while self.message_queue:

            message = self.message_queue.pop(0)

            self.handle_message(message)


    
    def handle_message(self, message):
        if message.type == "NEW_VIEW":
            self.handle_new_view(message)

        elif message.type == "PREPARE":
            if message.partialSig is not None:
                # This is a replica's vote
                self.handle_prepare_vote(message)
            else:
                # This is the leader's proposal
                self.handle_prepare(message)


    # ---------------------------------
    # Client Requests
    # ---------------------------------
    def handle_client_message(self):
        pass

    def get_next_command(self):
        pass

    # ---------------------------------
    # Prepare Phase
    # ---------------------------------
    def is_valid_prepare_qc(self, qc):
        if qc is None:
            return False

        # Special case for the initial genesis QC
        if qc.type == "GENESIS":
            return qc.node == self.tree.genesis

        if qc.type != "PREPARE":
            return False

        if qc.node is None:
            return False

        if qc.viewNumber <= 0:
            return False

        return self.crypto.verify_qc(
            qc.get_tuple_string(),
            qc.aggregate_signature,
            qc.signatures.keys()
        )


    def run_prepare_as_leader(self):
        if self.get_leader() != self.id:
            return

        # Avoid creating multiple proposals for the same view
        if self.currentProposal is not None:
            return

        if len(self.newViewMessages) < self.config.quorum_size:
            return

        # Find the NEW_VIEW message with the highest QC view
        highQC = max(
            (message.justify for message in self.newViewMessages.values()),
            key=lambda qc: qc.viewNumber
        )

        self.currentHighQC = highQC

        # Obtain a command to propose
        command = self.get_next_command()

        # Create a new leaf extending highQC.node
        proposal = self.utils.createLeaf(
            highQC.node,
            command
        )

        self.currentProposal = proposal

        # Create and broadcast the PREPARE message
        prepare_message = self.utils.Msg(
            "PREPARE",
            proposal,
            highQC
        )

        self.broadcast(prepare_message)


        
    def handle_prepare(self, message):

        # Check message type and view number 
        if not self.utils.matchingMsg(message, "PREPARE", self.viewNumber):
            return

        # Only accept proposals from the current leader
        leader = self.config.get_leader(self.viewNumber)

        if message.sender != leader:
            return

        # Check that proposal and justification exist
        if message.node is None or message.justify is None:
            return

        # The justification must be a PREPARE QC
        if message.justify.type not in ("PREPARE", "GENESIS"):
            return

        # Check that the proposal extends from the justified node
        if not message.node.extends(message.justify.node):
            return

        # Check the HotStuff safety rule
        if not self.utils.safeNode(message.node, message.justify):
            return

        # Do not vote twice in the same view
        if self.viewNumber in self.hasVotedPrepare:
            return

        # Remember that we voted in this view
        self.hasVotedPrepare.add(self.viewNumber)

        # Create our signed PREPARE vote
        vote = self.utils.voteMsg(
            "PREPARE",
            message.node,
            None
        )

        # Send the vote to the leader
        self.send(leader, vote)

        
    def handle_prepare_vote(self, message):

        # Only the leader collects votes
        leader = self.config.get_leader(self.viewNumber)

        if self.id != leader:
            return

        # Check phase and view
        if not self.utils.matchingMsg(message, "PREPARE", self.viewNumber):
            return

        # Check that the vote is for our current proposal
        if self.currentProposal is None:
            return

        if message.node.id != self.currentProposal.id:
            return

        # Do not count duplicate senders
        if message.sender in self.prepareVotes:
            return

        # Verify the partial signature
        tuple_string = message.get_tuple_string()

        valid = self.crypto.verify_partial(
            message.sender,
            tuple_string,
            message.partialSig
        )

        if not valid:
            return

        # Store the vote
        self.prepareVotes[message.sender] = message

        # Check whether we have a quorum
        if len(self.prepareVotes) >= self.config.quorum_size:
            self.finish_prepare_phase()

    
    def finish_prepare_phase(self):

        if len(self.prepareVotes) < self.config.quorum_size:
            return

        # Build the PREPARE QC from the collected votes
        prepareQC = self.utils.buildQC(
            list(self.prepareVotes.values())
        )

        self.prepareQC = prepareQC

        # Prepare the message that starts the PRE-COMMIT phase
        precommit_message = self.utils.Msg(
            "PRECOMMIT",
            None,
            prepareQC
        )

        self.broadcast(precommit_message)

    # ---------------------------------
    # Pre-Commit Phase
    # ---------------------------------



    def handle_precommit(self, message):
        pass

    # Commit phase
    def handle_precommit_votes(self):
        pass

    # ---------------------------------
    # Commit Phase
    # ---------------------------------

    def handle_commit(self, message):
        pass

    # Decide phase
    def handle_commit_votes(self):
        pass

    # ---------------------------------
    # Decide Phase
    # ---------------------------------

    def handle_decide(self, message):
        pass

    # ---------------------------------
    # New-View Phase
    # ---------------------------------

    # View changes
    def start_new_view(self):
        pass
    
    def handle_new_view(self, message):
        if self.logging:
            print(
                f"Replica {self.id}: received NEW_VIEW "
                f"from {message.sender}, view={message.viewNumber}"
            )
        # Only the leader of the current view should collect these
        leader = self.config.get_leader(self.viewNumber)

        if self.id != leader:
            if self.logging:
                print("Handle_new_view: We are not the leader.")
            return

        # NEW_VIEW messages refer to the previous view
        if message.type != "NEW_VIEW":
            if self.logging:
                print(f"Handle_new_view: Wrong message type. Should be NEW_VIEW, is {message.type}")
            return

        # View Number of View change message is from the previous View
        if message.viewNumber != self.viewNumber - 1:
            if self.logging:
                print(f"Handle_new_view: Wrong view number. Should be {self.viewNumber-1}, is {message.viewNumber}")
            return

        # Check if message is signed correctly
        if not self.is_valid_prepare_qc(message.justify):
            if self.logging:
                print("Handle_new_view: Incorrect Justify!")
            return

        # Do not count the same replica twice
        if message.sender in self.newViewMessages:
            if self.logging:
                print(f"Handle_new_view: sender {message.sender} already present")
            return

        qc = message.justify

        if qc is None:
            if self.logging:
                print(f"Handle_new_view: qc is None")
            return

        # Store the message
        self.newViewMessages[message.sender] = message

        if self.logging:

            print(
                f"Leader {self.id}: collected "
                f"{len(self.newViewMessages)} NEW_VIEW messages"
            )

        # Check whether we have enough messages
        if len(self.newViewMessages) >= self.config.quorum_size:
            self.run_prepare_as_leader()


