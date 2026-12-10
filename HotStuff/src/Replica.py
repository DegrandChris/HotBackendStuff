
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
        genesis_qc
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

        # TODO

        pass


