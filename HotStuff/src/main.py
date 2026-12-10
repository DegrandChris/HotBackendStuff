from .Config import Config
from .Node import Node
from .QC import QC
from .BlockTree import BlockTree
from .Network import Network
from .create_genesis import create_genesis

# System configuration
config = Config(n=4, f=1)

# Genesis
genesis, genesis_qc = create_genesis()

# Local block tree
tree = BlockTree(genesis)

# Initial protocol state (will eventually belong to Replica)
view_number = 1
lockedQC = genesis_qc
prepareQC = genesis_qc