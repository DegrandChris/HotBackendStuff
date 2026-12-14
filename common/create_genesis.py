"""
    Creates genesis node (=root of tree, first state)
"""
from .Node import Node
from .QC import QC


def create_genesis(node_id="GENESIS"):
    genesis = Node(
        command=None,
        parent=None,
        node_id=node_id
    )

    genesis_qc = QC(
        phase="GENESIS",
        view_number=0,
        node=genesis,
        signatures={}
    )

    return genesis, genesis_qc
