import sys
import os

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))


from src.Config import Config
from src.Node import Node
from src.QC import QC
from src.BlockTree import BlockTree
from src.HotStuffUtils import HotStuffUtils
from src.dumb_crypto import DumbCryptoProvider
from src.Message import Message
from src.create_genesis import create_genesis
from src.Network import Network
from src.Replica import Replica

import pytest

def process_all_messages(network, replicas):
    """
    Process queued messages until every replica has
    finished handling the messages currently available.
    """
    while network.has_messages():
        for replica in replicas:
            replica.process_messages()


def make_new_view_message(replica, view_number, qc):
    return Message(
        phase="NEW_VIEW",
        node=None,
        qc=qc,
        view_number=view_number,
        sender=replica.id
    )

def make_test_cluster(n, f):
    """
        Creates n replicas with failure tolerance f
    """
    genesis, genesis_qc = create_genesis()
    crypto = DumbCryptoProvider()
    network = Network()
    config = Config(n, f)

    replicas = []

    for i in range(n):
        replica = Replica(
            replica_id=i,
            config=config,
            network=network,
            crypto=crypto,
            genesis=genesis,
            genesis_qc=genesis_qc
        )
        network.add_replica(replica)
        replicas.append(replica)

        # Give every replica the same initial genesis QC.
        replica.prepareQC = genesis_qc
        replica.lockedQC = genesis_qc

        # All replicas start in view 1.
        replica.viewNumber = 1
        


    return replicas, network, genesis_qc


def test_one_prepare_phase():
    n = 4
    f = 1

    # Create the network, crypto provider and four replicas.
    replicas, network, genesis_qc = make_test_cluster(n, f)

    leader = replicas[replicas[0].config.get_leader(1)]

    # Send NEW_VIEW messages from all replicas to the view-1 leader.
    for replica in replicas:
        message = make_new_view_message(
            replica,
            view_number=0,
            qc=genesis_qc
        )
        network.send(replica.id, leader.id, message)

    # Process all messages until the network is idle.
    process_all_messages(network, replicas)

    # The leader should have created a PREPARE QC.
    assert leader.prepareQC is not None
    assert leader.prepareQC.type == "PREPARE"

    # The QC should refer to the leader's proposal.
    assert leader.prepareQC.node == leader.currentProposal

    # There should be at least n-f distinct votes.
    assert len(leader.prepareVotes) >= n - f

    print("Prepare phase completed successfully!")
    print("Proposal:", leader.currentProposal.id)
    print("Prepare QC view:", leader.prepareQC.viewNumber)

if __name__ == "__main__":
    test_one_prepare_phase()