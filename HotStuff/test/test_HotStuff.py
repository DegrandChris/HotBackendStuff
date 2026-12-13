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
from src.Command import Command
from src.Client import Client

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
            genesis_qc=genesis_qc,
            logging=(i==i)
        )
        network.add_replica(replica)
        replicas.append(replica)

        # Give every replica the same initial genesis QC.
        replica.prepareQC = genesis_qc
        replica.lockedQC = genesis_qc

        # All replicas start in view 1.
        replica.viewNumber = 1
        


    return replicas, network, genesis_qc


def run_one_round():
    """
        Creates 4 replicas and runs one complete round of HotStuff
    """
    n = 4
    f = 1


    # Create the network, crypto provider and four replicas.
    replicas, network, genesis_qc = make_test_cluster(n, f)

    dumb_crypto = DumbCryptoProvider()
    client_id = 10
    client = Client(client_id, dumb_crypto)
    network.add_client(client)
    

    leader = replicas[replicas[0].config.get_leader(1)]

    # Send NEW_VIEW messages from all replicas to the view-1 leader.
    for id, replica in enumerate(replicas):
        message = make_new_view_message(
            replica,
            view_number=0,
            qc=genesis_qc
        )
        network.send(replica.id, leader.id, message)

    """
    # Send commands to everyone
    names = ["Alice", "Bob", "Charlotte", "David"]
    for id in range(len(names)):
        command = Command(
            client_id=client_id,
            request_id=id,
            operation=("CONCAT", "Hello", " ", names[id])
        )

        network.send_client_request_to_all(command)

        command2 = Command(
            client_id=client_id,
            request_id=id+8,
            operation=("REVERSE", names[id])
        )
        network.send_client_request_to_all(command2)
     """

    # Test: Set balance to 10, add 2, multiply by 3, add 4
    # Checks if all requests are executed in correct order

    command0 = Command(
        client_id=client_id,
        request_id=0,
        operation=("SET", 10)
    )  
    network.send_client_request_to_all(command0)

    command1 = Command(
        client_id=client_id,
        request_id=1,
        operation=("ADD", 2)
    )  
    network.send_client_request_to_all(command1)

    command2 = Command(
        client_id=client_id,
        request_id=2,
        operation=("MULT", 3)
    )  
    network.send_client_request_to_all(command2)

    command3 = Command(
        client_id=client_id,
        request_id=3,
        operation=("ADD", 4)
    )  
    network.send_client_request_to_all(command3)

    # Process all messages until the network is idle.
    process_all_messages(network, replicas)


    print("Proposal:", leader.currentProposal)
    print("Prepare QC:", leader.prepareQC)
    print("Prepare QC view:", leader.prepareQC.viewNumber)

    print("Precommit QC:", leader.precommitQC)
    print("Commit QC:", leader.commitQC)

    assert leader.prepareQC is not None
    assert leader.precommitQC is None
    assert leader.commitQC is None


if __name__ == "__main__":
    run_one_round()