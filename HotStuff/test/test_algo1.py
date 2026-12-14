"""
 AI-written tests for the stuf from algorithm 1 (basically everything that is imported here)
"""
import sys
import os

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))


from src.Config import Config
from src.Command import Command
from src.Node import Node
from src.QC import QC
from src.BlockTree import BlockTree
from src.HotStuffUtils import HotStuffUtils
from src.dumb_crypto import DumbCryptoProvider
from src.Message import Message
from src.create_genesis import create_genesis

import pytest


# ---------------------------------------------------------
# Test setup
# ---------------------------------------------------------

class FakeConfig:
    def __init__(self, n=4, f=1):
        self.n = n
        self.f = f
        self.quorum_size = n - f
        self.replica_ids = list(range(n))


class FakeReplica:
    def __init__(self, replica_id=0, view_number=1):
        self.id = replica_id
        self.viewNumber = view_number

        self.crypto = DumbCryptoProvider()
        self.config = FakeConfig()

        self.genesis = Node(
            command=None,
            parent=None,
            node_id="GENESIS"
        )

        self.tree = BlockTree(self.genesis)

        self.genesis_qc = QC(
            "GENESIS",
            0,
            self.genesis,
            {},
            aggregate_signature=None
        )

        self.prepareQC = self.genesis_qc
        self.lockedQC = self.genesis_qc


@pytest.fixture
def replica():
    return FakeReplica()


@pytest.fixture
def utils(replica):
    return HotStuffUtils(replica)


@pytest.fixture
def crypto(replica):
    return replica.crypto


@pytest.fixture
def genesis(replica):
    return replica.genesis


def make_command(request_id, operation):
    return Command(
        client_id=0,
        request_id=request_id,
        operation=operation
    )


def make_child(replica, parent, node_id):
    node = Node(
        command=make_command(
            request_id=hash(node_id) & 0xFFFF,
            operation=("CONCAT", node_id)
        ),
        parent=parent,
        node_id=node_id
    )
    replica.tree.add_node(node)
    return node


def make_vote(crypto, phase, view, node, sender):
    """
    Construct a correctly signed vote.

    The signed tuple must match the tuple used by HotStuffUtils:
        phase_viewNumber_nodeID
    """
    message = Message(
        phase,
        node,
        None,
        view,
        sender
    )

    tuple_string = f"{phase}_{view}_{node.id}"
    message.partialSig = crypto.sign(sender, tuple_string)

    return message


# ---------------------------------------------------------
# Node tests
# ---------------------------------------------------------

def test_genesis_has_no_parent(genesis):
    assert genesis.parent is None
    assert genesis.id == "GENESIS"


def test_child_extends_parent(replica, genesis):
    child = make_child(replica, genesis, "A")

    assert child.extends(genesis)


def test_grandchild_extends_grandparent(replica, genesis):
    child = make_child(replica, genesis, "A")
    grandchild = make_child(replica, child, "B")

    assert grandchild.extends(child)
    assert grandchild.extends(genesis)


def test_sibling_does_not_extend_other_sibling(replica, genesis):
    child_a = make_child(replica, genesis, "A")
    child_b = make_child(replica, genesis, "B")

    assert not child_a.extends(child_b)
    assert not child_b.extends(child_a)


def test_node_does_not_extend_unrelated_node(replica):
    root_a = Node(command=None, parent=None, node_id="ROOT_A")
    root_b = Node(command=None, parent=None, node_id="ROOT_B")

    assert not root_a.extends(root_b)


# ---------------------------------------------------------
# BlockTree tests
# ---------------------------------------------------------

def test_block_tree_contains_genesis(replica, genesis):
    assert replica.tree.contains(genesis)


def test_block_tree_adds_and_retrieves_node(replica, genesis):
    child = make_child(replica, genesis, "A")

    assert replica.tree.contains(child)
    assert replica.tree.get_node("A") is child


def test_block_tree_rejects_node_with_unknown_parent(replica):
    unknown_parent = Node(command=None, parent=None, node_id="UNKNOWN")
    child = Node(
        command=make_command(1, ("CONCAT", "child")),
        parent=unknown_parent,
        node_id="CHILD"
    )

    with pytest.raises(ValueError):
        replica.tree.add_node(child)


def test_block_tree_returns_none_for_unknown_id(replica):
    assert replica.tree.get_node("DOES_NOT_EXIST") is None


def test_block_tree_extends_checks_ancestry(replica, genesis):
    child = make_child(replica, genesis, "A")

    assert replica.tree.extends(child, genesis)
    assert not replica.tree.extends(genesis, child)


# ---------------------------------------------------------
# Dummy cryptography tests
# ---------------------------------------------------------

def test_sign_and_verify_partial_signature(crypto):
    message = "PREPARE_1_BLOCK_A"
    signature = crypto.sign(0, message)

    assert crypto.verify_partial(0, message, signature)


def test_partial_signature_fails_for_wrong_replica(crypto):
    message = "PREPARE_1_BLOCK_A"
    signature = crypto.sign(0, message)

    assert not crypto.verify_partial(1, message, signature)


def test_partial_signature_fails_for_wrong_message(crypto):
    signature = crypto.sign(0, "PREPARE_1_BLOCK_A")

    assert not crypto.verify_partial(
        0,
        "PREPARE_2_BLOCK_A",
        signature
    )


def test_combine_signatures_and_verify_qc(crypto):
    message = "PREPARE_1_BLOCK_A"

    signatures = {
        0: crypto.sign(0, message),
        1: crypto.sign(1, message),
        2: crypto.sign(2, message),
    }

    aggregate = crypto.combine(message, signatures)

    assert crypto.verify_qc(
        message,
        aggregate,
        signatures.keys()
    )


def test_combine_rejects_invalid_partial_signature(crypto):
    message = "PREPARE_1_BLOCK_A"

    signatures = {
        0: crypto.sign(0, message),
        1: "not-a-valid-signature",
        2: crypto.sign(2, message),
    }

    with pytest.raises(ValueError):
        crypto.combine(message, signatures)


def test_qc_verification_fails_with_wrong_signers(crypto):
    message = "PREPARE_1_BLOCK_A"

    signatures = {
        0: crypto.sign(0, message),
        1: crypto.sign(1, message),
        2: crypto.sign(2, message),
    }

    aggregate = crypto.combine(message, signatures)

    assert not crypto.verify_qc(
        message,
        aggregate,
        [0, 1, 3]
    )


# ---------------------------------------------------------
# Message matching tests
# ---------------------------------------------------------

def test_matching_message_accepts_correct_phase_and_view(utils, genesis):
    message = Message("PREPARE", genesis, None, 1, 0)

    assert utils.matchingMsg(message, "PREPARE", 1)


def test_matching_message_rejects_wrong_phase(utils, genesis):
    message = Message("PREPARE", genesis, None, 1, 0)

    assert not utils.matchingMsg(message, "COMMIT", 1)


def test_matching_message_rejects_wrong_view(utils, genesis):
    message = Message("PREPARE", genesis, None, 1, 0)

    assert not utils.matchingMsg(message, "PREPARE", 2)


def test_matching_qc_accepts_correct_phase_and_view(utils, genesis):
    qc = QC("PREPARE", 1, genesis, {})

    assert utils.matchingQC(qc, "PREPARE", 1)


def test_matching_qc_rejects_wrong_phase(utils, genesis):
    qc = QC("PREPARE", 1, genesis, {})

    assert not utils.matchingQC(qc, "COMMIT", 1)


def test_matching_qc_rejects_wrong_view(utils, genesis):
    qc = QC("PREPARE", 1, genesis, {})

    assert not utils.matchingQC(qc, "PREPARE", 2)


def test_matching_qc_handles_none(utils):
    assert not utils.matchingQC(None, "PREPARE", 1)


# ---------------------------------------------------------
# createLeaf tests
# ---------------------------------------------------------

def test_create_leaf_creates_child(utils, replica, genesis):
    command = make_command(1, ("CONCAT", "hello"))
    child = utils.createLeaf(genesis, command)

    assert child.parent is genesis
    assert child.command == command
    assert replica.tree.contains(child)


def test_create_leaf_preserves_parent(utils, replica, genesis):
    first = make_command(1, ("CONCAT", "first"))
    second = make_command(2, ("CONCAT", "second"))
    child = utils.createLeaf(genesis, first)
    grandchild = utils.createLeaf(child, second)

    assert grandchild.parent is child
    assert grandchild.extends(genesis)


# ---------------------------------------------------------
# voteMsg tests
# ---------------------------------------------------------

def test_vote_message_contains_valid_signature(
    utils,
    crypto,
    genesis,
    replica
):
    message = utils.voteMsg("PREPARE", genesis)

    expected_tuple = (
        f"PREPARE_{replica.viewNumber}_{genesis.id}"
    )

    assert message.type == "PREPARE"
    assert message.node is genesis
    assert message.viewNumber == replica.viewNumber
    assert message.sender == replica.id

    assert crypto.verify_partial(
        replica.id,
        expected_tuple,
        message.partialSig
    )


# ---------------------------------------------------------
# buildQC tests
# ---------------------------------------------------------

def test_build_qc_from_quorum_of_votes(
    utils,
    crypto,
    genesis
):
    votes = [
        make_vote(crypto, "PREPARE", 1, genesis, 0),
        make_vote(crypto, "PREPARE", 1, genesis, 1),
        make_vote(crypto, "PREPARE", 1, genesis, 2),
    ]

    qc = utils.buildQC(votes)

    assert qc.type == "PREPARE"
    assert qc.viewNumber == 1
    assert qc.node is genesis
    assert len(qc.signatures) == 3
    assert qc.aggregate_signature is not None


def test_build_qc_rejects_insufficient_votes(
    utils,
    crypto,
    genesis
):
    votes = [
        make_vote(crypto, "PREPARE", 1, genesis, 0),
        make_vote(crypto, "PREPARE", 1, genesis, 1),
    ]

    with pytest.raises(ValueError):
        utils.buildQC(votes)


def test_build_qc_rejects_duplicate_sender(
    utils,
    crypto,
    genesis
):
    votes = [
        make_vote(crypto, "PREPARE", 1, genesis, 0),
        make_vote(crypto, "PREPARE", 1, genesis, 0),
        make_vote(crypto, "PREPARE", 1, genesis, 2),
    ]

    with pytest.raises(ValueError):
        utils.buildQC(votes)


def test_build_qc_rejects_mixed_phases(
    utils,
    crypto,
    genesis
):
    votes = [
        make_vote(crypto, "PREPARE", 1, genesis, 0),
        make_vote(crypto, "COMMIT", 1, genesis, 1),
        make_vote(crypto, "PREPARE", 1, genesis, 2),
    ]

    with pytest.raises(ValueError):
        utils.buildQC(votes)


def test_build_qc_rejects_mixed_views(
    utils,
    crypto,
    genesis
):
    votes = [
        make_vote(crypto, "PREPARE", 1, genesis, 0),
        make_vote(crypto, "PREPARE", 2, genesis, 1),
        make_vote(crypto, "PREPARE", 1, genesis, 2),
    ]

    with pytest.raises(ValueError):
        utils.buildQC(votes)


def test_build_qc_rejects_different_nodes(
    utils,
    crypto,
    replica,
    genesis
):
    other_node = make_child(replica, genesis, "OTHER")

    votes = [
        make_vote(crypto, "PREPARE", 1, genesis, 0),
        make_vote(crypto, "PREPARE", 1, other_node, 1),
        make_vote(crypto, "PREPARE", 1, genesis, 2),
    ]

    with pytest.raises(ValueError):
        utils.buildQC(votes)


def test_build_qc_rejects_invalid_signature(
    utils,
    crypto,
    genesis
):
    votes = [
        make_vote(crypto, "PREPARE", 1, genesis, 0),
        make_vote(crypto, "PREPARE", 1, genesis, 1),
        make_vote(crypto, "PREPARE", 1, genesis, 2),
    ]

    votes[1].partialSig = "tampered-signature"

    with pytest.raises(ValueError):
        utils.buildQC(votes)


def test_build_qc_rejects_empty_vote_list(utils):
    with pytest.raises(ValueError):
        utils.buildQC([])


# ---------------------------------------------------------
# safeNode tests
# ---------------------------------------------------------

def test_safe_node_accepts_extension_of_locked_node(
    utils,
    replica,
    genesis
):
    locked_node = make_child(replica, genesis, "LOCKED")

    replica.lockedQC = QC(
        "PREPARE",
        2,
        locked_node,
        {}
    )

    descendant = make_child(replica, locked_node, "DESCENDANT")

    justify = QC("PREPARE", 1, genesis, {})

    assert utils.safeNode(descendant, justify)


def test_safe_node_rejects_non_extension_with_old_qc(
    utils,
    replica,
    genesis
):
    locked_node = make_child(replica, genesis, "LOCKED")
    conflicting_node = make_child(replica, genesis, "CONFLICTING")

    replica.lockedQC = QC(
        "PREPARE",
        2,
        locked_node,
        {}
    )

    old_justify = QC("PREPARE", 1, genesis, {})

    assert not utils.safeNode(conflicting_node, old_justify)


def test_safe_node_accepts_non_extension_with_higher_qc(
    utils,
    replica,
    genesis
):
    locked_node = make_child(replica, genesis, "LOCKED")
    conflicting_node = make_child(replica, genesis, "CONFLICTING")

    replica.lockedQC = QC(
        "PREPARE",
        2,
        locked_node,
        {}
    )

    newer_justify = QC(
        "PREPARE",
        3,
        genesis,
        {}
    )

    assert utils.safeNode(conflicting_node, newer_justify)


def test_safe_node_rejects_non_extension_with_equal_view_qc(
    utils,
    replica,
    genesis
):
    locked_node = make_child(replica, genesis, "LOCKED")
    conflicting_node = make_child(replica, genesis, "CONFLICTING")

    replica.lockedQC = QC(
        "PREPARE",
        2,
        locked_node,
        {}
    )

    equal_view_justify = QC(
        "PREPARE",
        2,
        genesis,
        {}
    )

    assert not utils.safeNode(conflicting_node, equal_view_justify)
