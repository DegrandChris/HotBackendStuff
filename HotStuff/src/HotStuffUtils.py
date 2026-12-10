"""
    Implements the tool from algorithm 1 in the paper
"""
from .Message import Message
from .Node import Node
from .QC import QC


class HotStuffUtils:
    """
        Each replica has their utils
    """
    def __init__(self, replica):

        self.replica = replica

    def Msg(self, phase, node=None, qc=None):
        return Message(
            phase=phase,
            node=node,
            qc=qc,
            view_number=self.replica.viewNumber,
            sender=self.replica.id
        )


    def voteMsg(self, phase, node, qc=None):

        if node is None:
            raise ValueError("Node is None in voteMsg.")

        # Construct normal message
        message = self.Msg(phase, node, qc)

        # Generate the tuple that must be signed
        tuple_string = message.get_tuple_string()

        # Sign using this replica's identity
        message.partialSig = self.replica.crypto.sign(
            self.replica.id,
            tuple_string
        )

        return message

    
    def createLeaf(self, parent, cmd):

        if not self.replica.tree.contains(parent):
            raise ValueError("Parent is not in the local block tree")

        new_node = Node(
            commands=[cmd],
            parent=parent
        )

        self.replica.tree.add_node(new_node)

        return new_node


    def buildQC(self, votes):
        """
            Create QC based on votes
            We need to make sure that
            - all votes are valid
            - all votes are for the same message
            - there are enough votes
        """
        if len(votes) < self.replica.config.quorum_size:
            raise ValueError("Not enough votes for a QC")

        first = votes[0]

        phase = first.type
        view_number = first.viewNumber
        node = first.node

        signatures = {}

        for vote in votes:

            if not isinstance(vote, Message):
                raise ValueError("Votes must be messages")

            # All votes must certify the same tuple
            if vote.type != phase:
                raise ValueError("Votes have different phases")

            if vote.viewNumber != view_number:
                raise ValueError("Votes have different views")

            if vote.node.id != node.id:
                raise ValueError("Votes concern different nodes")

            # Prevent duplicate votes
            if vote.sender in signatures:
                raise ValueError("Duplicate vote")

            if vote.partialSig is None:
                raise ValueError("Vote has no partial signature")

            tuple_string = vote.get_tuple_string()

            # Verify individual signature
            if not self.replica.crypto.verify_partial(
                vote.sender,
                tuple_string,
                vote.partialSig
            ):
                raise ValueError(
                    f"Invalid signature from {vote.sender}"
                )

            signatures[vote.sender] = vote.partialSig

        if len(signatures) < self.replica.config.quorum_size:
            raise ValueError("Not enough valid votes")

        # Combine signatures
        tuple_string = (
            f"{phase}_{view_number}_{node.id}"
        )

        aggregate = self.replica.crypto.combine(
            tuple_string,
            signatures
        )

        return QC(
            phase=phase,
            view_number=view_number,
            node=node,
            signatures=signatures,
            aggregate_signature=aggregate
        )

    
    def matchingMsg(self, message, phase, view_number):
        if not isinstance(message, Message):
            raise ValueError("message has wrong type")
        
        return (
            message.type == phase
            and message.viewNumber == view_number
        )


    def matchingQC(self, qc, phase, view_number):
        if qc is None:
            return False

        if not isinstance(qc, QC):
            raise ValueError("qc has wrong type")


        return (
            qc.type == phase
            and qc.viewNumber == view_number
        )

    
    def safeNode(self, node, qc):

        locked_qc = self.replica.lockedQC

        if qc is None or locked_qc is None:
            return False

        # Safety rule:
        # The proposed node extends the locked node.
        extends_locked = node.extends(locked_qc.node)

        # Liveness rule:
        # The justification QC is newer than the locked QC.
        higher_qc = (
            qc.viewNumber > locked_qc.viewNumber
        )

        return extends_locked or higher_qc