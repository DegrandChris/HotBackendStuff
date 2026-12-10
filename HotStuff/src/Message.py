"""
    Contains class for a message
"""
from typing import Optional, Literal

from .Node import Node
from .QC import QC


MessageType = Literal[
    "NEW_VIEW",
    "PREPARE",
    "PRE_COMMIT",
    "COMMIT",
    "DECIDE"
]


class Message:
    """
        sender: ID of sender replica
        viewNumber: viewNumber that the message applies to 
        type: Phase that the message is part of
        node: Contains the proposed node
        justify: Optional field, carries qc for the phases
        partialSig: signature for current message
    """
    def __init__(
        self,
        phase: MessageType,
        node: Optional[Node],
        qc: Optional[QC],
        view_number: int,
        sender: int
    ):

        self.sender = sender
        self.viewNumber = view_number
        self.type = phase
        self.node = node
        self.justify = qc

        # Set when the message represents a vote.
        self.partialSig = None

    def get_tuple_string(self):
        # Return canonical string for signing
        return (
            f"{self.type}_"
            f"{self.viewNumber}_"
            f"{self.node.id}"
        )

    def __repr__(self):
        return (
            f"Message(type={self.type}, "
            f"view={self.viewNumber}, "
            f"sender={self.sender})"
        )
