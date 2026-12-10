"""
    Data model for quorum signatures
    Just contains the message and a dictionary of signatures
"""

class QC:
    """
    Quorum Certificate over:

        <type, viewNumber, node>

    signatures:
        Dictionary {replica_id: partial_signature}
    """
    def __init__(
        self,
        phase,
        view_number,
        node,
        signatures,
        aggregate_signature=None
    ):

        if not isinstance(signatures, dict):
            raise ValueError("signatures must be a dictionary")

        self.type = phase
        self.viewNumber = view_number
        self.node = node

        # {replica_id: partial_signature}
        self.signatures = signatures

        # Result of crypto.combine()
        self.aggregate_signature = aggregate_signature

    def get_signature(self, replica_id):
        # Return signature or None if not present
        return self.signatures.get(replica_id)

    def get_tuple_string(self):
        # Return canonical string for signing
        return (
            f"{self.type}_"
            f"{self.viewNumber}_"
            f"{self.node.id}"
        )

    def has_quorum(self, quorum_size):
        return len(self.signatures) >= quorum_size

    def __repr__(self):

        return (
            f"QC(type={self.type}, "
            f"view={self.viewNumber}, "
            f"node={self.node.id[:8]}, "
            f"signatures={len(self.signatures)})"
        )
