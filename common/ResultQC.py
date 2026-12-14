"""
Certificate that a quorum of replicas reported the same result.
"""

from .ResultVote import _canonical, _certificate_string, result_statement


class ResultQC:
    """
    Quorum-certified execution result.

    The certificate can optionally contain another certificate.  The
    final A result uses this to bind the B execution result, so the
    client can verify both groups from one message.
    """

    def __init__(
        self,
        client_id,
        request_id,
        node_id,
        result,
        commit_qc,
        signatures,
        aggregate_signature,
        group=None,
        stage=None,
        nested_qc=None
    ):
        if not isinstance(signatures, dict):
            raise ValueError("signatures must be a dictionary")

        self.client_id = client_id
        self.request_id = request_id
        self.node_id = node_id
        self.result = result
        self.commit_qc = commit_qc
        self.signatures = signatures
        self.aggregate_signature = aggregate_signature
        self.group = group
        self.stage = stage
        self.nested_qc = nested_qc

    def get_request_key(self):
        return (self.client_id, self.request_id)

    def get_statement(self):
        return result_statement(
            self.client_id,
            self.request_id,
            self.node_id,
            self.result,
            self.commit_qc,
            group=self.group,
            stage=self.stage,
            nested_qc=self.nested_qc
        )

    def get_tuple_string(self):
        """
        Canonical certificate representation.

        This includes the signer identities and aggregate signature, so
        embedding this certificate in a larger signed statement binds
        the exact certificate rather than just its result.
        """
        signers = ",".join(
            str(signer)
            for signer in sorted(self.signatures.keys())
        )

        return "|".join((
            "type: RESULT_QC",
            f"group: {self.group or ''}",
            f"stage: {self.stage or ''}",
            f"client_id: {self.client_id}",
            f"request_id: {self.request_id}",
            f"node_id: {self.node_id}",
            f"result: {_canonical(self.result)}",
            f"commit_qc: {_certificate_string(self.commit_qc)}",
            f"nested_qc: {_certificate_string(self.nested_qc)}",
            f"signers: {signers}",
            f"aggregate: {self.aggregate_signature}",
        ))

    def has_quorum(self, quorum_size):
        return len(self.signatures) >= quorum_size

    def __repr__(self):
        return (
            f"ResultQC(group={self.group}, stage={self.stage}, "
            f"client={self.client_id}, request={self.request_id}, "
            f"result={self.result!r}, "
            f"signatures={len(self.signatures)})"
        )
