class ResultQC:
    """
    Certificate that a quorum of replicas reported the same result.
    """

    def __init__(
        self,
        client_id,
        request_id,
        node_id,
        result,
        commit_qc,
        signatures,
        aggregate_signature
    ):
        self.client_id = client_id
        self.request_id = request_id
        self.node_id = node_id
        self.result = result
        self.commit_qc = commit_qc
        self.signatures = signatures
        self.aggregate_signature = aggregate_signature

