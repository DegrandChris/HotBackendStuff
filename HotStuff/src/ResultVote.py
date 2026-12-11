
class ResultVote:
    """
    A replica's signed statement about an executed request.
    """

    def __init__(
        self,
        sender,
        client_id,
        request_id,
        node_id,
        result,
        commit_qc,
        partial_signature
    ):
        self.type = "RESULT"
        self.sender = sender
        self.client_id = client_id
        self.request_id = request_id
        self.node_id = node_id
        self.result = result
        self.commit_qc = commit_qc
        self.partialSig = partial_signature

    def get_tuple_string(self):
        return (
            "type: RESULT"
            f"client_id: {self.client_id}"
            f"request_id: {self.request_id}"
            f"node_id: {self.node_id}"
            f"commit_qc: {self.commit_qc.get_tuple_string()}"
        )

def result_statement(
    client_id,
    request_id,
    node_id,
    result,
    commit_qc
):
    """
    Canonical statement that every replica signs.
    Same as ResultVote.get_tuple_string
    """

    import json

    return (
        "type: RESULT"
        f"client_id: {client_id}"
        f"request_id: {request_id}"
        f"node_id: {node_id}"
        f"commit_qc: {commit_qc.get_tuple_string()}"
    )
