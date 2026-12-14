"""
Signed statements about executed requests.

The statement is shared by both consensus groups and by the reference
HotStuff implementation.  The result itself is part of the signed
statement: without it, votes for different results would have the same
signature and could be combined into one certificate.
"""

import json


def _canonical(value):
    """Return a deterministic representation of a Python value."""
    if value is None:
        return "null"

    try:
        return json.dumps(
            value,
            sort_keys=True,
            separators=(",", ":"),
            default=str
        )
    except (TypeError, ValueError):
        return repr(value)


def _certificate_string(certificate):
    """Return the canonical string of a QC-like object."""
    if certificate is None:
        return "NONE"

    get_tuple_string = getattr(certificate, "get_tuple_string", None)
    if get_tuple_string is not None:
        return get_tuple_string()

    return str(certificate)


def result_statement(
    client_id,
    request_id,
    node_id,
    result,
    commit_qc,
    group=None,
    stage=None,
    nested_qc=None
):
    """
    Canonical statement that every replica signs.

    The same function is used by ResultVote.get_tuple_string() and by
    the client when it verifies a ResultQC.

    ``nested_qc`` allows one certificate to commit another certificate.
    The final A result uses it to bind the B result certificate.
    """
    return "|".join((
        "type: RESULT",
        f"group: {group or ''}",
        f"stage: {stage or ''}",
        f"client_id: {client_id}",
        f"request_id: {request_id}",
        f"node_id: {node_id}",
        f"result: {_canonical(result)}",
        f"commit_qc: {_certificate_string(commit_qc)}",
        f"nested_qc: {_certificate_string(nested_qc)}",
    ))


class ResultVote:
    """
    A replica's signed statement about an executed request.

    ``commit_qc`` certifies the HotStuff node that committed the request.
    ``nested_qc`` is optional and is used when a result vote also commits
    a certificate produced by another group.
    """

    def __init__(
        self,
        sender,
        client_id,
        request_id,
        node_id,
        result,
        commit_qc,
        partial_signature,
        group=None,
        stage=None,
        nested_qc=None
    ):
        self.type = "RESULT"
        self.sender = sender
        self.client_id = client_id
        self.request_id = request_id
        self.node_id = node_id
        self.result = result
        self.commit_qc = commit_qc
        self.partialSig = partial_signature
        self.group = group
        self.stage = stage
        self.nested_qc = nested_qc

    def get_request_key(self):
        return (self.client_id, self.request_id)

    def get_tuple_string(self):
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

    def __repr__(self):
        return (
            f"ResultVote(group={self.group}, stage={self.stage}, "
            f"client={self.client_id}, request={self.request_id}, "
            f"result={self.result!r}, sender={self.sender})"
        )
