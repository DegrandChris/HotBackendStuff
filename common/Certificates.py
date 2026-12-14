"""
Helpers for checking quorum certificates and result certificates.
"""

from .QC import QC
from .ResultQC import ResultQC


def is_member(replica_id, member_ids):
    return replica_id in member_ids


def verify_qc(
    crypto,
    qc,
    quorum_size,
    member_ids,
    expected_type=None,
    expected_view=None
):
    """Verify a HotStuff QC against a group's members and quorum size."""
    if not isinstance(qc, QC):
        return False

    if expected_type is not None and qc.type != expected_type:
        return False

    if expected_view is not None and qc.viewNumber != expected_view:
        return False

    if qc.node is None:
        return False

    if qc.type == "GENESIS":
        return True

    signers = set(qc.signatures.keys())

    if len(signers) < quorum_size:
        return False

    if not signers.issubset(set(member_ids)):
        return False

    if not qc.aggregate_signature:
        return False

    return crypto.verify_qc(
        qc.get_tuple_string(),
        qc.aggregate_signature,
        signers
    )


def verify_result_qc(
    crypto,
    result_qc,
    quorum_size,
    member_ids,
    group=None,
    stage=None
):
    """Verify an execution result certificate."""
    if not isinstance(result_qc, ResultQC):
        return False

    if group is not None and result_qc.group != group:
        return False

    if stage is not None and result_qc.stage != stage:
        return False

    signers = set(result_qc.signatures.keys())

    if len(signers) < quorum_size:
        return False

    if not signers.issubset(set(member_ids)):
        return False

    if not result_qc.aggregate_signature:
        return False

    return crypto.verify_qc(
        result_qc.get_statement(),
        result_qc.aggregate_signature,
        signers
    )
