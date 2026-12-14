"""
Message and command types used by the two-group protocol.

HotStuff phase messages reuse the shared Message/QC types.  Cross-group
messages are explicit objects because they carry certificates and payloads
that are not part of base HotStuff.
"""

from common.Command import Command
from common.Message import Message


class BackendRequest:
    """A leader of A asks B to execute a committed client request."""

    type = "BACKEND_REQUEST"

    def __init__(
        self,
        sender,
        a_view,
        seq,
        prev_seq,
        command,
        a_commit_qc,
        partial_sig=None
    ):
        self.sender = sender
        self.a_view = a_view
        self.seq = seq
        self.prev_seq = prev_seq
        self.command = command
        self.a_commit_qc = a_commit_qc
        self.partial_sig = partial_sig

    def get_request_key(self):
        return self.command.get_request_key()

    def get_tuple_string(self):
        return "|".join((
            "type: BACKEND_REQUEST",
            f"sender: {self.sender}",
            f"a_view: {self.a_view}",
            f"seq: {self.seq}",
            f"prev_seq: {self.prev_seq}",
            f"command: {self.command.get_request_key()}",
            f"a_commit_qc: {self.a_commit_qc.get_tuple_string()}",
        ))

    def sign(self, crypto):
        self.partial_sig = crypto.sign(
            self.sender,
            self.get_tuple_string()
        )
        return self

    def __repr__(self):
        return (
            f"BackendRequest(sender={self.sender}, a_view={self.a_view}, "
            f"seq={self.seq}, prev_seq={self.prev_seq})"
        )


class BackendReply:
    """A leader of B returns an execution result to A."""

    type = "BACKEND_REPLY"

    def __init__(
        self,
        sender,
        b_view,
        seq,
        client_id,
        request_id,
        result,
        b_commit_qc,
        b_result_qc,
        partial_sig=None
    ):
        self.sender = sender
        self.b_view = b_view
        self.seq = seq
        self.client_id = client_id
        self.request_id = request_id
        self.result = result
        self.b_commit_qc = b_commit_qc
        self.b_result_qc = b_result_qc
        self.partial_sig = partial_sig

    def get_request_key(self):
        return (self.client_id, self.request_id)

    def get_tuple_string(self):
        return "|".join((
            "type: BACKEND_REPLY",
            f"sender: {self.sender}",
            f"b_view: {self.b_view}",
            f"seq: {self.seq}",
            f"client_id: {self.client_id}",
            f"request_id: {self.request_id}",
            f"result: {self.result!r}",
            f"b_result_qc: {self.b_result_qc.get_tuple_string()}",
        ))

    def sign(self, crypto):
        self.partial_sig = crypto.sign(
            self.sender,
            self.get_tuple_string()
        )
        return self

    def __repr__(self):
        return (
            f"BackendReply(sender={self.sender}, b_view={self.b_view}, "
            f"seq={self.seq}, result={self.result!r})"
        )


class NewViewMessage(Message):
    """
    NEW_VIEW message carrying a sequence watermark.

    Group A uses independent request and answer branches, so its
    NEW_VIEW messages also carry the highest QC seen on each branch.
    """

    def __init__(
        self,
        qc,
        view_number,
        sender,
        watermark=0,
        request_qc=None,
        answer_qc=None
    ):
        super().__init__(
            "NEW_VIEW",
            None,
            qc,
            view_number,
            sender
        )
        self.watermark = watermark
        self.request_qc = request_qc
        self.answer_qc = answer_qc


class AnswerCommand(Command):
    """
    Command proposed by A during the answer-certification stage.

    The operation is JSON-serializable and contains canonical certificate
    strings, so the resulting node ID binds the B result certificate.
    """

    def __init__(
        self,
        client_id,
        request_id,
        result,
        b_result_qc,
        a_commit_qc
    ):
        # Bind the identity of the answer, not the exact signatures of
        # its certificates.  Different replicas may hold different valid
        # signature subsets for the same B commit or A1 commit.
        b_commit_node = (
            b_result_qc.commit_qc.node.id
            if b_result_qc.commit_qc is not None
            else None
        )
        a1_node = (
            b_result_qc.nested_qc.node.id
            if b_result_qc.nested_qc is not None
            else a_commit_qc.node.id
        )

        operation = (
            "BACKEND_ANSWER",
            result,
            b_commit_node,
            a1_node
        )

        super().__init__(client_id, request_id, operation)

        self.result = result
        self.b_result_qc = b_result_qc
        self.a_commit_qc = a_commit_qc

    def __repr__(self):
        return (
            f"AnswerCommand(client={self.client_id}, "
            f"request={self.request_id}, result={self.result!r})"
        )


class ResultRequest:
    """Leader asks group members to resend cached result votes."""

    type = "RESULT_REQUEST"

    def __init__(self, sender, seq, stage, commit_view):
        self.sender = sender
        self.seq = seq
        self.stage = stage
        self.commit_view = commit_view

    def __repr__(self):
        return (
            f"ResultRequest(sender={self.sender}, seq={self.seq}, "
            f"stage={self.stage})"
        )


class FinalResultMessage:
    """Internal A message used to replicate the final certificate."""

    type = "FINAL_RESULT"

    def __init__(self, sender, result_qc):
        self.sender = sender
        self.result_qc = result_qc

    def __repr__(self):
        return (
            f"FinalResultMessage(sender={self.sender}, "
            f"request={self.result_qc.request_id})"
        )


class FinalResultRequest:
    """A replica asks the group for a cached final certificate."""

    type = "FINAL_RESULT_REQUEST"

    def __init__(self, sender, client_id, request_id):
        self.sender = sender
        self.client_id = client_id
        self.request_id = request_id

    def get_request_key(self):
        return (self.client_id, self.request_id)

    def __repr__(self):
        return (
            f"FinalResultRequest(sender={self.sender}, "
            f"request={self.request_id})"
        )
