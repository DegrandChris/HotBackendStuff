from .ResultVote import result_statement

class Client:

    def __init__(self, client_id, crypto):
        self.id = client_id
        self.crypto = crypto
        self.results = {}

    def receive_result(self, result_qc):

        if result_qc.client_id != self.id:
            return

        statement = result_statement(
            result_qc.client_id,
            result_qc.request_id,
            result_qc.node_id,
            result_qc.result,
            result_qc.commit_qc
        )

        valid = self.crypto.verify_qc(
            statement,
            result_qc.aggregate_signature,
            result_qc.signatures.keys()
        )

        if not valid:
            print("Client rejected invalid Result QC")
            return

        self.results[result_qc.request_id] = result_qc.result

        print(
            f"Client received result for request "
            f"{result_qc.request_id}: {result_qc.result}"
        )