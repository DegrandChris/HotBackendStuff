
class Command:

    def __init__(self, client_id, request_id, operation):

        self.client_id = client_id
        self.request_id = request_id
        self.operation = operation

    def __repr__(self):

        return (
            f"Command(client={self.client_id}, "
            f"request={self.request_id}, "
            f"operation={self.operation})"
        )
