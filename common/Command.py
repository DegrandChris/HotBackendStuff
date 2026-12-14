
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

    def __eq__(self, value):
        return (
            isinstance(value, Command)
            and self.client_id == value.client_id
            and self.request_id == value.request_id
            and self.operation == value.operation
        )

    def get_request_key(self):
        return (self.client_id, self.request_id)
