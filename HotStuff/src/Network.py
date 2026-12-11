
import random
import copy


class Network:

    def __init__(self, fail_rate=0):
        self.replicas = {}
        self.clients = {}
        self.fail_rate = fail_rate


    def add_replica(self, replica):
        self.replicas[replica.id] = replica

    def add_client(self, client):
        self.clients[client.id] = client


    def send(self, sender, receiver, message):
        if receiver not in self.replicas:
            raise ValueError(f"Unknown replica: {receiver}")

        if random.random() < self.fail_rate:
            return

        msg = copy.deepcopy(message)
        msg.sender = sender

        self.replicas[receiver].receive_message(msg)

    def broadcast(self, sender, message):
        for receiver in self.replicas:
            self.send(sender, receiver, message)

    def has_messages(self):
        for replica in self.replicas:
            if self.replicas[replica].message_queue:
                return True
        return False

    def send_client_request_to_all(self, command):
        for replica in self.replicas:
            self.replicas[replica].handle_client_message(command)

    def send_to_client(self, sender, client_id, result_qc):
        self.clients[client_id].receive_result(result_qc)

