
import random
import copy


class Network:

    def __init__(self, fail_rate=0):
        self.replicas = {}
        self.fail_rate = fail_rate


    def add_replica(self, replica):
        self.replicas[replica.id] = replica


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

