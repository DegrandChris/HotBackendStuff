"""
In-memory network used by the simulation.

The network routes messages by global replica ID, can drop or duplicate
messages, and records enough counters to compare the naive and optimized
protocol variants.
"""

import copy
import random
from collections import Counter


class NetworkMetrics:
    def __init__(self):
        self.sent = 0
        self.dropped = 0
        self.duplicated = 0
        self.cross_group = 0
        self.per_type = Counter()
        self.per_direction = Counter()
        self.cross_per_type = Counter()

    def as_dict(self):
        return {
            "sent": self.sent,
            "dropped": self.dropped,
            "duplicated": self.duplicated,
            "cross_group": self.cross_group,
            "per_type": dict(self.per_type),
            "per_direction": dict(self.per_direction),
            "cross_per_type": dict(self.cross_per_type),
        }

    def __repr__(self):
        return (
            f"NetworkMetrics(sent={self.sent}, dropped={self.dropped}, "
            f"duplicated={self.duplicated}, "
            f"cross_group={self.cross_group})"
        )


class Network:
    def __init__(
        self,
        fail_rate=0.0,
        cross_fail_rate=None,
        duplicate_rate=0.0,
        logging=False
    ):
        self.replicas = {}
        self.clients = {}
        self.groups = {}
        self.replica_groups = {}

        self.fail_rate = fail_rate
        self.cross_fail_rate = (
            fail_rate if cross_fail_rate is None else cross_fail_rate
        )
        self.duplicate_rate = duplicate_rate

        self.logging = logging
        self.crashed = set()
        self.metrics = NetworkMetrics()

        # Optional deterministic test hooks.
        self.drop_filter = None
        self.duplicate_filter = None
        self.client_drop_filter = None
        self.random = random.Random()

    # ---------------------------------------------------------
    # Registration
    # ---------------------------------------------------------

    def add_group(self, group):
        self.groups[group.name] = group

        for replica_id in group.replica_ids:
            self.replica_groups[replica_id] = group.name

    def add_replica(self, replica):
        self.replicas[replica.id] = replica

    def add_client(self, client):
        self.clients[client.id] = client

    def group_name(self, replica_id):
        return self.replica_groups.get(replica_id)

    def is_cross_group(self, sender, receiver):
        sender_group = self.group_name(sender)
        receiver_group = self.group_name(receiver)

        return (
            sender_group is not None
            and receiver_group is not None
            and sender_group != receiver_group
        )

    # ---------------------------------------------------------
    # Fault injection
    # ---------------------------------------------------------

    def crash(self, replica_id):
        self.crashed.add(replica_id)

    def is_crashed(self, replica_id):
        return replica_id in self.crashed

    def _should_drop(self, sender, receiver, message):
        if sender in self.crashed or receiver in self.crashed:
            return True

        if self.drop_filter is not None:
            if self.drop_filter(sender, receiver, message):
                return True

        rate = (
            self.cross_fail_rate
            if self.is_cross_group(sender, receiver)
            else self.fail_rate
        )

        return self.random.random() < rate

    def _should_duplicate(self, sender, receiver, message):
        if self.duplicate_filter is not None:
            return self.duplicate_filter(sender, receiver, message)

        return self.random.random() < self.duplicate_rate

    # ---------------------------------------------------------
    # Sending
    # ---------------------------------------------------------

    def send(self, sender, receiver, message, preserve_sender=False):
        if receiver not in self.replicas:
            raise ValueError(f"Unknown replica: {receiver}")

        message_type = getattr(message, "type", type(message).__name__)
        cross = self.is_cross_group(sender, receiver)

        self.metrics.sent += 1
        self.metrics.per_type[message_type] += 1
        self.metrics.per_direction[(sender, receiver)] += 1

        if cross:
            self.metrics.cross_group += 1
            self.metrics.cross_per_type[message_type] += 1

        if self.logging:
            print(
                f"[Network] {sender} -> {receiver}: {message_type}"
            )

        if self._should_drop(sender, receiver, message):
            self.metrics.dropped += 1
            return

        copies = 1
        if self._should_duplicate(sender, receiver, message):
            copies = 2
            self.metrics.duplicated += 1

        for _ in range(copies):
            # Protocol payloads (nodes, QCs, certificates) are treated
            # as immutable, so a shallow envelope copy is enough and avoids
            # duplicating the whole block-tree history on every send.
            msg = copy.copy(message)
            if not preserve_sender:
                msg.sender = sender
            self.replicas[receiver].receive_message(msg)

    def broadcast_group(
        self,
        group,
        sender,
        message,
        preserve_sender=False
    ):
        for receiver in group.replica_ids:
            self.send(
                sender,
                receiver,
                message,
                preserve_sender=preserve_sender
            )

    def send_to_group(
        self,
        group,
        sender,
        message,
        preserve_sender=False
    ):
        self.broadcast_group(
            group,
            sender,
            message,
            preserve_sender=preserve_sender
        )

    def broadcast_all(self, sender, message):
        for receiver in self.replicas:
            self.send(sender, receiver, message)

    def send_client_request_to_all(self, command, group):
        for receiver in group.replica_ids:
            if receiver in self.crashed:
                continue
            self.replicas[receiver].handle_client_message(command)

    def send_to_client(self, sender, client_id, result_qc):
        if client_id not in self.clients:
            raise ValueError(f"Unknown client: {client_id}")

        self.metrics.sent += 1
        self.metrics.per_type["CLIENT_RESULT"] += 1

        if self.client_drop_filter is not None:
            if self.client_drop_filter(sender, client_id, result_qc):
                self.metrics.dropped += 1
                return

        self.clients[client_id].receive_result(result_qc)

    # ---------------------------------------------------------
    # Processing
    # ---------------------------------------------------------

    def has_messages(self):
        for replica_id, replica in self.replicas.items():
            if replica_id in self.crashed:
                continue

            if replica.message_queue:
                return True
        return False

    def process_all(self):
        """
        Process queued messages until the network is idle.

        Messages created by handlers are appended to receiver queues and
        are processed in later iterations.  Crashed replicas stop
        processing, but their queues are left in place for inspection.
        """
        while self.has_messages():
            for replica_id, replica in self.replicas.items():
                if replica_id in self.crashed:
                    continue

                replica.process_messages()
