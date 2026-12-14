"""
Deterministic in-memory simulation harness.

Creates group A and group B, starts their first views, runs the client,
and advances simulated time when the network is idle.
"""

from common.create_genesis import create_genesis
from common.dumb_crypto import DumbCryptoProvider

from .BackendReplica import BackendReplica
from .Client import Client
from .FrontendReplica import FrontendReplica
from .GroupConfig import GroupConfig
from .Messages import NewViewMessage
from .Mode import ProtocolMode
from .Network import Network


class Orchestrator:
    def __init__(
        self,
        n_a=4,
        f_a=1,
        n_b=4,
        f_b=1,
        mode=None,
        fail_rate=0.0,
        cross_fail_rate=None,
        duplicate_rate=0.0,
        retry_interval=5,
        view_timeout=20,
        reply_retry_interval=10,
        client_retry_interval=15,
        logging=False,
        seed=None
    ):
        self.mode = mode or ProtocolMode.optimized()
        self.logging = logging

        self.config_a = GroupConfig("A", n_a, f_a, id_offset=0)
        self.config_b = GroupConfig(
            "B",
            n_b,
            f_b,
            id_offset=n_a
        )

        self.crypto = DumbCryptoProvider()

        self.network = Network(
            fail_rate=fail_rate,
            cross_fail_rate=cross_fail_rate,
            duplicate_rate=duplicate_rate,
            logging=logging
        )

        if seed is not None:
            self.network.random.seed(seed)

        self.network.add_group(self.config_a)
        self.network.add_group(self.config_b)

        self.genesis_a, self.genesis_qc_a = create_genesis("GENESIS_A")
        self.genesis_b, self.genesis_qc_b = create_genesis("GENESIS_B")

        self.a_replicas = []
        self.b_replicas = []
        self.replicas = []

        for replica_id in self.config_a.replica_ids:
            replica = FrontendReplica(
                replica_id=replica_id,
                config=self.config_a,
                peer_config=self.config_b,
                network=self.network,
                crypto=self.crypto,
                genesis=self.genesis_a,
                genesis_qc=self.genesis_qc_a,
                mode=self.mode,
                logging=logging,
                retry_interval=retry_interval,
                view_timeout=view_timeout
            )
            self.a_replicas.append(replica)
            self.replicas.append(replica)
            self.network.add_replica(replica)

        for replica_id in self.config_b.replica_ids:
            replica = BackendReplica(
                replica_id=replica_id,
                config=self.config_b,
                peer_config=self.config_a,
                network=self.network,
                crypto=self.crypto,
                genesis=self.genesis_b,
                genesis_qc=self.genesis_qc_b,
                mode=self.mode,
                logging=logging,
                retry_interval=retry_interval,
                view_timeout=view_timeout,
                reply_retry_interval=reply_retry_interval
            )
            self.b_replicas.append(replica)
            self.replicas.append(replica)
            self.network.add_replica(replica)

        self.client = Client(
            client_id=1000,
            crypto=self.crypto,
            network=self.network,
            config_a=self.config_a,
            config_b=self.config_b,
            retry_interval=client_retry_interval,
            logging=logging
        )
        self.network.add_client(self.client)

        self.now = 0
        self.ticks = 0

        self._start_initial_views()

    # ---------------------------------------------------------
    # Setup
    # ---------------------------------------------------------

    def _start_initial_views(self):
        leader_a = self.config_a.get_leader(1)
        leader_b = self.config_b.get_leader(1)

        for replica in self.a_replicas:
            message = NewViewMessage(
                qc=self.genesis_qc_a,
                view_number=0,
                sender=replica.id,
                watermark=0
            )
            self.network.send(replica.id, leader_a, message)

        for replica in self.b_replicas:
            message = NewViewMessage(
                qc=self.genesis_qc_b,
                view_number=0,
                sender=replica.id,
                watermark=0
            )
            self.network.send(replica.id, leader_b, message)

    # ---------------------------------------------------------
    # Workload
    # ---------------------------------------------------------

    def submit(self, operations):
        for operation in operations:
            self.client.enqueue(operation)

    def crash(self, replica_id):
        self.network.crash(replica_id)

    # ---------------------------------------------------------
    # Main loop
    # ---------------------------------------------------------

    def run(self, max_ticks=10000):
        self.client.start()

        for _ in range(max_ticks):
            self.network.process_all()

            if (
                self.client.is_done()
                and not self.network.has_messages()
            ):
                self.ticks = self.now
                return self.summary()

            self.now += 1

            for replica in self.replicas:
                if not self.network.is_crashed(replica.id):
                    replica.on_tick(self.now)

            self.client.on_tick(self.now)

        raise TimeoutError(
            f"Simulation did not finish within {max_ticks} ticks; "
            f"client={self.client}, metrics={self.network.metrics}"
        )

    def step(self):
        """Process messages and advance one tick."""
        self.network.process_all()
        self.now += 1

        for replica in self.replicas:
            if not self.network.is_crashed(replica.id):
                replica.on_tick(self.now)

        self.client.on_tick(self.now)

    # ---------------------------------------------------------
    # Reporting
    # ---------------------------------------------------------

    def summary(self):
        return {
            "mode": self.mode.name,
            "ticks": self.now,
            "client_results": dict(self.client.results),
            "client_received_order": list(self.client.received_order),
            "client_rejected": len(self.client.rejected),
            "metrics": self.network.metrics.as_dict(),
            "a_views": {
                replica.id: replica.viewNumber
                for replica in self.a_replicas
            },
            "b_views": {
                replica.id: replica.viewNumber
                for replica in self.b_replicas
            },
            "a_final_results": sum(
                len(replica.final_results)
                for replica in self.a_replicas
            ),
            "b_replies": sum(
                len(replica.replies)
                for replica in self.b_replicas
            ),
        }

    def __repr__(self):
        return (
            f"Orchestrator(mode={self.mode.name}, "
            f"A={self.config_a.n}, B={self.config_b.n})"
        )
