"""
Configuration for one replica group.

Group A and group B each have their own view sequence, leader rotation,
quorum and replica ID range.  Replica IDs are globally unique so that a
single crypto provider and network can serve both groups.
"""


class GroupConfig:
    def __init__(self, name, n, f, id_offset=0):
        if n != 3 * f + 1:
            raise ValueError(
                f"Group {name} requires n = 3f + 1 (got n={n}, f={f})"
            )

        self.name = name
        self.n = n
        self.f = f
        self.id_offset = id_offset
        self.replica_ids = list(range(id_offset, id_offset + n))
        self.quorum_size = n - f
        self.member_set = set(self.replica_ids)

    def get_leader(self, view_number):
        """
        Rotating leader selection.

        View numbering starts at 1.
        """
        return self.replica_ids[(view_number - 1) % self.n]

    def get_leader_index(self, view_number):
        return (view_number - 1) % self.n

    def is_member(self, replica_id):
        return replica_id in self.member_set

    def local_index(self, replica_id):
        if not self.is_member(replica_id):
            raise ValueError(
                f"Replica {replica_id} is not part of group {self.name}"
            )
        return replica_id - self.id_offset

    def __repr__(self):
        return (
            f"GroupConfig(name={self.name}, n={self.n}, f={self.f}, "
            f"ids={self.replica_ids})"
        )
