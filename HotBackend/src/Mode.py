"""Protocol configuration switches used by the comparison harness."""

from dataclasses import dataclass


@dataclass
class ProtocolMode:
    name: str = "optimized"
    cross_group_all_to_all: bool = False
    reduced_phases: bool = True

    @classmethod
    def optimized(cls):
        return cls(
            name="optimized",
            cross_group_all_to_all=False,
            reduced_phases=True
        )

    @classmethod
    def naive(cls):
        return cls(
            name="naive",
            cross_group_all_to_all=True,
            reduced_phases=False
        )

    def __repr__(self):
        return (
            f"ProtocolMode(name={self.name}, "
            f"all_to_all={self.cross_group_all_to_all}, "
            f"reduced={self.reduced_phases})"
        )
