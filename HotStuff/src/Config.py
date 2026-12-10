"""
    Used for System parameters
"""

class Config:

    def __init__(self, n, f):

        if n != 3 * f + 1:
            raise ValueError("HotStuff requires n = 3f + 1")

        self.n = n
        self.f = f

        self.quorum_size = n - f

        self.replica_ids = list(range(n))

    def get_leader(self, view_number):
        """
        Simple rotating leader selection.

        View numbering starts at 1.
        """

        return (view_number - 1) % self.n
