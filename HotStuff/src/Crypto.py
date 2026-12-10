
from abc import ABC, abstractmethod


class CryptoProvider(ABC):
    """
    Interface for the cryptographic operations required by HotStuff.
    """

    @abstractmethod
    def sign(self, replica_id, message):
        """
        Generate a partial signature.
        """
        pass

    @abstractmethod
    def verify_partial(self, replica_id, message, signature):
        """
        Verify an individual partial signature.
        """
        pass

    @abstractmethod
    def combine(self, message, signatures):
        """
        Combine partial signatures into a QC signature.
        """
        pass

    @abstractmethod
    def verify_qc(self, message, signature):
        """
        Verify a combined QC signature.
        """
        pass
