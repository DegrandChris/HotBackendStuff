"""
    Crypto "scheme" is just sha256('message_id')
"""


from .Crypto import CryptoProvider
import hashlib


class DumbCryptoProvider(CryptoProvider):

    def __init__(self, public_keys = None, private_key = None):
        pass

    def _hash(self, data):
        return hashlib.sha256(data.encode()).hexdigest()

    def sign(self, replica_id, message):
        sig = f"{message}_{replica_id}"
        return self._hash(sig)
    
    def verify_partial(self, replica_id, message, signature):
        expected = self.sign(replica_id, message)
        return signature == expected

    def combine(self, message, signatures):
        # Verify all partial signatures
        for replica_id, signature in signatures.items():
            if not self.verify_partial(replica_id, message, signature):
                raise ValueError(f"Invalid signature from replica {replica_id}")

        # Sort signer IDs to ensure deterministic aggregation
        signers = sorted(signatures.keys())

        qc_data = (
            f"{message}_"
            f"{','.join(map(str, signers))}"
        )

        return self._hash(qc_data)    

    def verify_qc(self, message, signature, signers):
        """
        Verify a dummy aggregate QC signature.

        signers:
            Iterable containing the replica IDs that signed.
        """

        sorted_signers = sorted(signers)

        qc_data = (
            f"{message}_"
            f"{','.join(map(str, sorted_signers))}"
        )

        expected = self._hash(qc_data)

        return signature == expected
