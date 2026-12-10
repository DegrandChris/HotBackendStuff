import sys
import os

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

from src.dumb_crypto import DumbCryptoProvider

crypto = DumbCryptoProvider()

message = "block_123"

signatures = {
    0: crypto.sign(0, message),
    1: crypto.sign(1, message),
    2: crypto.sign(2, message)
}

qc = crypto.combine(message, signatures)

print(crypto.verify_qc(message, qc, [0, 1, 2]))
# True

print(crypto.verify_qc(message, qc, [0, 1]))
# False