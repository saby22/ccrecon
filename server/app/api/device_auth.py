"""
Device signature verification for webhook requests.

Protocol (ECDSA P-256):
  Canonical message = "DEVICE_AUTH_V1\\n{X-Timestamp}\\n{sha256_hex_of_body}"
  Signature = ECDSA-P256(private_key, SHA256(canonical_message))
  Headers: X-Device-Id, X-Signature (base64url), X-Timestamp (existing)

Mobile implementation:
  iOS:     SecKeyCreateSignature with kSecKeyAlgorithmECDSASignatureMessageX962SHA256
  Android: Signature("SHA256withECDSA") with KeyPairGenerator("EC", "AndroidKeyStore")
  Both:    Export public key as PEM for registration

The private key NEVER leaves the device (iOS Secure Enclave / Android StrongBox).
"""
import base64
import hashlib

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.hazmat.primitives.asymmetric.utils import decode_dss_signature


def canonical_message(timestamp: str, body: bytes) -> bytes:
    body_hash = hashlib.sha256(body).hexdigest()
    return f"DEVICE_AUTH_V1\n{timestamp}\n{body_hash}".encode()


def verify_signature(public_key_pem: str, timestamp: str, body: bytes, signature_b64: str) -> bool:
    """
    Returns True if the signature is valid. Raises nothing — always returns bool.
    """
    try:
        pub_key = serialization.load_pem_public_key(public_key_pem.encode())
        if not isinstance(pub_key, ec.EllipticCurvePublicKey):
            return False

        sig_bytes = base64.urlsafe_b64decode(signature_b64 + "==")
        msg = canonical_message(timestamp, body)
        pub_key.verify(sig_bytes, msg, ec.ECDSA(hashes.SHA256()))
        return True
    except (InvalidSignature, Exception):
        return False


def load_public_key_pem(pem_or_b64: str) -> str:
    """
    Normalises a public key to PEM format.
    Accepts: PEM string, or raw base64-encoded DER (SubjectPublicKeyInfo).
    Mobile apps typically export DER — this handles both.
    """
    pem = pem_or_b64.strip()
    if pem.startswith("-----BEGIN"):
        return pem

    # Assume base64-DER — wrap in PEM headers
    der = base64.b64decode(pem)
    pub_key = serialization.load_der_public_key(der)
    return pub_key.public_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PublicFormat.SubjectPublicKeyInfo,
    ).decode()
