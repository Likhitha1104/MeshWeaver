import json

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import (
    Ed25519PrivateKey,
    Ed25519PublicKey
)


def generate_key_pair():
    """Generate an Ed25519 private and public key pair."""

    private_key = Ed25519PrivateKey.generate()
    public_key = private_key.public_key()

    return private_key, public_key


def serialize_public_key(public_key):
    """Convert a public key into a hexadecimal string."""

    public_bytes = public_key.public_bytes(
        encoding=serialization.Encoding.Raw,
        format=serialization.PublicFormat.Raw
    )

    return public_bytes.hex()


def load_public_key(public_key_hex):
    """Load an Ed25519 public key from its hexadecimal string."""

    if not isinstance(public_key_hex, str):
        raise ValueError("Public key must be a hexadecimal string.")

    try:
        public_bytes = bytes.fromhex(public_key_hex)
    except ValueError as error:
        raise ValueError("Invalid public key encoding.") from error

    if len(public_bytes) != 32:
        raise ValueError("Ed25519 public keys must be 32 bytes.")

    return Ed25519PublicKey.from_public_bytes(public_bytes)


def canonical_message(message):
    """Create consistent bytes from a message for signing."""

    if not isinstance(message, dict):
        raise ValueError("Message must be a dictionary.")

    unsigned_message = {
        key: value
        for key, value in message.items()
        if key not in ("signature", "public_key")
    }

    try:
        return json.dumps(
            unsigned_message,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False
        ).encode("utf-8")
    except (TypeError, ValueError) as error:
        raise ValueError("Message contains unsupported data.") from error


def sign_message(message, private_key):
    """Sign a message and return its hexadecimal signature."""

    if not isinstance(private_key, Ed25519PrivateKey):
        raise ValueError("A valid Ed25519 private key is required.")

    message_bytes = canonical_message(message)

    return private_key.sign(message_bytes).hex()


def verify_signature(message, public_key_hex):
    """Verify a message signature using a trusted public key."""

    if not isinstance(message, dict):
        return False

    signature_hex = message.get("signature")

    if not isinstance(signature_hex, str):
        return False

    try:
        signature = bytes.fromhex(signature_hex)

        if len(signature) != 64:
            return False

        public_key = load_public_key(public_key_hex)
        message_bytes = canonical_message(message)

        public_key.verify(signature, message_bytes)

        return True

    except (ValueError, InvalidSignature):
        return False
