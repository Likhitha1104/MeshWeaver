import unittest

from broker.security import (
    generate_key_pair,
    serialize_public_key,
    sign_message,
    verify_signature
)


class TestMessageSecurity(unittest.TestCase):

    def setUp(self):
        self.private_key, self.public_key = generate_key_pair()
        self.public_key_hex = serialize_public_key(self.public_key)

        self.message = {
            "type": "TASK_REQUEST",
            "task_id": "test-task-001",
            "task_name": "add_numbers",
            "payload": {"args": [10, 20]},
            "sender_id": "node-1",
            "target_id": "node-2"
        }

    def test_valid_signature(self):
        signed_message = self.message.copy()
        signed_message["signature"] = sign_message(
            signed_message,
            self.private_key
        )

        self.assertTrue(
            verify_signature(signed_message, self.public_key_hex)
        )

    def test_modified_message_is_rejected(self):
        signed_message = self.message.copy()
        signed_message["signature"] = sign_message(
            signed_message,
            self.private_key
        )

        signed_message["payload"] = {"args": [100, 200]}

        self.assertFalse(
            verify_signature(signed_message, self.public_key_hex)
        )

    def test_wrong_public_key_is_rejected(self):
        signed_message = self.message.copy()
        signed_message["signature"] = sign_message(
            signed_message,
            self.private_key
        )

        _, wrong_public_key = generate_key_pair()
        wrong_public_key_hex = serialize_public_key(wrong_public_key)

        self.assertFalse(
            verify_signature(signed_message, wrong_public_key_hex)
        )

    def test_missing_signature_is_rejected(self):
        self.assertFalse(
            verify_signature(self.message, self.public_key_hex)
        )

    def test_invalid_signature_is_rejected(self):
        signed_message = self.message.copy()
        signed_message["signature"] = "invalid-signature"

        self.assertFalse(
            verify_signature(signed_message, self.public_key_hex)
        )


if __name__ == "__main__":
    unittest.main(verbosity=2)
