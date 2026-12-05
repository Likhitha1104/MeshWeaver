
import time
from broker.security import verify_signature

class TaskManager:

    def __init__(self, node):

        self.node = node

        # Store completed task IDs to prevent duplicate execution
        self.completed_tasks = {}
        # Store recently used nonces to prevent replay attacks
        self.seen_nonces = {}

        # Maximum age allowed for an incoming task request
        self.MESSAGE_VALIDITY_SECONDS = 300
        # Allowed task functions
        self.task_handlers = {
            "add_numbers": self.add_numbers,
            "multiply_numbers": self.multiply_numbers,
            "subtract_numbers": self.subtract_numbers,
            "sum_list": self.sum_list
        }

    # ---------------------------------
    # TASK FUNCTIONS
    # ---------------------------------

    def add_numbers(self, a, b):
        return a + b

    def multiply_numbers(self, a, b):
        return a * b

    def subtract_numbers(self, a, b):
        return a - b

    def sum_list(self, numbers):
        return sum(numbers)

    # ---------------------------------
    # HANDLE INCOMING TASK
    # ---------------------------------

    def handle_message(self, message, addr):

        message_type = message.get("type")

        if message_type == "TASK_REQUEST":

            self.execute_task(message, addr)

        elif message_type == "TASK_RESULT":

            print("\n========== TASK RESULT ==========")
            print("Task ID:", message.get("task_id"))
            print("Result:", message.get("result"))
            print("Status:", message.get("status"))
            print("=================================")

    # ---------------------------------
    # EXECUTE TASK
    # ---------------------------------

    def execute_task(self, message, addr):

        task_id = message.get("task_id")
        task_name = message.get("task_name")
        payload = message.get("payload", {})
        attempt = message.get("attempt")

        print("\n========== TASK RECEIVED ==========")
        print("Task ID:", task_id)
        print("Task Name:", task_name)

        # Validate task ID
        if not isinstance(task_id, str) or not task_id.strip():
            print("Rejected task: Invalid task ID.")
            return

        # Validate sender ID
        sender_id = message.get("sender_id")

        if not isinstance(sender_id, str) or len(sender_id) != 40:
            print("Rejected task: Invalid sender ID.")
            return

        try:
            int(sender_id, 16)
        except ValueError:
            print("Rejected task: Sender ID must be hexadecimal.")
            return

        # Validate target ID
        target_id = message.get("target_id")

        if target_id != self.node.node_id:
            print("Rejected task: Request is addressed to another node.")
            return

        # Check known sender address when available
        sender = self.node.peer_resources.get(sender_id)

        if sender and tuple(sender.get("address", ())) != tuple(addr):
            print("Rejected task: Sender address mismatch.")
            return

        # Verify the sender's cryptographic signature
        trusted_public_key = self.node.trusted_peer_keys.get(sender_id)

        if trusted_public_key is None:
            print("Rejected task: Sender is not trusted.")
            return

        if not verify_signature(message, trusted_public_key):
            print("Rejected task: Invalid message signature.")
            return

        # Check for duplicate completed tasks before replay detection
        if task_id in self.completed_tasks:

            previous_result = self.completed_tasks[task_id]

            self.send_result(
                task_id,
                "success",
                previous_result,
                addr,
                attempt
            )

            return

        # Validate timestamp
        timestamp = message.get("timestamp")

        if (
            isinstance(timestamp, bool)
            or not isinstance(timestamp, (int, float))
        ):
            print("Rejected task: Invalid timestamp.")
            return

        current_time = time.time()

        if abs(current_time - timestamp) > self.MESSAGE_VALIDITY_SECONDS:
            print("Rejected task: Message has expired.")
            return

        # Validate nonce
        nonce = message.get("nonce")

        if not isinstance(nonce, str) or len(nonce) != 36:
            print("Rejected task: Invalid nonce.")
            return

        # Remove expired nonce records
        self.seen_nonces = {
            key: seen_time
            for key, seen_time in self.seen_nonces.items()
            if current_time - seen_time <= self.MESSAGE_VALIDITY_SECONDS
        }

        # Identify each sender's nonce separately
        nonce_key = (sender_id, nonce)

        if nonce_key in self.seen_nonces:
            print("Rejected task: Replayed message detected.")
            return

        # Remember this nonce
        self.seen_nonces[nonce_key] = current_time
        if task_id in self.completed_tasks:

            previous_result = self.completed_tasks[task_id]

            self.send_result(
                task_id,
                "success",
                previous_result,
                addr,
                attempt
            )

            return

        try:

            # Only execute approved functions
            if task_name not in self.task_handlers:
                raise ValueError("Unsupported task.")

            if not isinstance(payload, dict):
                raise ValueError("Invalid task payload.")

            arguments = payload.get("args", [])

            if not isinstance(arguments, list):
                raise ValueError("Arguments must be a list.")

            # Execute the approved function
            handler = self.task_handlers[task_name]

            result = handler(*arguments)

            # Store successful result
            self.completed_tasks[task_id] = result

            print("Task executed successfully.")
            print("Result:", result)

            self.send_result(
                task_id,
                "success",
                result,
                addr,
                attempt
            )
        except Exception as error:

            print("Task execution failed:", error)

            self.send_result(
                task_id,
                "error",
                str(error),
                addr,
                attempt
            )

    # ---------------------------------
    # SEND RESULT TO REQUESTER
    # ---------------------------------

    def send_result(self, task_id, status, result, addr,  attempt=None):

        response = {
            "type": "TASK_RESULT",
            "task_id": task_id,
            "status": status,
            "result": result,
            "sender_id": self.node.node_id,
            "attempt": attempt,
            "completed_at": time.time()
        }

        print("\n========== SENDING TASK RESULT ==========")
        print("Task ID:", task_id)
        print("Destination:", addr)
        print("Status:", status)
        print("Result:", result)
        print("=========================================")

        self.node.send_message(response, addr)