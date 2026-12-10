
import asyncio
import json
import uuid
import time
from datetime import datetime, timezone

from broker.router import LoadBalancer
from broker.security import sign_message

# Retry configuration
TASK_TIMEOUT = 10
MAX_ATTEMPTS = 3


class TaskScheduler:

    def __init__(self, node):

        self.node = node
        self.load_balancer = LoadBalancer(node)

        # Store scheduled tasks
        self.pending_tasks = {}

    # ---------------------------------
    # SEND TASK TO SELECTED NODE
    # ---------------------------------

    def send_task_attempt(self, task_id, selected_node):

        task = self.pending_tasks[task_id]

        target_address = selected_node.get("address")
        target_id = selected_node.get("node_id")

        if not target_address or not target_id:
            raise ValueError("Invalid target node.")

        if self.node.transport is None:
            raise RuntimeError("Local node is not running.")

        # Count this worker as attempted before sending
        task["attempts"] += 1
        task["attempted_nodes"].add(target_id)

        message = dict(task["message"])
        message["target_id"] = target_id
        message["attempt"] = task["attempts"]
        # Add replay-protection fields for this attempt
        message["nonce"] = str(uuid.uuid4())
        message["timestamp"] = time.time()
        # Sign the task request for this specific attempt
        message["signature"] = sign_message(
            message,
            self.node.private_key
        )
        message_data = json.dumps(message).encode("utf-8")
        self.node.transport.sendto(
            message_data,
            tuple(target_address)
        )

        # Update current target
        task["target_node"] = selected_node["node_name"]
        task["target_address"] = tuple(target_address)
        task["target_id"] = target_id
        task["message"] = message
        task["status"] = "SENT"

        print("\n========== TASK SCHEDULER ==========")
        print("Task ID:", task_id)
        print("Task Name:", task["task_name"])
        print("Selected Node:", task["target_node"])
        print("Target Address:", task["target_address"])
        print("Attempt:", task["attempts"])
        print("Task Status: SENT")
        print("====================================")

    # ---------------------------------
    # SCHEDULE TASK
    # ---------------------------------

    def schedule_task(self, task_name, payload):

        if self.node.transport is None:
            print("Node is not running.")
            return None

        selected_node = self.load_balancer.select_best_node()

        if selected_node is None:
            print("Task could not be scheduled.")
            return None

        task_id = str(uuid.uuid4())

        task_message = {
            "type": "TASK_REQUEST",
            "task_id": task_id,
            "task_name": task_name,
            "payload": payload,
            "sender_id": self.node.node_id,
            "target_id": selected_node["node_id"],
            "created_at": datetime.now(timezone.utc).isoformat()
        }

        self.pending_tasks[task_id] = {
            "task_name": task_name,
            "target_node": None,
            "target_address": None,
            "target_id": None,
            "status": "CREATED",
            "attempts": 0,
            "max_attempts": MAX_ATTEMPTS,
            "attempted_nodes": set(),
            "message": task_message,
            "result": None,
            "timeout_task": None
        }

        try:

            self.send_task_attempt(task_id, selected_node)

            self.pending_tasks[task_id]["timeout_task"] = (
                asyncio.create_task(
                    self.monitor_timeout(task_id)
                )
            )

            return task_id

        except (TypeError, ValueError, OSError, RuntimeError) as error:

            self.pending_tasks.pop(task_id, None)

            print("Task scheduling failed:", error)
            return None

    # ---------------------------------
    # MONITOR TASK TIMEOUT
    # ---------------------------------

    async def monitor_timeout(self, task_id):

        while True:

            await asyncio.sleep(TASK_TIMEOUT)

            task = self.pending_tasks.get(task_id)

            if task is None:
                return

            if task["status"] in ("SUCCESS", "FAILED"):
                return

            # Maximum attempts reached
            if task["attempts"] >= task["max_attempts"]:
                task["status"] = "FAILED"
                task["result"] = (
                    "Task timed out after maximum attempts."
                )

                print("\n========== TASK FAILED ==========")
                print("Task ID:", task_id)
                print("Reason: Maximum attempts reached.")
                print("Attempts:", task["attempts"])
                print("=================================")

                return

            print("\n========== TASK FAILOVER ==========")
            print("Task ID:", task_id)
            print("Failed Node:", task["target_node"])
            print("Selecting another healthy node...")
            print("===================================")

                        # Try alternative workers until one accepts the task
            while task["attempts"] < task["max_attempts"]:

                selected_node = self.load_balancer.select_best_node(
                    excluded_node_ids=task["attempted_nodes"]
                )

                if selected_node is None:

                    task["status"] = "FAILED"
                    task["result"] = (
                        "No alternative healthy node available."
                    )

                    print("Task failed: No alternative worker.")
                    return

                try:

                    self.send_task_attempt(task_id, selected_node)

                    # Successfully sent to the alternative worker
                    break

                except (TypeError, ValueError, OSError, RuntimeError) as error:

                    print("Failover sending failed:", error)

                    if task["attempts"] >= task["max_attempts"]:

                        task["status"] = "FAILED"
                        task["result"] = (
                            "Task could not be sent after maximum attempts."
                        )

                        print("Task failed: Maximum send attempts reached.")
                        return

    # ---------------------------------
    # HANDLE TASK RESULT
    # ---------------------------------
    def handle_result(self, message, addr):

        task_id = message.get("task_id")

        # Validate task ID
        if not isinstance(task_id, str) or not task_id:
            print("Invalid task result received.")
            return

        # Check whether this task exists
        if task_id not in self.pending_tasks:
            print("Unknown task result received:", task_id)
            return

        task = self.pending_tasks[task_id]

        # Ignore results for tasks already completed
        if task["status"] in ("SUCCESS", "FAILED"):
            return

        # Validate result status
        status = message.get("status")

        if status not in ("success", "error"):
            print("Invalid task result status:", status)
            return

        # Verify the result sender ID
        expected_id = task.get("target_id")
        sender_id = message.get("sender_id")

        if not expected_id or sender_id != expected_id:
            print("Rejected task result from unexpected worker ID:", sender_id)
            return

        # Verify the task attempt number
        attempt = message.get("attempt")

        if type(attempt) is not int or attempt != task.get("attempts"):
            print("Rejected task result with invalid attempt:", attempt)
            return

        # Verify the result came from the currently assigned worker address
        expected_address = task.get("target_address")

        if not expected_address or tuple(addr) != tuple(expected_address):
            print("Rejected task result from unexpected worker address:", addr)
            return

        # Cancel timeout monitoring after receiving a valid result
        timeout_task = task.get("timeout_task")

        if timeout_task and not timeout_task.done():
            timeout_task.cancel()

        # Update task status
        if status == "success":
            task["status"] = "SUCCESS"
        else:
            task["status"] = "FAILED"

        task["result"] = message.get("result")

        print("\n========== TASK COMPLETED ==========")
        print("Task ID:", task_id)
        print("Task Name:", task["task_name"])
        print("Target Node:", task["target_node"])
        print("Attempts:", task["attempts"])
        print("Status:", task["status"])
        print("Result:", task["result"])
        print("====================================")

    # ---------------------------------
    # DISPLAY TASKS
    # ---------------------------------

    def show_pending_tasks(self):

        print("\n========== TASK STATUS ==========")

        if not self.pending_tasks:
            print("No tasks scheduled.")
            return

        for task_id, task in self.pending_tasks.items():

            print("\nTask ID:", task_id)
            print("Task Name:", task["task_name"])
            print("Target Node:", task["target_node"])
            print("Attempts:", task["attempts"])
            print("Status:", task["status"])

        print("=================================")
