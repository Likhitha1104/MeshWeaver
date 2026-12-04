
import json
import uuid
from datetime import datetime, timezone

from broker.router import LoadBalancer


class TaskScheduler:

    def __init__(self, node):

        self.node = node
        self.load_balancer = LoadBalancer(node)

        # Store tasks scheduled by this node
        self.pending_tasks = {}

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

        target_address = selected_node.get("address")

        if not target_address:
            print("Selected node has no valid address.")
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

        try:

            message_data = json.dumps(task_message).encode("utf-8")

            self.node.transport.sendto(
                message_data,
                tuple(target_address)
            )

            self.pending_tasks[task_id] = {
                "task_name": task_name,
                "target_node": selected_node["node_name"],
                "target_address": target_address,
                "status": "SENT"
            }

            print("\n========== TASK SCHEDULER ==========")
            print("Task ID:", task_id)
            print("Task Name:", task_name)
            print("Selected Node:", selected_node["node_name"])
            print("Target Address:", target_address)
            print("Task Status: SENT")
            print("====================================")

            return task_id

        except (TypeError, ValueError, OSError) as error:

            print("Task scheduling failed:", error)
            return None

    # ---------------------------------
    # HANDLE TASK RESULT
    # ---------------------------------

    def handle_result(self, message):

        task_id = message.get("task_id")

        if not isinstance(task_id, str):
            print("Invalid task result received.")
            return

        if task_id not in self.pending_tasks:
            print("Unknown task result received:", task_id)
            return

        task = self.pending_tasks[task_id]

        status = message.get("status")

        if status == "success":
            task["status"] = "SUCCESS"

        else:
            task["status"] = "FAILED"

        task["result"] = message.get("result")

        print("\n========== TASK COMPLETED ==========")
        print("Task ID:", task_id)
        print("Task Name:", task["task_name"])
        print("Target Node:", task["target_node"])
        print("Status:", task["status"])
        print("Result:", task["result"])
        print("====================================")

    # ---------------------------------
    # DISPLAY PENDING TASKS
    # ---------------------------------

    def show_pending_tasks(self):

        print("\n========== PENDING TASKS ==========")

        if not self.pending_tasks:
            print("No tasks scheduled.")
            return

        for task_id, task in self.pending_tasks.items():

            print("\nTask ID:", task_id)
            print("Task Name:", task["task_name"])
            print("Target Node:", task["target_node"])
            print("Status:", task["status"])

        print("===================================")
