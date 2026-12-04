
import asyncio

import broker.scheduler as scheduler_module
from projects.kademlia_node import KademliaNode


async def main():

    # Short timeout for testing
    scheduler_module.TASK_TIMEOUT = 10

    loop = asyncio.get_running_loop()

    # Create three nodes
    transport1, node1 = await loop.create_datagram_endpoint(
        lambda: KademliaNode("Node1"),
        local_addr=("127.0.0.1", 9001)
    )

    transport2, node2 = await loop.create_datagram_endpoint(
        lambda: KademliaNode("Node2"),
        local_addr=("127.0.0.1", 9002)
    )

    transport3, node3 = await loop.create_datagram_endpoint(
        lambda: KademliaNode("Node3"),
        local_addr=("127.0.0.1", 9003)
    )

    background_tasks = []

    try:

        # Discover Node2 and Node3
        node1.send_message(
            {
                "type": "JOIN",
                "node_id": node1.node_id
            },
            ("127.0.0.1", 9002)
        )

        node1.send_message(
            {
                "type": "JOIN",
                "node_id": node1.node_id
            },
            ("127.0.0.1", 9003)
        )

        # Start heartbeat monitoring
        # Gossip is disabled here to preserve controlled test resources
        for node in (node1, node3):
        
            background_tasks.append(
                asyncio.create_task(
                    node.heartbeat_manager.heartbeat_loop()
                )
            )

        print("\nWaiting for peer discovery...")

        await asyncio.sleep(2)

        # Controlled resource information
        node1.peer_resources[node2.node_id] = {
            "node_name": "Node2",
            "address": ("127.0.0.1", 9002),
            "cpu": 0.0,
            "ram": 0.0
        }

        node1.peer_resources[node3.node_id] = {
            "node_name": "Node3",
            "address": ("127.0.0.1", 9003),
            "cpu": 30.0,
            "ram": 30.0
        }

        # Mark both peers as recently alive
        now = loop.time()

        node1.heartbeat_manager.last_seen[node2.node_id] = now
        node1.heartbeat_manager.last_seen[node3.node_id] = now

        print("\n========== SIMULATING NODE FAILURE ==========")
        print("Stopping Node2...")
        print("Node3 will remain available.")
        print("=============================================")

        # Simulate Node2 crashing
        transport2.close()

        await asyncio.sleep(0.5)

        # Schedule task
        print("\n========== FAILOVER TASK TEST ==========")
        # Keep Node1 as the coordinator, not a worker
        node1.task_scheduler.load_balancer.get_local_resources = lambda: {
            "node_id": node1.node_id,
            "node_name": "Node1",
            "address": ("127.0.0.1", 9001),
            "cpu": 95.0,
            "ram": 95.0
        }
        task_id = node1.task_scheduler.schedule_task(
            "add_numbers",
            {"args": [10, 20]}
        )

        if task_id is None:
           return


# Wait for timeout and automatic reassignment
        await asyncio.sleep(15)

        print("\n========== FINAL TASK STATUS ==========")

        task = node1.task_scheduler.pending_tasks[task_id]

        print("Task ID:", task_id)
        print("Task Name:", task["task_name"])
        print("Final Worker:", task["target_node"])
        print("Attempts:", task["attempts"])
        print("Status:", task["status"])
        print("Result:", task["result"])

        print("=======================================")
                # WEEK 3: TEST UNSUPPORTED TASK HANDLING

        print("\n========== ERROR HANDLING TEST ==========")

        error_task_id = node1.task_scheduler.schedule_task(
            "unknown_task",
            {"args": [10, 20]}
        )

        await asyncio.sleep(2)

        error_task = node1.task_scheduler.pending_tasks[error_task_id]

        print("\n========== ERROR TASK STATUS ==========")
        print("Task ID:", error_task_id)
        print("Task Name:", error_task["task_name"])
        print("Status:", error_task["status"])
        print("Result:", error_task["result"])
        print("=======================================")
                # WEEK 3: TEST INVALID TASK ARGUMENTS

        print("\n========== INVALID ARGUMENT TEST ==========")

        invalid_task_id = node1.task_scheduler.schedule_task(
            "add_numbers",
            {"args": ["ten", 20]}
        )

        await asyncio.sleep(2)

        invalid_task = node1.task_scheduler.pending_tasks[invalid_task_id]

        print("\n========== INVALID TASK STATUS ==========")
        print("Task ID:", invalid_task_id)
        print("Task Name:", invalid_task["task_name"])
        print("Status:", invalid_task["status"])
        print("Result:", invalid_task["result"])
        print("==========================================")
                # WEEK 3: TEST INVALID ARGUMENT FORMAT

        print("\n========== INVALID ARGUMENT FORMAT TEST ==========")

        malformed_task_id = node1.task_scheduler.schedule_task(
            "add_numbers",
            {"args": "10,20"}
        )

        await asyncio.sleep(2)

        malformed_task = node1.task_scheduler.pending_tasks[malformed_task_id]

        print("\n========== MALFORMED TASK STATUS ==========")
        print("Task ID:", malformed_task_id)
        print("Task Name:", malformed_task["task_name"])
        print("Status:", malformed_task["status"])
        print("Result:", malformed_task["result"])
        print("==========================================")
                # WEEK 3: TEST DUPLICATE TASK HANDLING

        print("\n========== DUPLICATE TASK TEST ==========")

        duplicate_task_id = "duplicate-test-001"

        duplicate_message = {
            "type": "TASK_REQUEST",
            "task_id": duplicate_task_id,
            "task_name": "add_numbers",
            "payload": {"args": [10, 20]}
        }

        # Send the task for the first time
        node1.send_message(
            duplicate_message,
            ("127.0.0.1", 9003)
        )

        await asyncio.sleep(1)

        # Send the same task ID again
        node1.send_message(
            duplicate_message,
            ("127.0.0.1", 9003)
        )

        await asyncio.sleep(2)

        print("\n========== DUPLICATE TASK RESULT ==========")
        print("Task ID:", duplicate_task_id)
        print(
            "Cached Result:",
            node3.task_manager.completed_tasks.get(duplicate_task_id)
        )
        print("===========================================")
    finally:

        for task in background_tasks:
            task.cancel()

        await asyncio.gather(
            *background_tasks,
            return_exceptions=True
        )

        transport1.close()
        transport3.close()
        transport2.close()


if __name__ == "__main__":
    asyncio.run(main())
