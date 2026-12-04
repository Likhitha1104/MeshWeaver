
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
