import asyncio
import time
import uuid
import broker.scheduler as scheduler_module
from broker.security import sign_message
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
        # Trust Node1's public key on both worker nodes
        node2.trusted_peer_keys[node1.node_id] = node1.public_key_hex
        node3.trusted_peer_keys[node1.node_id] = node1.public_key_hex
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

            # WEEK 3: TEST RETRY EXHAUSTION

        print("\n========== RETRY EXHAUSTION TEST ==========")

        # Save the original methods
        original_select_best_node = (
            node1.task_scheduler.load_balancer.select_best_node
        )

        original_handle_message = node3.task_manager.handle_message

        retry_task_id = None

        # Make Node3 ignore only this test task
        def ignore_retry_task(message, addr):

            if message.get("task_id") == retry_task_id:
                print("Node3 ignored retry test task.")
                return

            original_handle_message(message, addr)

        node3.task_manager.handle_message = ignore_retry_task
                # WEEK 3: TEST MAXIMUM RETRY ATTEMPTS

        print("\n========== MAXIMUM RETRY TEST ==========")

        original_select_for_max_test = (
            node1.task_scheduler.load_balancer.select_best_node
        )

        original_timeout = scheduler_module.TASK_TIMEOUT

        # Simulate three different workers
        simulated_workers = [
            {
                "node_id": "simulated-worker-1",
                "node_name": "Worker1",
                "address": ("127.0.0.1", 9101),
                "cpu": 20.0,
                "ram": 20.0
            },
            {
                "node_id": "simulated-worker-2",
                "node_name": "Worker2",
                "address": ("127.0.0.1", 9102),
                "cpu": 25.0,
                "ram": 25.0
            },
            {
                "node_id": "simulated-worker-3",
                "node_name": "Worker3",
                "address": ("127.0.0.1", 9103),
                "cpu": 30.0,
                "ram": 30.0
            }
        ]

        # Select a worker that has not already been attempted
        def select_simulated_worker(excluded_node_ids=None):

            excluded = set(excluded_node_ids or [])

            for worker in simulated_workers:

                if worker["node_id"] not in excluded:
                    return worker

            return None

        try:

            scheduler_module.TASK_TIMEOUT = 1

            node1.task_scheduler.load_balancer.select_best_node = (
                select_simulated_worker
            )

            max_retry_task_id = node1.task_scheduler.schedule_task(
                "add_numbers",
                {"args": [50, 25]}
            )

            if max_retry_task_id is not None:

                # Allow all three attempts to time out
                await asyncio.sleep(3.5)

                max_retry_task = (
                    node1.task_scheduler.pending_tasks[max_retry_task_id]
                )

                print("\n========== MAXIMUM RETRY RESULT ==========")
                print("Task ID:", max_retry_task_id)
                print("Attempts:", max_retry_task["attempts"])
                print("Status:", max_retry_task["status"])
                print("Result:", max_retry_task["result"])
                print("==========================================")

                assert max_retry_task["attempts"] == 3
                assert max_retry_task["status"] == "FAILED"

                print("Maximum retry test PASSED.")

            else:
                raise AssertionError(
                    "Maximum retry test could not be scheduled."
                )

        finally:

            node1.task_scheduler.load_balancer.select_best_node = (
                original_select_for_max_test
            )

            scheduler_module.TASK_TIMEOUT = original_timeout

        # Select Node3 for the first attempt.
        # Return no alternative worker during failover.
        def select_node_for_retry_test(excluded_node_ids=None):

            if excluded_node_ids:
                return None

            return {
                "node_id": node3.node_id,
                "node_name": "Node3",
                "address": ("127.0.0.1", 9003),
                "cpu": 30.0,
                "ram": 30.0
            }

        node1.task_scheduler.load_balancer.select_best_node = (
            select_node_for_retry_test
        )

        # Schedule the task
        retry_task_id = node1.task_scheduler.schedule_task(
            "add_numbers",
            {"args": [50, 25]}
        )

        if retry_task_id is not None:

            # Wait longer than TASK_TIMEOUT (10 seconds)
            await asyncio.sleep(11)

            retry_task = node1.task_scheduler.pending_tasks[retry_task_id]

            print("\n========== RETRY EXHAUSTION RESULT ==========")
            print("Task ID:", retry_task_id)
            print("Attempts:", retry_task["attempts"])
            print("Status:", retry_task["status"])
            print("Result:", retry_task["result"])
            print("=============================================")

        else:
            print("Retry test task could not be scheduled.")

        # Restore original methods
        node1.task_scheduler.load_balancer.select_best_node = (
            original_select_best_node
        )

        node3.task_manager.handle_message = original_handle_message

                # WEEK 3: TEST FAILED FAILOVER SEND

        print("\n========== FAILED FAILOVER SEND TEST ==========")

        original_select_for_send_test = (
            node1.task_scheduler.load_balancer.select_best_node
        )

        original_send_attempt = (
            node1.task_scheduler.send_task_attempt
        )

        original_timeout_for_send_test = scheduler_module.TASK_TIMEOUT

        failed_send_task_id = "failed-send-failover-test"

        failed_send_task = {
            "task_name": "add_numbers",
            "target_node": "Worker1",
            "target_address": ("127.0.0.1", 9101),
            "target_id": "worker-1",
            "status": "SENT",
            "attempts": 1,
            "max_attempts": 3,
            "attempted_nodes": {"worker-1"},
            "message": {},
            "result": None,
            "timeout_task": None
        }

        node1.task_scheduler.pending_tasks[failed_send_task_id] = (
            failed_send_task
        )

        def select_worker_for_send_test(excluded_node_ids=None):

            excluded_node_ids = excluded_node_ids or set()

            if "worker-2" not in excluded_node_ids:
                return {
                    "node_id": "worker-2",
                    "node_name": "Worker2",
                    "address": ("127.0.0.1", 9102)
                }

            if "worker-3" not in excluded_node_ids:
                return {
                    "node_id": "worker-3",
                    "node_name": "Worker3",
                    "address": ("127.0.0.1", 9103)
                }

            return None

        def simulate_send_attempt(task_id, selected_node):

            task = node1.task_scheduler.pending_tasks[task_id]

            task["attempts"] += 1
            task["attempted_nodes"].add(selected_node["node_id"])

            if selected_node["node_id"] == "worker-2":
                raise OSError("Simulated worker send failure.")

            task["target_node"] = selected_node["node_name"]
            task["target_address"] = selected_node["address"]
            task["target_id"] = selected_node["node_id"]
            task["status"] = "SUCCESS"

            print("Simulated successful send to Worker3.")

        try:

            scheduler_module.TASK_TIMEOUT = 0.01

            node1.task_scheduler.load_balancer.select_best_node = (
                select_worker_for_send_test
            )

            node1.task_scheduler.send_task_attempt = (
                simulate_send_attempt
            )

            await node1.task_scheduler.monitor_timeout(
                failed_send_task_id
            )

            assert failed_send_task["attempts"] == 3
            assert failed_send_task["status"] == "SUCCESS"
            assert failed_send_task["target_node"] == "Worker3"

            print("Failed send to Worker2 handled successfully.")
            print("Worker3 selected without waiting for another timeout.")
            print("FAILED FAILOVER SEND TEST PASSED.")

        finally:

            node1.task_scheduler.load_balancer.select_best_node = (
                original_select_for_send_test
            )

            node1.task_scheduler.send_task_attempt = (
                original_send_attempt
            )

            scheduler_module.TASK_TIMEOUT = (
                original_timeout_for_send_test
            )

            node1.task_scheduler.pending_tasks.pop(
                failed_send_task_id, None
            )
        # WEEK 3: TEST DUPLICATE TASK HANDLING

        print("\n========== DUPLICATE TASK TEST ==========")

        duplicate_task_id = "duplicate-test-001"

        duplicate_message = {
            "type": "TASK_REQUEST",
            "task_id": duplicate_task_id,
            "task_name": "add_numbers",
            "payload": {"args": [10, 20]},
            "sender_id": node1.node_id,
            "target_id": node3.node_id,
            "nonce": str(uuid.uuid4()),
            "timestamp": time.time()
        }
        # Sign the duplicate task request
        duplicate_message["signature"] = sign_message(
            duplicate_message,
            node1.private_key
        )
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
        # WEEK 3: TEST UNEXPECTED WORKER RESULT REJECTION
        # WEEK 3: TEST TASK REQUEST VALIDATION

        print("\n========== TASK REQUEST VALIDATION TEST ==========")

        # Temporarily register Node1 as a known peer of Node3
        original_peer = node3.peer_resources.get(node1.node_id)

        node3.peer_resources[node1.node_id] = {
            "node_name": "Node1",
            "address": ("127.0.0.1", 9001),
            "cpu": 20,
            "ram": 30
        }

        # Capture responses instead of sending real UDP messages
        original_send_result = node3.task_manager.send_result
        captured_results = []

        node3.task_manager.send_result = (
            lambda task_id, status, result, addr, attempt=None:
            captured_results.append(
                (task_id, status, result, addr, attempt)
            )
        )

        try:
            # Test 1: Missing sender ID
            node3.task_manager.execute_task(
                {
                    "task_id": "validation-missing-sender",
                    "task_name": "add_numbers",
                    "payload": {"args": [10, 20]},
                    "target_id": node3.node_id
                },
                ("127.0.0.1", 9001)
            )

            assert "validation-missing-sender" not in (
                node3.task_manager.completed_tasks
            )
            print("Test 1 PASSED: Missing sender ID rejected.")

            # Test 2: Invalid sender ID
            node3.task_manager.execute_task(
                {
                    "task_id": "validation-invalid-sender",
                    "task_name": "add_numbers",
                    "payload": {"args": [10, 20]},
                    "sender_id": "invalid-id",
                    "target_id": node3.node_id
                },
                ("127.0.0.1", 9001)
            )

            assert "validation-invalid-sender" not in (
                node3.task_manager.completed_tasks
            )
            print("Test 2 PASSED: Invalid sender ID rejected.")

            # Test 3: Wrong target ID
            node3.task_manager.execute_task(
                {
                    "task_id": "validation-wrong-target",
                    "task_name": "add_numbers",
                    "payload": {"args": [10, 20]},
                    "sender_id": node1.node_id,
                    "target_id": node1.node_id
                },
                ("127.0.0.1", 9001)
            )

            assert "validation-wrong-target" not in (
                node3.task_manager.completed_tasks
            )
            print("Test 3 PASSED: Wrong target ID rejected.")

            # Test 4: Sender address mismatch
            node3.task_manager.execute_task(
                {
                    "task_id": "validation-wrong-address",
                    "task_name": "add_numbers",
                    "payload": {"args": [10, 20]},
                    "sender_id": node1.node_id,
                    "target_id": node3.node_id
                },
                ("127.0.0.1", 9999)
            )

            assert "validation-wrong-address" not in (
                node3.task_manager.completed_tasks
            )
            print("Test 4 PASSED: Sender address mismatch rejected.")

            # Test 5: Valid sender and target with a valid signature
            valid_message = {
                "task_id": "validation-valid-request",
                "task_name": "add_numbers",
                "payload": {"args": [10, 20]},
                "sender_id": node1.node_id,
                "target_id": node3.node_id,
                "nonce": "12345678-1234-1234-1234-123456789012",
                "timestamp": time.time()
            }

            valid_message["signature"] = sign_message(
                valid_message,
                node1.private_key
            )

            node3.task_manager.execute_task(
                valid_message,
                ("127.0.0.1", 9001)
            )

            assert (
                node3.task_manager.completed_tasks[
                    "validation-valid-request"
                ] == 30
            )

            assert captured_results[-1][1] == "success"
            assert captured_results[-1][2] == 30

            print("Test 5 PASSED: Valid request accepted.")
                        # Test 6: Expired timestamp is rejected
            expired_message = {
                "task_id": "validation-expired-request",
                "task_name": "add_numbers",
                "payload": {"args": [10, 20]},
                "sender_id": node1.node_id,
                "target_id": node3.node_id,
                "nonce": "22345678-1234-1234-1234-123456789012",
                "timestamp": time.time() - 600
            }

            expired_message["signature"] = sign_message(
                expired_message,
                node1.private_key
            )

            node3.task_manager.execute_task(
                expired_message,
                ("127.0.0.1", 9001)
            )

            assert "validation-expired-request" not in (
                node3.task_manager.completed_tasks
            )

            print("Test 6 PASSED: Expired request rejected.")

            # Test 7: Reused nonce is rejected
            replay_message = {
                "task_id": "validation-replayed-request",
                "task_name": "add_numbers",
                "payload": {"args": [10, 20]},
                "sender_id": node1.node_id,
                "target_id": node3.node_id,
                "nonce": valid_message["nonce"],
                "timestamp": time.time()
            }

            replay_message["signature"] = sign_message(
                replay_message,
                node1.private_key
            )

            node3.task_manager.execute_task(
                replay_message,
                ("127.0.0.1", 9001)
            )

            assert "validation-replayed-request" not in (
                node3.task_manager.completed_tasks
            )

            print("Test 7 PASSED: Reused nonce rejected.")
            print("TASK REQUEST VALIDATION TEST PASSED.")

        finally:
            node3.task_manager.send_result = original_send_result

            if original_peer is None:
                node3.peer_resources.pop(node1.node_id, None)
            else:
                node3.peer_resources[node1.node_id] = original_peer
        print("\n========== RESULT SENDER VALIDATION TEST ==========")

        validation_task_id = "wrong-worker-test-001"

        node1.task_scheduler.pending_tasks[validation_task_id] = {
            "task_name": "add_numbers",
            "target_node": "Node3",
            "target_address": ("127.0.0.1", 9003),
            "target_id": node3.node_id,
            "status": "SENT",
            "attempts": 1,
            "timeout_task": None,
            "result": None
        }

        fake_result = {
            "task_id": validation_task_id,
            "status": "success",
            "result": 30,
            "sender_id": node3.node_id,
            "attempt": 1
        }

        # Send result from an unexpected address
        node1.task_scheduler.handle_result(
            fake_result,
            ("127.0.0.1", 9004)
        )

        task = node1.task_scheduler.pending_tasks[validation_task_id]

        assert task["status"] == "SENT"
        print("Unexpected worker result rejected successfully.")
                # Test rejection of an incorrect worker ID
        wrong_sender_result = fake_result.copy()
        wrong_sender_result["sender_id"] = node1.node_id

        node1.task_scheduler.handle_result(
            wrong_sender_result,
            ("127.0.0.1", 9003)
        )

        assert task["status"] == "SENT"
        print("Incorrect worker ID rejected successfully.")

        # Test rejection of an incorrect attempt number
        wrong_attempt_result = fake_result.copy()
        wrong_attempt_result["attempt"] = 2

        node1.task_scheduler.handle_result(
            wrong_attempt_result,
            ("127.0.0.1", 9003)
        )

        assert task["status"] == "SENT"
        print("Incorrect task attempt rejected successfully.")

        # Send result from the correct worker
        node1.task_scheduler.handle_result(
            fake_result,
            ("127.0.0.1", 9003)
        )

        assert task["status"] == "SUCCESS"
        assert task["result"] == 30

        print("Correct worker result accepted successfully.")
        print("RESULT SENDER VALIDATION TEST PASSED.")
        print("===================================================")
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
