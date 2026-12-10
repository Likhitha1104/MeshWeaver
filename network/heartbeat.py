
import asyncio
import time


# Heartbeat configuration
HEARTBEAT_INTERVAL = 5
HEARTBEAT_TIMEOUT = 15


class HeartbeatManager:

    def __init__(self, node):

        self.node = node

        # Store last heartbeat time for each peer
        self.last_seen = {}

    # ---------------------------------
    # SEND HEARTBEAT
    # ---------------------------------

    def send_heartbeat(self):

        peers = self.node.get_all_peers()

        message = {
            "type": "HEARTBEAT",
            "node_id": self.node.node_id,
            "node_name": self.node.node_name,
            "timestamp": time.time()
        }

        for peer in peers:

            self.node.send_message(
                message,
                peer["address"]
            )

        print(
            f"\nHeartbeat sent to {len(peers)} peers."
        )

    # ---------------------------------
    # RECEIVE HEARTBEAT
    # ---------------------------------

    def handle_message(self, message, addr):

        peer_id = message.get("node_id")

        if not isinstance(peer_id, str):
            return

        if peer_id == self.node.node_id:
            return

        # Validate and register peer
        self.node.add_peer(peer_id, addr)

        # Record last heartbeat time
        self.last_seen[peer_id] = time.monotonic()

        print("\n========== HEARTBEAT RECEIVED ==========")
        print("Peer:", message.get("node_name"))
        print("Address:", addr)
        print("Last seen:", time.strftime("%H:%M:%S"))
        print("========================================")

    # ---------------------------------
    # REMOVE INACTIVE PEERS
    # ---------------------------------

    def remove_inactive_peers(self):

        current_time = time.monotonic()

        inactive_peers = []

        for peer_id, last_time in list(self.last_seen.items()):

            if current_time - last_time > HEARTBEAT_TIMEOUT:

                inactive_peers.append(peer_id)

        for peer_id in inactive_peers:

            print("\nInactive peer detected!")
            print("Peer ID:", peer_id)

            # Remove peer from routing table
            for bucket in self.node.routing_table.values():

                bucket[:] = [
                    peer for peer in bucket
                    if peer["node_id"] != peer_id
                ]

            # Remove peer resource information
            self.node.peer_resources.pop(
                peer_id,
                None
            )

            # Remove heartbeat record
            self.last_seen.pop(
                peer_id,
                None
            )

            print("Peer removed from routing table.")

    # ---------------------------------
    # AUTOMATIC HEARTBEAT LOOP
    # ---------------------------------

    async def heartbeat_loop(self):

        print("\nHeartbeat monitoring started.")

        while True:

            self.send_heartbeat()

            self.remove_inactive_peers()

            await asyncio.sleep(
                HEARTBEAT_INTERVAL
            )
