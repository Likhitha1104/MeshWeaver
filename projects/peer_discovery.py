
import asyncio
import json
import argparse


class PeerDiscoveryNode(asyncio.DatagramProtocol):

    def __init__(self, node_id):
        self.node_id = node_id
        self.transport = None

        # Store discovered peer addresses
        self.peers = set()

    # Called when the UDP node starts
    def connection_made(self, transport):
        self.transport = transport

        address = transport.get_extra_info("sockname")

        print(f"\nNode {self.node_id} is running.")
        print(f"Listening on port: {address[1]}")

    # Send messages to another node
    def send_message(self, message, address):
        data = json.dumps(message).encode()
        self.transport.sendto(data, address)

    # Receive messages from other nodes
    def datagram_received(self, data, addr):

        try:
            message = json.loads(data.decode())

        except (json.JSONDecodeError, UnicodeDecodeError):
            print("Invalid message received.")
            return

        message_type = message.get("type")

        # Handle JOIN request
        if message_type == "JOIN":

            peer_id = message.get("node_id")

            if not peer_id or peer_id == self.node_id:
                return

            # Add the joining node to peer list
            self.peers.add(addr)

            print(
                f"\nNew peer discovered: {peer_id} at {addr}"
            )

            # Prepare the existing peer list
            peer_list = []

            for peer_address in self.peers:
                peer_list.append({
                    "host": peer_address[0],
                    "port": peer_address[1]
                })

            # Include this node's address
            own_address = self.transport.get_extra_info(
                "sockname"
            )

            peer_list.append({
                "host": own_address[0],
                "port": own_address[1]
            })

            # Send peer information to joining node
            response = {
                "type": "PEERS",
                "node_id": self.node_id,
                "peers": peer_list
            }

            self.send_message(response, addr)

            # Notify existing peers about the new node
            for peer_address in list(self.peers):

                if peer_address != addr:

                    notification = {
                        "type": "JOIN",
                        "node_id": peer_id
                    }

                    self.send_message(
                        notification,
                        peer_address
                    )

        # Handle peer list response
        elif message_type == "PEERS":

            discovered_peers = message.get("peers", [])

            # Get this node's own address
            own_address = self.transport.get_extra_info(
                "sockname"
            )

            for peer in discovered_peers:

                peer_address = (
                    peer["host"],
                    peer["port"]
                )

                # Avoid adding itself as a peer
                if peer_address == own_address:
                    continue

                if peer_address not in self.peers:

                    self.peers.add(peer_address)

                    print(
                        f"Discovered peer: {peer_address}"
                    )

        # Handle PING request
        elif message_type == "PING":

            response = {
                "type": "PONG",
                "node_id": self.node_id
            }

            self.send_message(response, addr)

        # Handle PONG response
        elif message_type == "PONG":

            print(f"Peer {addr} is alive.")

    # Display discovered peers
    def print_peers(self):

        print(
            f"\nNode {self.node_id} - Discovered Peers:"
        )

        if not self.peers:
            print("No peers discovered yet.")

        else:
            for peer in sorted(self.peers):
                print(peer)


async def main():

    parser = argparse.ArgumentParser(
        description="MeshWeaver Peer Discovery"
    )

    parser.add_argument(
        "--node",
        required=True,
        help="Node name"
    )

    parser.add_argument(
        "--port",
        type=int,
        required=True,
        help="UDP port"
    )

    parser.add_argument(
        "--bootstrap",
        help="Bootstrap peer address (example: 127.0.0.1:9001)"
    )

    args = parser.parse_args()

    if not (1 <= args.port <= 65535):
        parser.error("Port must be between 1 and 65535.")

    loop = asyncio.get_running_loop()

    # Start the UDP node
    transport, node = await loop.create_datagram_endpoint(
        lambda: PeerDiscoveryNode(args.node),
        local_addr=("127.0.0.1", args.port)
    )

    # Join an existing network
    if args.bootstrap:

        try:
            host, port = args.bootstrap.rsplit(":", 1)
            bootstrap_address = (host, int(port))

            join_message = {
                "type": "JOIN",
                "node_id": args.node
            }

            node.send_message(
                join_message,
                bootstrap_address
            )

            print(
                f"Node {args.node} is joining through "
                f"{bootstrap_address}"
            )

        except ValueError:
            print("Invalid bootstrap address.")

            transport.close()
            return

    try:

        while True:
            await asyncio.sleep(10)
            node.print_peers()

    except asyncio.CancelledError:
        pass

    finally:
        transport.close()


if __name__ == "__main__":
    asyncio.run(main())
