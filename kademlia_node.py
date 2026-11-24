
import asyncio
import json
import argparse
import hashlib


# Maximum number of peers stored in each bucket
K = 20


class KademliaNode(asyncio.DatagramProtocol):

    def __init__(self, node_name):

        self.node_name = node_name

        # Generate a 160-bit node ID using SHA-1
        self.node_id = hashlib.sha1(
            node_name.encode()
        ).hexdigest()

        self.node_id_int = int(self.node_id, 16)

        self.transport = None

        # Kademlia routing buckets
        self.routing_table = {
            i: [] for i in range(160)
        }

        print(f"Node ID: {self.node_id}")

    def connection_made(self, transport):

        self.transport = transport

        address = transport.get_extra_info("sockname")

        print(f"\nNode {self.node_name} is running.")
        print(f"Listening on port: {address[1]}")

    # Calculate XOR distance
    def calculate_distance(self, peer_id):

        peer_id_int = int(peer_id, 16)

        return self.node_id_int ^ peer_id_int

    # Calculate the appropriate Kademlia bucket
    def calculate_bucket(self, peer_id):

        distance = self.calculate_distance(peer_id)

        if distance == 0:
            return None

        return distance.bit_length() - 1

    # Add a peer to the routing table
    def add_peer(self, peer_id, address):

        if peer_id == self.node_id:
            return

        bucket_index = self.calculate_bucket(peer_id)

        if bucket_index is None:
            return

        bucket = self.routing_table[bucket_index]

        # Avoid duplicate entries
        for peer in bucket:

            if peer["node_id"] == peer_id:
                peer["address"] = address
                return

        # Respect bucket capacity
        if len(bucket) < K:

            bucket.append({
                "node_id": peer_id,
                "address": address
            })

            distance = self.calculate_distance(peer_id)

            print("\nNew peer added to routing table.")
            print(f"Peer address: {address}")
            print(f"XOR distance: {distance}")
            print(f"Bucket index: {bucket_index}")

        else:

            print(
                f"Bucket {bucket_index} is full. "
                "Peer not added."
            )

    # Send JSON messages
    def send_message(self, message, address):

        data = json.dumps(message).encode()

        self.transport.sendto(data, address)

    # Receive messages
    def datagram_received(self, data, addr):

        try:

            message = json.loads(data.decode())

            message_type = message.get("type")

            # Handle JOIN requests
            if message_type == "JOIN":

                peer_id = message.get("node_id")

                if not peer_id:
                    return

                self.add_peer(peer_id, addr)

                # Prepare known peers
                peer_list = []

                own_address = self.transport.get_extra_info(
                    "sockname"
                )

                peer_list.append({
                    "node_id": self.node_id,
                    "host": own_address[0],
                    "port": own_address[1]
                })

                for bucket in self.routing_table.values():

                    for peer in bucket:

                        peer_list.append({
                            "node_id": peer["node_id"],
                            "host": peer["address"][0],
                            "port": peer["address"][1]
                        })

                response = {
                    "type": "PEERS",
                    "peers": peer_list
                }

                self.send_message(response, addr)

            # Handle peer list
            elif message_type == "PEERS":

                for peer in message.get("peers", []):

                    peer_address = (
                        peer["host"],
                        peer["port"]
                    )

                    self.add_peer(
                        peer["node_id"],
                        peer_address
                    )

        except (
            json.JSONDecodeError,
            UnicodeDecodeError,
            ValueError,
            KeyError,
            TypeError
        ) as error:

            print(f"Invalid message: {error}")

    # Display routing table
    def print_routing_table(self):

        print(
            f"\n========== NODE {self.node_name} "
            "ROUTING TABLE =========="
        )

        found_peers = False

        for bucket_index, bucket in self.routing_table.items():

            if bucket:

                found_peers = True

                print(f"\nBucket {bucket_index}:")

                for peer in bucket:

                    print(
                        f"Node ID: {peer['node_id']}"
                    )

                    print(
                        f"Address: {peer['address']}"
                    )

        if not found_peers:
            print("No peers in routing table.")

        print("\n================================")


async def main():

    parser = argparse.ArgumentParser(
        description="MeshWeaver Kademlia Node"
    )

    parser.add_argument(
        "--node",
        required=True
    )

    parser.add_argument(
        "--port",
        type=int,
        required=True
    )

    parser.add_argument(
        "--bootstrap",
        help="Bootstrap address, e.g. 127.0.0.1:9101"
    )

    args = parser.parse_args()

    if not 1 <= args.port <= 65535:
        parser.error("Port must be between 1 and 65535.")

    loop = asyncio.get_running_loop()

    transport, node = await loop.create_datagram_endpoint(
        lambda: KademliaNode(args.node),
        local_addr=("127.0.0.1", args.port)
    )

    # Join an existing network
    if args.bootstrap:

        try:

            host, port = args.bootstrap.rsplit(":", 1)

            bootstrap_address = (
                host,
                int(port)
            )

            join_message = {
                "type": "JOIN",
                "node_id": node.node_id
            }

            node.send_message(
                join_message,
                bootstrap_address
            )

            print(
                f"\nJoining network through "
                f"{bootstrap_address}"
            )

        except ValueError:

            print("Invalid bootstrap address.")

            transport.close()
            return

    try:

        while True:

            await asyncio.sleep(10)

            node.print_routing_table()

    except KeyboardInterrupt:

        print("Stopping node.")

    finally:

        transport.close()


if __name__ == "__main__":

    asyncio.run(main())
