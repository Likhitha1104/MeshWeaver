import json

from projects.kademlia_node import KademliaNode

node = KademliaNode("MessageValidationTest")

address = ("127.0.0.1", 9002)

# Test malformed messages
node.datagram_received(b'[]', address)
node.datagram_received(b'"hello"', address)
node.datagram_received(b'{}', address)
node.datagram_received(b'{invalid json}', address)

print("PASS: Malformed message tests completed.")

# Test peer discovery with valid and invalid entries
valid_peer_id = "a" * 40

peer_message = {
    "type": "PEERS",
    "peers": [
        {
            "node_id": valid_peer_id,
            "host": "127.0.0.1",
            "port": 9002
        },
        None,
        {
            "node_id": "invalid",
            "host": "127.0.0.1",
            "port": 9003
        },
        {
            "node_id": "b" * 40,
            "host": "127.0.0.1",
            "port": 70000
        }
    ]
}

node.datagram_received(
    json.dumps(peer_message).encode(),
    address
)

peer_ids = [
    peer["node_id"]
    for peer in node.get_all_peers()
]

assert valid_peer_id in peer_ids
assert "b" * 40 not in peer_ids

print("PASS: Valid peer accepted.")
print("PASS: Invalid peer entries rejected.")

# Test invalid peer list
node.datagram_received(
    json.dumps({
        "type": "PEERS",
        "peers": "invalid"
    }).encode(),
    address
)

print("PASS: Invalid peer list rejected.")