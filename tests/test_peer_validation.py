from projects.kademlia_node import KademliaNode

node = KademliaNode("ValidationTest")

valid_peer_id = "a" * 40

# Valid address should be accepted
node.add_peer(valid_peer_id, ("127.0.0.1", 9002))

assert any(
    peer["node_id"] == valid_peer_id
    for peer in node.get_all_peers()
)

print("PASS: Valid peer address accepted.")

# Invalid addresses should be rejected
invalid_addresses = [
    None,
    "127.0.0.1",
    ("", 9002),
    ("127.0.0.1", 0),
    ("127.0.0.1", 65536),
    ("127.0.0.1", "9002"),
    ("127.0.0.1", True),
    ("127.0.0.1", 9002, "extra")
]

for index, address in enumerate(invalid_addresses):

    peer_id = format(index + 1, "040x")

    node.add_peer(peer_id, address)

    assert not any(
        peer["node_id"] == peer_id
        for peer in node.get_all_peers()
    )

print("PASS: All invalid peer addresses rejected.")
