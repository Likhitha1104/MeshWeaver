
import time
import psutil

from network.heartbeat import HEARTBEAT_TIMEOUT


class LoadBalancer:

    def __init__(self, node):
        self.node = node

    # ---------------------------------
    # GET LOCAL NODE RESOURCES
    # ---------------------------------

    def get_local_resources(self):

        address = None

        if self.node.transport:
            address = self.node.transport.get_extra_info(
                "sockname"
            )

        return {
            "node_id": self.node.node_id,
            "node_name": self.node.node_name,
            "address": address,
            "cpu": psutil.cpu_percent(interval=None),
            "ram": psutil.virtual_memory().percent
        }

    # ---------------------------------
    # COLLECT HEALTHY NODES
    # ---------------------------------

    def get_available_nodes(self):

        nodes = []

        # Include current node
        local = self.get_local_resources()

        nodes.append(local)

        current_time = time.monotonic()

        heartbeat_manager = self.node.heartbeat_manager

        # Check discovered peer resources
        for node_id, resource in self.node.peer_resources.items():

            # Check heartbeat history
            last_seen = heartbeat_manager.last_seen.get(node_id)

            if last_seen is None:
                continue

            # Ignore inactive peers
            if current_time - last_seen > HEARTBEAT_TIMEOUT:
                continue

            cpu = resource.get("cpu")
            ram = resource.get("ram")
            address = resource.get("address")

            # Validate resource information
            try:
                cpu = float(cpu)
                ram = float(ram)
            except (TypeError, ValueError):
                continue

            if not (0 <= cpu <= 100 and 0 <= ram <= 100):
                continue

            if not isinstance(address, tuple) or len(address) != 2:
                continue

            nodes.append({
                "node_id": node_id,
                "node_name": resource.get("node_name"),
                "address": address,
                "cpu": cpu,
                "ram": ram
            })

        return nodes

    # ---------------------------------
    # SELECT BEST NODE
    # ---------------------------------

    def select_best_node(self):

        nodes = self.get_available_nodes()

        if not nodes:
            print("No available nodes.")
            return None

        # Ignore overloaded nodes
        available_nodes = [
            node for node in nodes
            if node["cpu"] < 90 and node["ram"] < 90
        ]

        if not available_nodes:
            print("All nodes are overloaded.")
            return None

        # CPU has higher priority than RAM
        best_node = min(
            available_nodes,
            key=lambda node: (
                0.7 * node["cpu"] +
                0.3 * node["ram"]
            )
        )

        print("\n========== LOAD BALANCER ==========")
        print("Healthy available nodes:")

        for node in available_nodes:

            print(
                f"{node['node_name']}: "
                f"CPU={node['cpu']}%, "
                f"RAM={node['ram']}%"
            )

        print("\nSelected Node:", best_node["node_name"])
        print("===================================")

        return best_node
