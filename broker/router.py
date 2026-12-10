
import time
import psutil

from network.heartbeat import HEARTBEAT_TIMEOUT


class LoadBalancer:

    def __init__(self, node):
        self.node = node

    def get_local_resources(self):

        address = None

        if self.node.transport:
            address = self.node.transport.get_extra_info("sockname")

        return {
            "node_id": self.node.node_id,
            "node_name": self.node.node_name,
            "address": address,
            "cpu": psutil.cpu_percent(interval=None),
            "ram": psutil.virtual_memory().percent
        }

    def get_available_nodes(self, excluded_node_ids=None):

        excluded_node_ids = set(excluded_node_ids or [])
        nodes = []

        # Include current node if it is not excluded
        local = self.get_local_resources()

        if (
            local["node_id"] not in excluded_node_ids
            and local["address"] is not None
        ):
            nodes.append(local)

        current_time = time.monotonic()
        heartbeat_manager = self.node.heartbeat_manager

        for node_id, resource in self.node.peer_resources.items():

            if node_id in excluded_node_ids:
                continue

            last_seen = heartbeat_manager.last_seen.get(node_id)

            if last_seen is None:
                continue

            if current_time - last_seen > HEARTBEAT_TIMEOUT:
                continue

            cpu = resource.get("cpu")
            ram = resource.get("ram")
            address = resource.get("address")

            try:
                cpu = float(cpu)
                ram = float(ram)
            except (TypeError, ValueError):
                continue

            if not (0 <= cpu <= 100 and 0 <= ram <= 100):
                continue

            if not isinstance(address, (tuple, list)):
                continue

            if len(address) != 2:
                continue

            nodes.append({
                "node_id": node_id,
                "node_name": resource.get("node_name"),
                "address": tuple(address),
                "cpu": cpu,
                "ram": ram
            })

        return nodes

    def select_best_node(self, excluded_node_ids=None):

        nodes = self.get_available_nodes(excluded_node_ids)

        if not nodes:
            print("No available nodes.")
            return None

        available_nodes = [
            node for node in nodes
            if node["cpu"] < 90 and node["ram"] < 90
        ]

        if not available_nodes:
            print("All nodes are overloaded.")
            return None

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
