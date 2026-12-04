
import psutil


class LoadBalancer:

    def __init__(self, node):

        self.node = node

    # Get local node resources
    def get_local_resources(self):

        return {
            "node_id": self.node.node_id,
            "node_name": self.node.node_name,
            "address": (
                self.node.transport.get_extra_info("sockname")
                if self.node.transport else None
            ),
            "cpu": psutil.cpu_percent(interval=None),
            "ram": psutil.virtual_memory().percent
        }

    # Collect resources from all available nodes
    def get_available_nodes(self):

        nodes = []

        # Add current node
        local = self.get_local_resources()
        nodes.append(local)

        # Add discovered peer resources
        for node_id, resource in self.node.peer_resources.items():

            cpu = resource.get("cpu")
            ram = resource.get("ram")

            if cpu is None or ram is None:
                continue

            nodes.append({
                "node_id": node_id,
                "node_name": resource.get("node_name"),
                "address": resource.get("address"),
                "cpu": float(cpu),
                "ram": float(ram)
            })

        return nodes

    # Select the node with the lowest resource usage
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
        print("Available nodes:")

        for node in available_nodes:
            print(
                f"{node['node_name']}: "
                f"CPU={node['cpu']}%, "
                f"RAM={node['ram']}%"
            )

        print("\nSelected Node:", best_node["node_name"])
        print("===================================")

        return best_node
