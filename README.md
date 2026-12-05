# MeshWeaver
### Peer-to-Peer Asynchronous Task Broker

## Overview

MeshWeaver is a Python-based peer-to-peer (P2P) asynchronous task broker. It allows multiple nodes to discover one another, exchange resource information, and distribute tasks across a network.

The project uses Python's asyncio framework and UDP communication to support asynchronous networking and distributed task processing. It also implements Kademlia-based peer discovery and routing.

> Note: Although the original project title uses "Zero-Dependency", the current implementation requires the third-party Python packages listed in requirements.txt.

## Features

- Asynchronous UDP communication between nodes
- Kademlia-based peer discovery and routing
- Node joining through a bootstrap node
- Automatic resource gossip
- CPU and memory resource monitoring
- Heartbeat-based node monitoring
- Remote task execution
- Asynchronous task scheduling
- Resource-aware worker selection and load balancing
- Task timeout and retry handling
- Worker failover when a worker is unavailable
- Duplicate task protection and cached results
- Ed25519 signature verification for task requests
- Timestamp and nonce-based replay protection
- Peer address and incoming message validation

## Technologies Used

- Python
- asyncio
- UDP networking
- Kademlia Distributed Hash Table (DHT)
- JSON
- cloudpickle
- psutil
- cryptography
- Ed25519 digital signatures

## Project Structure

```text
MeshWeaver/
|
|-- broker/
|   |-- router.py
|   |-- scheduler.py
|   |-- security.py
|   |-- task_manager.py
|   |-- __init__.py
|
|-- network/
|   |-- heartbeat.py
|   |-- __init__.py
|
|-- projects/
|   |-- kademlia_node.py
|   |-- peer_discovery.py
|   |-- __init__.py
|
|-- tests/
|   |-- __init__.py
|
|-- client.py
|-- server.py
|-- main.py
|-- test_scheduler.py
|-- test_security.py
|-- test_peer_validation.py
|-- test_message_validation.py
|-- requirements.txt
|-- .gitignore
|-- README.md
```

## Installation

### 1. Clone the repository

```bash
git clone https://github.com/Likhitha1104/Projects.git
cd Projects
```

### 2. Create a virtual environment

```bash
python -m venv .venv
```

### 3. Activate the environment on Windows

```powershell
.venv\Scripts\Activate.ps1
```

### 4. Install dependencies

```bash
python -m pip install -r requirements.txt
```

## Running MeshWeaver

### Basic UDP demonstration

Run:

```bash
python main.py
```

This starts a local UDP server and client. The client sends a message and receives a response.

### Starting the distributed network

Open three separate terminals in the project directory. Activate the virtual environment in each terminal.

**Terminal 1: Start the first node**

```bash
python -m projects.kademlia_node --node Node1 --port 9001
```

**Terminal 2: Start the second node**

```bash
python -m projects.kademlia_node --node Node2 --port 9002 --bootstrap 127.0.0.1:9001
```

**Terminal 3: Start the third node**

```bash
python -m projects.kademlia_node --node Node3 --port 9003 --bootstrap 127.0.0.1:9001
```

Node1 acts as the initial bootstrap node. Node2 and Node3 join the network through Node1.

The nodes start their gossip and heartbeat processes automatically.

Press `Ctrl+C` in a terminal to stop its node.

### Command-line arguments

| Argument | Description |
|---|---|
| `--node` | Required node name |
| `--port` | Required UDP port |
| `--bootstrap` | Optional bootstrap node address |
| `--lookup-name` | Optional name to look up in the network; requires `--bootstrap` |

## Running Tests

Run the following commands from the project root.

### 1. Check Python syntax

```bash
python -m compileall -q broker projects network
```

### 2. Test peer validation

```bash
python test_peer_validation.py
```

### 3. Test incoming message validation

```bash
python test_message_validation.py
```

### 4. Test security and signature verification

```bash
python -m unittest -v test_security.py
```

### 5. Test task scheduling and failover

```bash
python test_scheduler.py
```

## Project Objective

The objective of MeshWeaver is to demonstrate distributed computing concepts through asynchronous peer communication, decentralized node discovery, resource-aware task scheduling, remote task execution, and fault handling.

## Security Note

MeshWeaver includes task request signature verification and replay protection. These mechanisms do not mean that every network message is authenticated. Run the network only between trusted nodes.

## License

No license has been specified yet.
