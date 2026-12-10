# MeshWeaver
### Peer-to-Peer Asynchronous Task Broker

## Overview

MeshWeaver is a Python-based Peer-to-Peer (P2P) asynchronous task broker that enables multiple nodes to discover one another, exchange resource information, and distribute computational tasks across a network.

The project uses Python's asyncio framework and UDP communication to support asynchronous networking and distributed task processing. It implements Kademlia-based peer discovery and routing, resource-aware task scheduling, worker failover, and cryptographic verification of task requests.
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
- Ed25519 digital signature verification
- Timestamp and nonce-based replay protection
- Peer address and incoming message validation

## Architecture

```text
                  MeshWeaver Network
                         |
          +--------------+--------------+
          |              |              |
       Node 1          Node 2          Node 3
          |              |              |
          +--------------+--------------+
                         |
              Kademlia Peer Discovery
                         |
              Resource Gossip & Heartbeat
                         |
                  Task Scheduler
                         |
                   Task Manager
                         |
              Task Validation & Security
                         |
                  Remote Execution
                         |
                    Task Result
```

## Technologies Used

- Python 3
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
|   |-- test_message_validation.py
|   |-- test_peer_validation.py
|   |-- test_scheduler.py
|   |-- test_security.py
|   |-- __init__.py
|
|-- client.py
|-- server.py
|-- main.py
|-- requirements.txt
|-- LICENSE
|-- .gitignore
|-- README.md
```

## Installation

### 1. Clone the repository

```bash
git clone https://github.com/Likhitha1104/MeshWeaver.git
cd MeshWeaver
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

```bash
python main.py
```

This starts a local UDP server and client demonstration.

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

Node1 acts as the initial bootstrap node. Node2 and Node3 join through Node1.

The nodes automatically start their gossip and heartbeat processes.

Press Ctrl+C in a terminal to stop its node.

### Command-line arguments

| Argument | Description |
|---|---|
| `--node` | Required node name |
| `--port` | Required UDP port |
| `--bootstrap` | Optional bootstrap node address |
| `--lookup-name` | Optional name to look up; requires `--bootstrap` |

## Running Tests

Run these commands from the project root.

### 1. Check Python syntax

```bash
python -m compileall -q broker projects network tests
```

### 2. Test peer validation

```bash
python -m tests.test_peer_validation
```

### 3. Test incoming message validation

```bash
python -m tests.test_message_validation
```

### 4. Test security and signature verification

```bash
python -m unittest -v tests.test_security
```

### 5. Test task scheduling and failover

```bash
python -m tests.test_scheduler
```

## Security

MeshWeaver implements Ed25519 signature verification and timestamp- and nonce-based replay protection for task requests.

Additional validation checks help reject malformed messages, invalid peer addresses, and invalid task arguments.

Security considerations:

- Run the network between trusted nodes.
- Protect private cryptographic keys.
- Not every network message is authenticated by these mechanisms.

## Project Objective

The objective of MeshWeaver is to demonstrate distributed computing concepts through asynchronous peer communication, decentralized node discovery, resource-aware task scheduling, remote task execution, fault tolerance, and security validation.

## License

This project is licensed under the MIT License. See the LICENSE file for details.