# MeshWeaver
### Peer-to-Peer Asynchronous Task Broker

## Overview

MeshWeaver is a Python-based Peer-to-Peer (P2P) asynchronous task broker designed to distribute computational tasks across multiple network nodes.

It uses Python's `asyncio` framework and UDP communication to enable asynchronous networking, decentralized peer discovery, and distributed task execution.

The system implements Kademlia-based peer discovery and routing, resource-aware worker selection, task scheduling, heartbeat monitoring, worker failover, and cryptographic verification of task requests.

## Key Features

### Peer-to-Peer Networking
- Asynchronous UDP communication between nodes.
- Kademlia-based peer discovery and routing.
- Bootstrap-based node joining.
- Automatic resource gossip between peers.

### Resource Monitoring and Scheduling
- CPU and memory resource monitoring.
- Heartbeat-based node availability monitoring.
- Resource-aware worker selection.
- Asynchronous task scheduling and load balancing.

### Task Execution and Fault Tolerance
- Remote task execution.
- Task timeout and retry handling.
- Worker failover when a worker becomes unavailable.
- Duplicate task protection and cached results.
- Task result validation and error handling.

### Security and Validation
- Ed25519 digital signature verification.
- Timestamp and nonce-based replay protection.
- Peer address validation.
- Incoming message and task argument validation.

## Architecture

```text
                 MeshWeaver Network
                         |
          +--------------+--------------+
          |              |              |
        Node 1         Node 2         Node 3
          |              |              |
          +--------------+--------------+
                         |
              Kademlia Peer Discovery
                         |
              Resource Gossip & Heartbeat
                         |
                     Scheduler
                         |
          Router / LoadBalancer (selects worker)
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

| Technology | Purpose |
|---|---|
| Python 3 | Core programming language |
| asyncio | Asynchronous task and network operations |
| UDP | Peer-to-peer communication |
| Kademlia DHT | Decentralized peer discovery and routing |
| JSON | Message serialization |
| cloudpickle | Python object serialization |
| psutil | CPU and memory monitoring |
| cryptography | Cryptographic operations |
| Ed25519 | Digital signature verification |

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

## Component Responsibilities

| Component | Responsibility |
|---|---|
| KademliaNode | Manages node communication, peer discovery, and routing |
| Peer Discovery | Helps nodes discover and validate network peers |
| Router (LoadBalancer) | Selects the best available worker using CPU/memory resource data |
| Scheduler | Sends tasks, monitors timeouts, handles retries, failover and results |
| Task Manager | Executes tasks on worker nodes, validates requests and returns results |
| Heartbeat Manager | Monitors peer availability and resource information |
| Security | Handles signature verification and request validation |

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

### Basic UDP Demonstration

```bash
python main.py
```

This runs the basic local UDP server and client demonstration.

### Starting the Distributed Network

Open three separate terminals in the project directory. Activate the virtual environment in each terminal.

**Terminal 1 – Start the first node**

```bash
python -m projects.kademlia_node --node Node1 --port 9001
```

**Terminal 2 – Start the second node**

```bash
python -m projects.kademlia_node --node Node2 --port 9002 --bootstrap 127.0.0.1:9001
```

**Terminal 3 – Start the third node**

```bash
python -m projects.kademlia_node --node Node3 --port 9003 --bootstrap 127.0.0.1:9001
```

Node1 acts as the initial bootstrap node. Node2 and Node3 join the network through Node1.

After joining, nodes can discover peers and exchange resource information through gossip and heartbeat mechanisms.

Press `Ctrl+C` in each terminal to stop the corresponding node.

### Command-Line Arguments

| Argument | Description |
|---|---|
| `--node` | Specifies the node name |
| `--port` | Specifies the UDP port |
| `--bootstrap` | Optional bootstrap node address |
| `--lookup-name` | Optional peer name to look up; requires `--bootstrap` |

## Running Tests

Run the following commands from the project root directory.

### 1. Check Python Syntax

```bash
python -m compileall -q broker projects network tests
```

### 2. Test Peer Validation

```bash
python -m tests.test_peer_validation
```

### 3. Test Incoming Message Validation

```bash
python -m tests.test_message_validation
```

### 4. Test Security and Signature Verification

```bash
python -m unittest -v tests.test_security
```

### 5. Test Task Scheduling and Failover

```bash
python -m tests.test_scheduler
```

### 6. Check Dependency Consistency

```bash
python -m pip check
```

The tests cover peer validation, malformed messages, digital signatures, task scheduling, worker failover, retries, and request validation.

## Security

MeshWeaver incorporates cryptographic and validation mechanisms to improve the security of task requests.

Implemented security mechanisms include:

- Ed25519 digital signature verification.
- Timestamp validation to reject expired requests.
- Nonce-based replay protection.
- Peer address and message validation.
- Task argument validation.

### Security Considerations

- Private cryptographic keys should never be committed to the repository.
- Run the network between trusted nodes.
- Not every network message is authenticated by these mechanisms.
- Task payloads are deserialized with `cloudpickle`, which can execute arbitrary code if a malicious node sends one.
- Additional production security measures may be required before deployment on untrusted networks.

## Project Objective

The objective of MeshWeaver is to demonstrate distributed computing concepts through asynchronous peer communication, decentralized node discovery, resource-aware task scheduling, remote task execution, fault tolerance, and cryptographic security.

The project demonstrates how multiple independent nodes can coordinate computational work without relying on a single centralized task-processing server.

## License

This project is licensed under the MIT License. See the [LICENSE](LICENSE) file for details.