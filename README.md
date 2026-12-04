# MeshWeaver
### Zero-Dependency P2P Async Task Broker

## Overview

MeshWeaver is a Peer-to-Peer (P2P) asynchronous task broker designed to support communication between distributed nodes, peer discovery, and remote task execution.

The project uses Python's asyncio framework for asynchronous communication and implements peer discovery and Kademlia-based Distributed Hash Table (DHT) functionality.

## Features

- Asynchronous client-server communication
- UDP-based peer communication
- Peer discovery
- Kademlia Distributed Hash Table (DHT)
- Remote task execution
- Task scheduling and management
- Resource-aware load balancing

## Technologies Used

- Python
- Asyncio
- UDP Networking
- Kademlia DHT
- Cloudpickle
- Psutil
- JSON

## Project Structure

```text
MeshWeaver/
├── broker/
│   ├── router.py
│   ├── scheduler.py
│   └── task_manager.py
├── network/
├── projects/
│   ├── kademlia_node.py
│   └── peer_discovery.py
├── tests/
├── client.py
├── server.py
├── main.py
├── requirements.txt
├── .gitignore
└── README.md
```

## Installation

Clone the repository:

```bash
git clone YOUR_REPOSITORY_URL
cd MeshWeaver
```

Create a virtual environment:

```bash
python -m venv .venv
```

Activate it on Windows:

```powershell
.venv\Scripts\Activate.ps1
```

Install dependencies:

```bash
pip install -r requirements.txt
```

## Execution

Run the server:

```bash
python server.py
```

Run the client in another terminal:

```bash
python client.py
```

Additional node and task execution modules are available in the project folders.

## Project Objective

The objective of MeshWeaver is to explore distributed computing through asynchronous communication, decentralized peer discovery, and remote task processing.

## License

To be decided.