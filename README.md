# Distributed Warehouse Inventory System

**A fault-tolerant peer-to-peer inventory management system built entirely from scratch using only Python standard library.**

---

## 📌 Project Overview

This project implements a distributed warehouse inventory system for a distributed systems course. It demonstrates fundamental distributed systems concepts by building everything from first principles—no middleware, no frameworks, just raw sockets and algorithms.

**Problem**: Modern warehouses need real-time inventory tracking across multiple locations. When stock is added/removed at any location, all warehouses must know immediately to prevent overselling and maintain consistency.

**Solution**: A peer-to-peer distributed system with automatic failure detection, ordered message delivery, consensus voting, and conflict resolution—all built from scratch.

### Quick Stats
```
📦 1 main file (warehouse_node.py - 820 lines)
🧪 3 test/example scripts  
📚 0 dependencies (Python stdlib only)
🎯 0 configuration files (hardcoded)
⚡ 100% from scratch implementation
```

---

## 🏗️ Architecture

### Core Design: Peer-to-Peer with Hybrid Coordination

- **No master node** - fully decentralized architecture
- **No single point of failure** - any node can fail without bringing down the system
- **Hybrid coordination** - sequencer used only for message ordering, not as a master
- **Geographic distribution** - each physical warehouse runs its own node

### Built From Scratch Philosophy

**What we DON'T use:**
- ❌ No RabbitMQ, Kafka, or message brokers
- ❌ No ZooKeeper, etcd, or coordination services  
- ❌ No Redis or distributed caches
- ❌ No gRPC, REST frameworks, or RPC libraries
- ❌ No async/await frameworks
- ❌ No external dependencies

**What we DO use:**
- ✅ Raw UDP sockets (`socket.socket()`)
- ✅ Manual JSON serialization
- ✅ Python threading (stdlib only)
- ✅ Hand-written algorithms for everything

### 7 Core Components (All in warehouse_node.py)

1. **Raw Socket Communication** - Direct UDP with manual serialization
2. **Vector Clocks** - Lamport's algorithm for causality tracking
3. **Dynamic Discovery** - Bootstrap mechanism + heartbeat propagation
4. **Failure Detection** - Timeout-based (10s) with automatic recovery
5. **Reliable Ordered Multicast** - Sequencer-based total ordering
6. **Quorum-Based Voting** - Simple majority consensus (>50%)
7. **Inventory Management** - Distributed tracking with conflict resolution

---

## 🚀 Quick Start

### Prerequisites
```bash
python3 --version  # Requires Python 3.8+
```

### 5-Minute Demo

**Terminal 1** - Start bootstrap node:
```bash
python3 interactive_cli.py 5000
```

**Terminal 2** - Start second node:
```bash
python3 interactive_cli.py 5001 127.0.0.1 5000
```

**Terminal 3** - Start third node:
```bash
python3 interactive_cli.py 5002 127.0.0.1 5000
```

**Try these commands** on any node:
```
warehouse> add LAPTOP 100        # Add inventory
warehouse> inventory             # View all inventory
warehouse> nodes                 # See all connected nodes
warehouse> remove LAPTOP 10      # Remove inventory
warehouse> sync                  # Force synchronization
warehouse> status                # Node status
warehouse> help                  # All commands
```

**Test failure recovery:**
1. Stop Terminal 2 (Ctrl+C)
2. Wait 10 seconds
3. On Terminal 1: `nodes` (see failed node)
4. Restart Terminal 2
5. Check `nodes` again (automatic recovery!)

---

## 🧪 Testing

### Automated Tests

All test files are in the `tests/` folder:

**Simple 3-node cluster:**
```bash
python3 tests/example_simple_cluster.py 5000  # Terminal 1
python3 tests/example_simple_cluster.py 5001  # Terminal 2
python3 tests/example_simple_cluster.py 5002  # Terminal 3
```

**Failure recovery testing:**
```bash
python3 tests/test_failure_recovery.py        # Terminal 1 (bootstrap)
python3 tests/test_failure_recovery.py 5001   # Terminal 2 (client)
# Stop Terminal 2, wait 10s, restart - observe automatic recovery
```

**Voting/consensus testing:**
```bash
python3 tests/test_voting.py 5000  # Terminal 1
python3 tests/test_voting.py 5001  # Terminal 2  
python3 tests/test_voting.py 5002  # Terminal 3
# Observe quorum-based voting in action
```

---

## 📁 Project Structure

```
ds1/
├── warehouse_node.py           # 🎯 MAIN: Complete implementation (820 lines)
│                               #    - Raw UDP sockets
│                               #    - Vector clocks (Lamport)
│                               #    - Failure detection (heartbeat)
│                               #    - Ordered multicast (sequencer)
│                               #    - Voting consensus (quorum)
│                               #    - Inventory management
│
├── interactive_cli.py          # Interactive management console
│
├── tests/
│   ├── example_simple_cluster.py   # 3-node demo
│   ├── test_failure_recovery.py    # Failure testing
│   └── test_voting.py              # Consensus testing
│
├── README.md                   # This file
└── requirements.txt            # Empty (no dependencies!)
```

---

## 🔍 How It Works - Implementation Details

### 1. Raw Socket Communication

```python
# No frameworks - just raw UDP sockets
self.socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
self.socket.bind((host, port))

# Manual JSON serialization
def send_message(self, message, dest_host, dest_port):
    data = json.dumps(message).encode('utf-8')
    self.socket.sendto(data, (dest_host, dest_port))

# Receive loop in separate thread
def receive_loop(self):
    while running:
        data, sender = self.socket.recvfrom(4096)
        message = json.loads(data.decode('utf-8'))
        self.process_message(message, sender)
```

### 2. Vector Clocks (Lamport's Algorithm)

```python
# Track causality across distributed events
def increment_clock(self):
    self.vector_clock[self.node_id] += 1

def update_clock(self, other_clock):
    # Component-wise maximum
    for node_id in self.vector_clock:
        if node_id in other_clock:
            self.vector_clock[node_id] = max(
                self.vector_clock[node_id],
                other_clock[node_id]
            )
    self.vector_clock[self.node_id] += 1
```

### 3. Dynamic Discovery

**Bootstrap Discovery:**
- New nodes connect to a known bootstrap node
- Bootstrap sends list of all known nodes
- New node learns entire topology

**Heartbeat Propagation:**
- Every node sends heartbeats every 2 seconds
- Heartbeats include sender's known nodes list
- Creates gossip-like transitive discovery

```python
def heartbeat_loop(self):
    while running:
        time.sleep(2.0)
        for node in known_nodes:
            send_message({'type': 'HEARTBEAT', 'nodes': known_nodes}, node)
```

### 4. Failure Detection

```python
# Timeout-based failure detection
def failure_detection_loop(self):
    while running:
        current_time = time.time()
        for node_id in known_nodes:
            if current_time - last_heartbeat[node_id] > 10.0:
                failed_nodes.add(node_id)  # Mark as failed
                print(f"Node {node_id} failed!")
```

**Recovery**: When heartbeats resume, node automatically removed from failed list.

### 5. Reliable Ordered Multicast

**Sequencer-Based Total Ordering:**
- Every message gets a global sequence number
- Messages buffered and delivered in sequence order
- Guarantees all nodes see messages in same order

```python
def multicast(self, message_type, payload):
    seq_num = self.next_sequence_number
    self.next_sequence_number += 1
    
    message = {
        'sequence_number': seq_num,
        'type': message_type,
        'payload': payload
    }
    
    # Send to all nodes
    for node in known_nodes:
        send_message(message, node)

def delivery_loop(self):
    # Deliver in order
    while running:
        if next_to_deliver in message_buffer:
            msg = message_buffer[next_to_deliver]
            deliver(msg)
            next_to_deliver += 1
```

### 6. Quorum-Based Voting

```python
def initiate_vote(self, proposal):
    vote_id = str(uuid.uuid4())
    participants = known_nodes - failed_nodes
    
    # Send vote requests to all
    for node in participants:
        send_message({
            'type': 'VOTE_REQUEST',
            'vote_id': vote_id,
            'proposal': proposal
        }, node)
    
    # Wait for votes...
    quorum_size = int(len(participants) * 0.5) + 1
    
    if approve_votes >= quorum_size:
        return True  # Approved
    else:
        return False  # Rejected
```

### 7. Inventory Management

**Operations:**
- `add(product, qty)` - Add stock (multicasted)
- `remove(product, qty)` - Remove stock (multicasted)
- `query(product)` - Local query (no network)
- `sync()` - Synchronize with other nodes

**Conflict Resolution:**
```python
def resolve_conflict(local_qty, remote_qty):
    # Conservative: take maximum (prevents overselling)
    return max(local_qty, remote_qty)
```

---

## 🎯 Key Features

### ✅ Fault Tolerance
- Automatic failure detection (10-second timeout)
- Graceful handling of node crashes
- Automatic recovery when nodes restart
- Network partition handling

### ✅ Consistency
- Vector clocks track causality
- Ordered multicast ensures message order
- Conflict resolution via max-value strategy
- Eventually consistent across all nodes

### ✅ Scalability
- No central coordinator bottleneck
- Horizontal scaling by adding nodes
- Local queries (no network overhead)
- Efficient UDP communication

### ✅ Real-Time Synchronization
- Heartbeat-based topology awareness
- Inventory updates propagate immediately
- All nodes maintain identical state
- Automatic conflict detection and resolution

---

## 📊 Configuration

All configuration is hardcoded in `warehouse_node.py` (top of file):

```python
# Network
BUFFER_SIZE = 4096                # UDP buffer size

# Discovery & Failure Detection
HEARTBEAT_INTERVAL = 2.0          # Send heartbeat every 2 seconds
HEARTBEAT_TIMEOUT = 10.0          # Mark failed after 10 seconds

# Voting
VOTE_TIMEOUT = 10.0               # Vote must complete in 10 seconds
QUORUM_RATIO = 0.5                # 50% + 1 required for approval

# Multicast
MESSAGE_BUFFER_MAX = 1000         # Max buffered messages
```

---

## 💡 Design Decisions

### Why UDP instead of TCP?
- **Lower latency** - No connection setup overhead
- **Simpler** - No connection management needed
- **Suitable for LAN** - Acceptable packet loss in datacenter
- **Educational** - Demonstrates handling unreliable networks

### Why Sequencer-Based Multicast?
- **Simple to implement** - Easy to understand
- **Total ordering** - Guaranteed consistent order
- **Sufficient** - Works well for moderate message rates
- **Educational** - Clear demonstration of ordering concepts

### Why Conservative Conflict Resolution (max)?
- **Prevents overselling** - Better to have extra stock
- **Simple** - Easy to reason about
- **Safe** - Conservative approach reduces errors
- **Practical** - Aligns with real-world inventory needs

### Why Peer-to-Peer Architecture?
- **No SPOF** - No single point of failure
- **Scalable** - Easy to add new warehouses
- **Geographic** - Matches physical distribution
- **Resilient** - Failures don't cascade

---

## 🚧 Known Limitations

### By Design (Educational Focus)

1. **No Message Loss Handling**
   - UDP packets can be lost
   - Production: Add ACKs and retransmissions

2. **No Data Persistence**
   - All data stored in memory
   - Production: Add Write-Ahead Logging and snapshots

3. **Simple Failure Detection**
   - Timeout-based only
   - Production: Use SWIM or Phi Accrual algorithms

4. **Basic Consensus**
   - Simple quorum voting
   - Production: Use Raft or Multi-Paxos

5. **No Security**
   - No authentication or encryption
   - Production: Add TLS, HMAC, authorization

### Why These Limitations?

This is an **educational project** demonstrating distributed systems fundamentals. Production systems require additional complexity, but the core concepts remain the same.

---

## 🔮 Future Enhancements

If extending this project:

1. **Raft Consensus** - Replace voting with full Raft protocol
2. **Message Reliability** - Add ACKs and retransmissions  
3. **Data Persistence** - WAL and periodic snapshots
4. **Advanced Algorithms** - ISIS/causal multicast, SWIM failure detection
5. **Security** - Message authentication, encryption
6. **Monitoring** - Prometheus metrics, Grafana dashboards

---

## 📚 Learning Resources

This project demonstrates concepts from:

- **Distributed Systems: Principles and Paradigms** (Tanenbaum & Van Steen)
- **Designing Data-Intensive Applications** (Martin Kleppmann)
- **Raft Consensus Algorithm** (Ongaro & Ousterhout)
- **Time, Clocks, and the Ordering of Events** (Leslie Lamport)

---

## 🎓 Educational Value

### Why Build From Scratch?

1. **Deep Understanding** - See exactly how things work under the hood
2. **No Magic** - Every line of code is visible and understandable
3. **Foundation** - These same concepts power Kafka, Cassandra, etc.
4. **Debugging Skills** - Learn to diagnose distributed systems issues
5. **Appreciation** - Understand what middleware actually solves

### Key Takeaways

- Distributed systems are **hard** - many failure modes
- Ordering is **critical** - messages can arrive out of order
- Time is **tricky** - no global clock in distributed systems
- Failures **will happen** - design for resilience
- Trade-offs **everywhere** - consistency vs availability vs partition tolerance

---

## 👤 Author

**Sayantan Mondal**  
Distributed Systems Course Project  
January 2026

---

## 📄 License

This project is provided as-is for educational purposes.

---

**Built with ❤️ for learning distributed systems fundamentals**
