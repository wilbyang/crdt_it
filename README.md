# CRDT Network Implementation

A networked implementation of Conflict-free Replicated Data Types (CRDTs) using Rust, featuring:
- **GCounter**: A grow-only counter that supports increment operations
- **ORSWOT**: An Observe-Remove Set Without Tombstones for set operations

## Features

- Real TCP networking between nodes
- Interactive command-line interface
- Automatic state synchronization
- Conflict-free convergence guarantee

## Usage

### Running the Original Demo (Simulation)

```bash
cargo run -- demo
```

### Starting Network Nodes

#### Start the first node (Node A on port 8080):
```bash
cargo run -- node --id nodeA --port 8080
```

#### Start the second node (Node B on port 8081, connecting to Node A):
```bash
cargo run -- node --id nodeB --port 8081 --peer nodeA:127.0.0.1:8080
```

#### Start the third node (Node C on port 8082, connecting to both):
```bash
cargo run -- node --id nodeC --port 8082 --peer nodeA:127.0.0.1:8080 --peer nodeB:127.0.0.1:8081
```

### Interactive Commands

Once a node is running, you can use these commands:

- `inc <value>` - Increment the GCounter by the specified value
- `add <element>` - Add an element to the ORSWOT set
- `rm <element>` - Remove an element from the ORSWOT set
- `state` - Display current state of both CRDTs
- `quit` - Exit the node

### Example Session

```bash
# Terminal 1 - Node A
$ cargo run -- node --id nodeA --port 8080
Node nodeA started. Available commands:
  inc <value>     - increment counter
  add <element>   - add element to set
  rm <element>    - remove element from set
  state           - show current state
  quit            - exit

> inc 5
Node nodeA: Incremented counter by 5 and broadcasted
> add apple
Node nodeA: Added 'apple' to set and broadcasted
> state
=== Node nodeA State ===
Actor ID: nodeA_12345678
GCounter value: 5
Orswot elements: ["apple"]
Connected peers: []
====================
```

```bash
# Terminal 2 - Node B
$ cargo run -- node --id nodeB --port 8081 --peer nodeA:127.0.0.1:8080
Node nodeB started. Available commands:
> inc 3
Node nodeB: Incremented counter by 3 and broadcasted
> add banana
Node nodeB: Added 'banana' to set and broadcasted
> state
=== Node nodeB State ===
Actor ID: nodeB_87654321
GCounter value: 8  # 5 (from nodeA) + 3 (local)
Orswot elements: ["apple", "banana"]  # Merged from both nodes
Connected peers: ["nodeA"]
====================
```

## Architecture

### CrdtNode Structure

- **GCounter**: Thread-safe counter with automatic increment broadcast
- **ORSWOT**: Thread-safe set with add/remove operations
- **Peer Management**: Dynamic peer discovery and connection management
- **Message Broadcasting**: Automatic state synchronization across all peers

### Message Types

- `GCounterIncrement`: Broadcast counter increments
- `GCounterState`: Full counter state synchronization
- `OrswotAdd`: Broadcast set element additions
- `OrswotRemove`: Broadcast set element removals
- `OrswotState`: Full set state synchronization
- `RequestSync`: Request full state from peers
- `Ping/Pong`: Network connectivity testing

### Network Protocol

- TCP-based communication
- JSON message serialization
- Line-delimited message format
- Automatic reconnection handling

## CRDT Properties Demonstrated

1. **Associativity**: Operations can be applied in any order
2. **Commutativity**: Order of operations doesn't affect final state
3. **Idempotency**: Duplicate operations have no additional effect
4. **Convergence**: All nodes eventually reach the same state

## Dependencies

- `tokio`: Async runtime for network operations
- `serde`: Serialization framework
- `clap`: Command-line argument parsing
- `uuid`: Unique identifier generation
- `crdts`: Core CRDT implementations
- `bincode`: Binary serialization for state transfer

## Testing Network Scenarios

### Partition Tolerance Test
1. Start multiple nodes
2. Disconnect one node (Ctrl+C)
3. Continue operations on other nodes
4. Restart the disconnected node
5. Observe automatic state convergence

### Concurrent Operations Test
1. Start multiple nodes
2. Perform simultaneous operations on different nodes
3. Observe how conflicts are resolved automatically
4. Verify final state consistency across all nodes
