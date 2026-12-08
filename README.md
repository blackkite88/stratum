# Stratum

A lightweight, Kafka-inspired distributed messaging broker and C++ client SDK built from scratch using raw TCP sockets, partitioned append-only logs, binary-search indexing, priority message delivery, consumer groups, and cluster metadata/leader-election primitives.

---

## Features

- **Multi-Threaded TCP Broker (`9092`)** — Handles concurrent client connections using detached worker threads with cross-platform socket (`Winsock2` / POSIX) and mutex (`CRITICAL_SECTION` / `std::mutex`) abstractions.
- **Partitioned Append-Only Logs & Binary Indexing** — Stores messages in `data/<topic>-<partition>.log` (`<offset>|<timestamp>|<priority>|<message>`) alongside fixed-width 16-byte binary index files (`data/<topic>-<partition>.index`) for `O(log n)` offset seeking.
- **Crash Recovery & Index Rebuilding** — Automatically scans `data/*.log` on startup (`TopicManager::recover()`) to restore topics, recover `nextOffset`, and rebuild missing or corrupted `.index` files.
- **Key-Based & Round-Robin Partitioning** — Routes messages by hashing the message key (`std::hash<std::string>`) or falls back to round-robin partitioning when the key is empty.
- **Priority Message Queuing** — Supports `PRODUCE_PRIORITY` (`Producer::sendPriority`) so higher-priority messages are delivered first (ordered by descending priority, then ascending offset).
- **Consumer Groups & Rebalancing** — Supports `JOIN_GROUP`, `LEAVE_GROUP`, `ASSIGNMENTS`, and `POLL` with automatic round-robin partition rebalancing across active consumers.
- **Offset Persistence** — Persists per-topic, per-consumer, per-partition offsets on disk under `data/offsets/`.
- **Cluster Metadata, Replication & Leader Election** — Tracks broker registrations and heartbeats (30s timeout), In-Sync Replicas (ISR), partition leadership, and automatic leader election upon broker failure (`MetadataService`, `ReplicationManager`).
- **C++ Producer & Consumer SDKs** — Client libraries in `producer/` and `consumer/` supporting topic creation, single/batch/priority message production, partition-aware polling, and offset management.

---

## Project Structure

```text
.
├── broker/
│   ├── main.cpp                  # Broker entrypoint (listens on port 9092)
│   ├── Broker.h / Broker.cpp     # TCP server & text/JSON command dispatcher
│   ├── TopicManager.h / .cpp     # Partitions, log/index I/O, priority sorting, recovery
│   ├── GroupManager.h / .cpp     # Consumer group lifecycle & round-robin rebalancing
│   ├── ConsumerGroup.h / .cpp    # Group membership & consumer heartbeat tracking
│   ├── MetadataService.h / .cpp  # Cluster metadata persistence & leader election
│   ├── Metadata.h                # TopicMetadata & PartitionMetadata structures
│   ├── ReplicationManager.h      # Leader/follower tracking, ISR, & failover election
│   ├── ReplicationProtocol.h     # Serialization structs for replication & heartbeats
│   ├── BrokerInfo.h              # Broker endpoint & heartbeat health metadata
│   └── mingw.*.h                 # MinGW threading/mutex polyfills for Windows
├── producer/
│   ├── main.cpp                  # Example Producer client
│   └── Producer.h / Producer.cpp # Producer SDK (createTopic, send, sendBatch, sendPriority)
├── consumer/
│   ├── main.cpp                  # Example Consumer client
│   └── Consumer.h / Consumer.cpp # Consumer SDK (poll, getCommittedOffset, commitOffset)
├── tests/
│   ├── test_priority.cpp         # Unit test for priority-sorted message retrieval
│   ├── test_consumer_groups.cpp  # Integration test for group join, poll, and rebalancing
│   └── test_replication.cpp      # Replication & leader/follower assignment test
├── test_election.cpp             # Leader election failover test
├── CMakeLists.txt                # CMake configuration (KafkaClone)
├── build.ps1                     # Windows MinGW build script
├── run_all_tests.ps1             # End-to-end Windows test suite
├── test_multithreading.ps1       # Concurrent broker stress test (Windows)
└── simple_test.ps1               # Basic PowerShell smoke test
```

---

## Building & Running

### macOS / Linux (`g++`)

Compile the broker, producer, and consumer binaries using `g++` with C++17 and `pthread`:

```bash
# Build the broker
g++ -std=c++17 broker/main.cpp broker/Broker.cpp broker/TopicManager.cpp \
    broker/ConsumerGroup.cpp broker/GroupManager.cpp broker/MetadataService.cpp \
    -Ibroker -pthread -o kafka_broker

# Build the Producer example client
g++ -std=c++17 producer/main.cpp producer/Producer.cpp -Iproducer -pthread -o producer_client

# Build the Consumer example client
g++ -std=c++17 consumer/main.cpp consumer/Consumer.cpp -Iconsumer -pthread -o consumer_client
```

Run the broker in one terminal, then run the producer and consumer in another:

```bash
./kafka_broker
```

```bash
./producer_client
./consumer_client
```

> **Note on `CMakeLists.txt`:** The existing [CMakeLists.txt](file:///Users/vivek001/Desktop/D-Sys/djs/CMakeLists.txt) sets `CMAKE_CXX_STANDARD 11` and does not currently list `broker/MetadataService.cpp` in the `broker` target. Use the `g++` commands above (or `build.ps1` on Windows) unless you update `CMakeLists.txt` to include `broker/MetadataService.cpp` and C++17.

### Windows (MinGW + PowerShell)

Run the bundled build script, which compiles without `-pthread` using the `mingw.thread.h` / `mingw.mutex.h` headers in `broker/`:

```powershell
.\build.ps1
.\kafka_broker.exe
```

---

## Wire Protocol

The broker listens on TCP port `9092` and processes newline-delimited commands:

| Command | Syntax | Description | Example Response |
| :--- | :--- | :--- | :--- |
| `CREATE_TOPIC` | `CREATE_TOPIC <topic> [partitions]` | Create a topic (default `1` partition) | `OK` |
| `METADATA` | `METADATA [topic]` | Fetch metadata for one topic or all topics | `{"status":"OK","topic":"orders","partitionCount":3,"partitions":[...]}` |
| `PRODUCE` | `PRODUCE <topic> <key> <message>` | Append a message (priority `0`) | `{"status":"OK","partition":1,"offset":1}` |
| `PRODUCE_PRIORITY` | `PRODUCE_PRIORITY <topic> <key> <priority> <message>` | Append a message with an integer priority | `{"status":"OK","partition":1,"offset":2}` |
| `CONSUME` | `CONSUME <topic> <partition> <afterOffset>` | Read messages with `offset > afterOffset` sorted by priority | `<offset>\|<ts>\|<priority>\|<message>` lines |
| `JOIN_GROUP` | `JOIN_GROUP <topic> <groupId> <consumerId>` | Join a consumer group and trigger rebalance | `{"status":"OK","message":"Joined group"}` |
| `LEAVE_GROUP` | `LEAVE_GROUP <groupId> <consumerId>` | Leave a consumer group and rebalance | `{"status":"OK","message":"Left group"}` |
| `ASSIGNMENTS` | `ASSIGNMENTS <groupId> <consumerId>` | Query partitions assigned to a consumer | `{"consumer":"c1","group":"g1","partitions":[0,2]}` |
| `POLL` | `POLL <groupId> <consumerId>` | Fetch new messages for all assigned partitions | `{"consumer":"c1","group":"g1","topic":"orders","messages":[...]}` |
| `COMMIT` | `COMMIT <topic> <consumerId> <partition> <offset>` | Persist committed offset for a partition | `{"status":"OK"}` |
| `GET_OFFSET` | `GET_OFFSET <topic> <consumerId> <partition>` | Retrieve committed offset for a partition | `{"offset":5}` |
| `CLUSTER_STATUS` | `CLUSTER_STATUS` | Get cluster summary from `MetadataService` | Cluster summary text |
| `BROKER_LIST` | `BROKER_LIST` | List active registered brokers | `ACTIVE BROKERS [1] ...` |

---

## C++ Client SDK Usage

### Producer (`producer/Producer.h`)

```cpp
#include "Producer.h"

Producer producer("localhost", 9092);
producer.createTopic("orders", 3);

// Standard message
int offset = producer.send("orders", "user123", "order_1");

// Priority message
int hiOffset = producer.sendPriority("orders", "user123", 10, "urgent_order");

// Batch send
std::vector<int> offsets = producer.sendBatch("orders", "user123", {"msg1", "msg2"});
```

### Consumer (`consumer/Consumer.h`)

```cpp
#include "Consumer.h"

Consumer consumer("localhost", 9092);
std::map<int, int> partitionOffsets = {{0, 0}, {1, 0}, {2, 0}};
std::vector<Record> records = consumer.poll("orders", partitionOffsets);
```

> **Note:** The current `Consumer::getCommittedOffset` and `Consumer::commitOffset` SDK methods send `GET_OFFSET <topic> <consumerId>` and `COMMIT <topic> <consumerId> <offset>`, whereas `Broker::handleClient` expects an explicit `<partition>` argument (`COMMIT <topic> <consumerId> <partition> <offset>` and `GET_OFFSET <topic> <consumerId> <partition>`). Keep this in mind if using those two SDK helpers against the broker directly.

---

## Data Directory Layout

At runtime, the broker creates and manages state inside `data/`:

```text
data/
├── <topic>-<partition>.log         # Append-only partition message logs
├── <topic>-<partition>.index       # Binary index (16-byte <offset, bytePos> pairs)
├── meta/<topic>.meta               # Per-topic metadata snapshot
├── metadata/cluster_metadata.json  # Cluster broker & partition metadata
└── offsets/<topic>_<consumer>_part<p>.offset  # Committed consumer offsets
```

---

## Running Tests

### C++ Tests (macOS / Linux)

```bash
# Priority queue test
g++ -std=c++17 tests/test_priority.cpp broker/TopicManager.cpp broker/ConsumerGroup.cpp \
    broker/GroupManager.cpp broker/MetadataService.cpp -Ibroker -pthread -o test_priority
./test_priority

# Consumer groups & rebalancing test
g++ -std=c++17 tests/test_consumer_groups.cpp broker/TopicManager.cpp broker/ConsumerGroup.cpp \
    broker/GroupManager.cpp broker/MetadataService.cpp -Ibroker -pthread -o test_consumer_groups
./test_consumer_groups

# Replication test
g++ -std=c++17 tests/test_replication.cpp broker/TopicManager.cpp broker/ConsumerGroup.cpp \
    broker/GroupManager.cpp broker/MetadataService.cpp -Ibroker -pthread -o test_replication
./test_replication

# Leader election failover test
g++ -std=c++17 test_election.cpp broker/MetadataService.cpp broker/ConsumerGroup.cpp \
    broker/GroupManager.cpp -Ibroker -pthread -o test_election
./test_election
```

### PowerShell Integration Suites (Windows)

- `.\run_all_tests.ps1` — Tests topic creation, message production, `.index` verification, binary-search consumption, index rebuild on restart, and leader election.
- `.\test_multithreading.ps1` — Stress-tests concurrent broker requests across multiple threads.
- `.\simple_test.ps1` — Quick smoke test against a running broker on `localhost:9092`.
