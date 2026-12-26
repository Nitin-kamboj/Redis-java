[![progress-banner](https://backend.codecrafters.io/progress/redis/d25a9399-0ce9-4da2-9a9c-c7bade9281f4)](https://app.codecrafters.io/users/Nitin-kamboj?r=2qF)
# Redis Clone in Java (`Redis-java`)

A lightweight, multi-threaded **Redis server implementation in Java** built as part of the [CodeCrafters "Build Your Own Redis"](https://codecrafters.io/challenges/redis) challenge.

This project demonstrates how an in-memory key-value data store works under the hood—covering TCP networking, cached thread pooling, custom **RESP** protocol parsing, key expiration (TTL), blocking list operations, transactions, and master–replica replication.

---

## Table of Contents

- [Core Concepts Explained](#core-concepts-explained)
  - [1. TCP Client-Server Architecture](#1-tcp-client-server-architecture)
  - [2. Concurrency & Thread Pooling](#2-concurrency--thread-pooling)
  - [3. RESP (Redis Serialization Protocol)](#3-resp-redis-serialization-protocol)
  - [4. In-Memory Storage & Expiration (TTL)](#4-in-memory-storage--expiration-ttl)
  - [5. Blocking Lists (`BLPOP`)](#5-blocking-lists-blpop)
  - [6. Transactions & Optimistic Locking](#6-transactions--optimistic-locking)
  - [7. Replication (Master–Replica)](#7-replication-masterreplica)
- [Supported Commands](#supported-commands)
- [Project Structure](#project-structure)
- [Prerequisites](#prerequisites)
- [How to Run](#how-to-run)
- [Testing the Server](#testing-the-server)
- [Author](#author)

---

## Core Concepts Explained

### 1. TCP Client-Server Architecture
Redis communicates over **TCP** (default port `6379`).
- **`Main.java`** binds a `ServerSocket` (with address reuse enabled) and loops continuously on `accept()`.
- When a client connects, its `Socket` is immediately handed off to a **`ClientHandler`** task so the main thread stays free to accept new connections.

### 2. Concurrency & Thread Pooling
A database server needs to handle multiple clients concurrently without blocking.
- Instead of creating unbounded raw threads manually, **`Main.java`** submits each client connection to an `Executors.newCachedThreadPool()`.
- Shared in-memory state lives in thread-safe `ConcurrentHashMap` structures so concurrent reads and writes do not corrupt data.

### 3. RESP (Redis Serialization Protocol)
Clients communicate using **RESP**, where the first byte identifies the data type:

| Type | Prefix | Example | Meaning |
| :--- | :---: | :--- | :--- |
| **Simple String** | `+` | `+PONG\r\n` | Short status string |
| **Error** | `-` | `-ERR unknown command\r\n` | Error message |
| **Integer** | `:` | `:1000\r\n` | 64-bit signed integer |
| **Bulk String** | `$` | `$5\r\nhello\r\n` | Length-prefixed string (`$-1\r\n` for null) |
| **Array** | `*` | `*2\r\n$4\r\nECHO\r\n$3\r\nhey\r\n` | List of elements (used for commands) |

Every command arrives as a **RESP Array of Bulk Strings**. `ClientHandler.java` reads the stream, parses the command and arguments, executes the handler, and writes back a valid RESP response.

### 4. In-Memory Storage & Expiration (TTL)
Keys and values are kept in memory for low-latency access.
- **`SET` with `EX` (seconds) or `PX` (milliseconds)** records the key's expiration timestamp in separate expiry maps.
- **Lazy Expiration:** On `GET`, the server checks whether the current time has passed the stored expiry timestamp. If expired, it removes the key and returns a null bulk string (`$-1\r\n`).

### 5. Blocking Lists (`BLPOP`)
List commands (`RPUSH`, `LPUSH`, `LPOP`, `LLEN`, `LRANGE`) operate on lists stored in memory.
- **`BLPOP`** blocks a client thread instead of busy-waiting when a list is empty.
- It coordinates threads using a shared `listLock`, a `waitersMap`, and `synchronized` `wait()` / `notifyAll()` loops—waking up the blocked client as soon as another client pushes data or the timeout expires.

### 6. Transactions & Optimistic Locking
Transactions allow multiple commands to be queued and executed atomically:
- **`MULTI`** puts the client into queuing mode.
- **`EXEC`** runs queued commands in order and returns their results as a RESP array.
- **`DISCARD`** cancels the queued transaction.
- **`WATCH`** tracks keys per client with a dirty flag so transactions can detect concurrent modifications.

### 7. Replication (Master–Replica)
When started in replica mode (`--replicaof`), the server connects to the master and performs the Redis replication handshake:
1. Sends `PING`
2. Sends `REPLCONF listening-port <port>` and `REPLCONF capa psync2`
3. Sends `PSYNC ? -1`
4. Reads the incoming RDB snapshot header and bytes via `readNBytes`
5. Runs a background `ClientHandler` to process propagated write commands (like `SET`), track byte offsets, and respond to `REPLCONF GETACK` with `REPLCONF ACK <offset>`.

---

## Supported Commands

| Category | Commands |
| :--- | :--- |
| **Core / Strings** | `PING`, `ECHO`, `SET` (`EX` / `PX`), `GET`, `INCR` |
| **Lists** | `RPUSH`, `LPUSH`, `LRANGE`, `LLEN`, `LPOP`, `BLPOP` |
| **Transactions** | `MULTI`, `EXEC`, `DISCARD`, `WATCH` |
| **Replication** | `INFO`, `PSYNC`, `REPLCONF` (`GETACK` / `ACK`) |

---

## Project Structure

```text
Redis-java/
├── .codecrafters/
│   ├── compile.sh          # CodeCrafters build script
│   └── run.sh              # CodeCrafters run script
├── src/
│   └── main/
│       └── java/
│           ├── Main.java           # Entry point: ServerSocket, thread pool, replica handshake
│           └── ClientHandler.java  # Per-client worker: RESP parsing, commands, transactions, replication
├── pom.xml                 # Maven build configuration
├── codecrafters.yml        # CodeCrafters runner configuration
└── your_program.sh         # Local helper script to compile and start the server
```

---

## Prerequisites

- **Java (JDK 21+)**
- **Apache Maven** (`mvn`)
- **Redis CLI** (`redis-cli`) or `nc` (netcat) — *optional, for testing*

---

## How to Run

1. **Clone the repository:**
   ```bash
   git clone [https://github.com/Nitin-kamboj/Redis-java.git](https://github.com/Nitin-kamboj/Redis-java.git)
   cd Redis-java
   ```

2. **Start the server:**
   ```bash
   ./your_program.sh
   ```
   Or build and run manually with Maven:
   ```bash
   mvn clean package
   java -jar target/codecrafters-redis.jar
   ```

---

## Testing the Server

With the server running in one terminal, open another and run commands with `redis-cli`:

```bash
# Connectivity & echo
redis-cli PING
redis-cli ECHO "Hello, Redis!"

# Strings & expiration
redis-cli SET mykey myvalue
redis-cli GET mykey
redis-cli SET tempkey tempval PX 2000

# Lists & blocking pop
redis-cli RPUSH tasks a b c
redis-cli LRANGE tasks 0 -1
redis-cli BLPOP tasks 5

# Transactions
redis-cli MULTI
redis-cli SET counter 10
redis-cli INCR counter
redis-cli EXEC
```

---

## Author

- **Nitin Kamboj** — [Nitin-kamboj/Redis-java](https://github.com/Nitin-kamboj/Redis-java)
