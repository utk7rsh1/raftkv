# RaftKV - Distributed Key-Value Store with Raft from Scratch

This is a distributed, linearizable, memory-based key-value store built in Go using a custom implementation of the Raft consensus protocol. It contains zero external dependencies and implements Figure 2 of the Ongaro & Ousterhout Raft paper.

## Prerequisites

- Go (version 1.22+ or 1.26+) installed on your machine.

---

## 1. How to Start the Three Nodes

The nodes use hardcoded addresses:
- **Node 0**: `localhost:8001`
- **Node 1**: `localhost:8002`
- **Node 2**: `localhost:8003`

To start the nodes, open three separate terminal windows and run:

### Terminal 1 (Node 0)
```bash
go run main.go 0
```

### Terminal 2 (Node 1)
```bash
go run main.go 1
```

### Terminal 3 (Node 2)
```bash
go run main.go 2
```

---

## 2. How to Run Client Operations (Put, Get, Delete)

First, build the client binary:
```bash
go build -o client.exe ./client
```

Now you can run Put, Get, and Delete commands. The client automatically contacts the nodes in sequence until it finds the current leader.

### Put (Write a Key-Value pair)
```bash
./client.exe put mykey "hello world"
```
*Output:* `OK`

### Get (Retrieve value of a Key)
```bash
./client.exe get mykey
```
*Output:* `hello world`

### Delete (Remove a Key)
```bash
./client.exe delete mykey
```
*Output:* `OK`

---

## 3. How to Run Bench Mode

Bench mode performs 1000 sequential Put operations with unique keys, then 1000 sequential Get operations on the same keys. It reports total duration, operations per second, and average latency.

```bash
./client.exe -bench
```

---

## 4. How to Measure Election Latency (Probe Mode)

Probe mode enters a loop attempting a write every 50ms, measuring the time it takes to successfully complete a write after a leader failover.

1. Find the current leader terminal (the node that printed output or is accepting client writes).
2. Start the probe tool in a new terminal:
   ```bash
   ./client.exe -probe
   ```
3. Immediately kill the leader node's terminal (press `Ctrl+C`).
4. Watch the client probe terminal. It will print dots (`.`) representing failed attempts until the remaining followers run an election and select a new leader.
5. Once a successful write completes, it will output the total recovery elapsed time (typically under 600 milliseconds).

---

## 5. How to Test Log Catchup

Test that a restarted follower catches up automatically with the leader:

1. Kill one of the follower nodes (e.g., node 2).
2. Perform several Put commands to write new values:
   ```bash
   ./client.exe put testkey1 "value1"
   ./client.exe put testkey2 "value2"
   ```
3. Restart the killed follower node (node 2):
   ```bash
   go run main.go 2
   ```
4. Query node 2's key-value store using the client. Since the client contacts nodes in order, you can verify by checking if the state has synced. You can also monitor the terminal logs of node 2 to see the AppendEntries logs catch up.
