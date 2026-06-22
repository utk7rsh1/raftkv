
```
Build a distributed key-value store in Go named raftkv that implements the Raft 
consensus protocol from scratch following Figure 2 of the Ongaro and Ousterhout 
extended Raft paper. Do not use any third-party Raft library. Do not use gRPC. 
Use only Go's standard library.

=== PROJECT STRUCTURE ===

The module name is raftkv. Organize code into three packages: raft, kvserver, 
and client. The root contains main.go. Peer addresses are hardcoded as 
localhost:8001, localhost:8002, localhost:8003 for nodes 0, 1, and 2 respectively. 
Do not create a separate config package.

=== RAFT PACKAGE ===

--- Core data structures ---

A log entry holds a term integer and a command. The log is a plain slice of log 
entries, zero-indexed, with no sentinel. All index math must include explicit 
bounds checks wherever prevLogIndex could be -1 or the log could be empty.

The node role is an integer type with three values: Follower, Candidate, Leader.

An apply message carries the log index and the command, and is sent on a channel 
to the KV state machine when an entry is committed.

The Raft struct holds: a mutex protecting all fields; the list of peer addresses 
and this node's own index in that list; current term; voted-for (use -1 for no 
vote); the log slice; commit index and last applied (both initialized to -1); 
role; nextIndex and matchIndex slices (leader only); the apply channel; and an 
election timer.

--- Helper functions ---

A function that returns the index and term of the last log entry. If the log is 
empty, return -1 and 0.

A function that compares log up-to-date-ness. A candidate's log is at least as 
up to date as ours if its last term is higher, or if the last terms are equal and 
its log is at least as long as ours.

A function to reset the election timer to a random duration between 300 and 500 
milliseconds. Called with the mutex held.

A function to step down to follower: set role to Follower, update current term, 
clear voted-for. Called with the mutex held.

A function to check and advance the commit index on the leader. Find the highest 
log index N greater than the current commit index such that the log entry at N 
has the current term and more than half of all matchIndex values (including the 
leader's own last log index) are at least N. If such N exists, advance commit 
index and trigger application of newly committed entries.

A function to apply committed entries. Without holding the main mutex, collect 
all log entries from lastApplied plus one through commitIndex inclusive, send 
each as an apply message on the channel in order, and advance lastApplied. This 
must not hold the mutex while sending on the channel to avoid deadlock. Run it 
in a goroutine whenever commitIndex advances.

--- RPC argument and reply types ---

RequestVote arguments: candidate term, candidate node index, last log index, 
last log term.
RequestVote reply: current term, vote granted boolean.

AppendEntries arguments: leader term, leader node index, prevLogIndex, 
prevLogTerm, entries slice, leader commit index.
AppendEntries reply: current term, success boolean.

--- Initialization ---

MakeRaft takes the peer address list, this node's index, and the apply channel. 
It initializes all state, registers the Raft struct as an RPC server, opens a 
TCP listener on the node's own address, starts accepting connections in a 
background goroutine, arms the election timer, and starts the election timer 
monitoring goroutine. Return both the Raft pointer and the net.Listener so 
main.go can register the KV server on the same listener.

--- Election timer goroutine ---

Waits for the election timer to fire. When it fires: if the node is already 
Leader, reset the timer and wait again. Otherwise start an election: transition 
to Candidate, increment term, vote for self, reset the timer, then concurrently 
send RequestVote to every other peer. Tally replies — if the node collects a 
majority of votes (including its own self-vote) and is still a Candidate in the 
same term, call becomeLeader.

--- RequestVote handler ---

If the incoming term is less than current term, reject. If the incoming term is 
greater than current term, step down and update term before continuing. Grant the 
vote only if this node has not yet voted in this term or already voted for this 
candidate, and the candidate's log is at least as up to date as ours. If the vote 
is granted, reset the election timer.

When processing RequestVote replies as a candidate: if a reply has a higher term, 
step down immediately. If the node's role or term has changed since the RPC was 
sent, discard the reply. Otherwise tally the vote.

--- becomeLeader ---

Sets role to Leader. Initializes nextIndex for each peer to the length of the 
current log (so the next entry to send starts just after the last existing entry). 
Initializes matchIndex for each peer to -1 except for self, which is set to the 
last log index. Stops the election timer. Starts the heartbeat loop.

--- Heartbeat loop ---

Runs while role is Leader. Every 100 milliseconds, send AppendEntries to every 
peer except self, each in a separate goroutine.

--- sendAppendEntries ---

Under the mutex, build the AppendEntries arguments for the target peer using its 
nextIndex. PrevLogIndex is nextIndex minus one. PrevLogTerm is the term of the 
entry at PrevLogIndex, or 0 if PrevLogIndex is -1 (meaning we are sending from 
the very beginning). Copy the entries slice from nextIndex onward before releasing 
the mutex.

On a successful reply: update matchIndex and nextIndex for that peer, then call 
the commit check. On a failed reply: decrement nextIndex for that peer with a 
floor of zero. On a reply with a higher term: step down.

--- AppendEntries handler ---

Reject if incoming term is less than current term. If incoming term is greater 
than or equal to current term, reset the election timer and ensure the node is a 
Follower with the updated term.

Log consistency check: reject if prevLogIndex is beyond the end of our log, or 
if the entry at prevLogIndex has a different term than prevLogTerm. Skip this 
check when prevLogIndex is -1 (leader is sending from the very beginning).

Merge incoming entries starting at the position after prevLogIndex. If an existing 
entry at any position conflicts with the incoming entry at that position (different 
terms), truncate the log there and append all remaining incoming entries. Do not 
re-append entries that are already present and consistent.

If the leader's commit index is greater than this node's commit index, advance 
commit index to the minimum of the leader's commit and the index of the last 
newly received entry, then trigger application.

--- Start function ---

If not Leader, return false. If Leader, append the command as a new log entry 
with the current term, update matchIndex for self, return the index, the term, 
and true.

--- RPC call helper ---

Dials the target address over TCP, calls the named method, returns a boolean 
indicating success. Connection errors return false without panicking.

--- Killed flag ---

Add an atomic killed flag. A Kill method sets it. A Killed method reads it. 
Every long-running goroutine checks Killed at the top of each iteration and 
exits cleanly if true. RPC handlers return immediately if Killed is true.

=== KVSERVER PACKAGE ===

A KVCommand has three string fields: Op (one of Put, Get, Delete), Key, Value.

A KVStore holds a mutex and a string-to-string map. Its Apply method executes 
the command: Put sets the key, Get returns the value (empty string if absent), 
Delete removes the key. Apply returns the result string.

A KVServer holds a pointer to the Raft instance, a KVStore, the apply channel, 
a mutex, and a map from log index to a buffered result channel.

On startup the KV server runs an apply loop in a background goroutine. For each 
apply message it applies the command to the KVStore, then checks the pending map 
for a result channel at that log index. If one exists it sends the result and 
removes the entry.

The Submit RPC method calls Start on the Raft instance. If not leader, return an 
error. Otherwise create a buffered channel of size one, store it in the pending 
map, and wait up to two seconds for the result. Return the result on success or 
a timeout error if the timer fires. Clients should retry on both errors.

=== CLIENT PACKAGE ===

The client accepts a mode flag and then the operation arguments.

Normal mode: take op (put, get, delete), key, and optionally value as arguments. 
Try each peer in order. If a peer returns not-leader or a connection error, try 
the next. Print the result for Get, print OK for Put and Delete. If all peers 
fail, print an error.

Bench mode (invoked with a -bench flag): perform 1000 sequential Put operations 
with unique keys, timing the full duration with time.Now before and after. Print 
total time, ops per second, and average latency per operation. Then perform 1000 
sequential Get operations on the same keys and print the same statistics.

Probe mode (invoked with a -probe flag): enter a loop that attempts a single Put 
to any available peer every 50 milliseconds, printing a dot each attempt and 
printing the elapsed time and attempt count when the first successful write 
returns. This is used to measure election latency after manually killing the 
leader with Ctrl+C. Print a message at startup telling the user to kill the 
leader now.

=== MAIN.GO ===

Accept a single integer argument (node index 0, 1, or 2). Create the apply 
channel with a buffer of 100. Call MakeRaft to get the Raft instance and the 
listener. Create the KVServer. Register the KVServer as an RPC receiver on the 
same listener. Block serving RPC calls indefinitely.

=== CORRECTNESS REQUIREMENTS ===

The implementation must satisfy all five behavioral guarantees from the Raft paper:
a new leader must be elected within 600 milliseconds of the current leader 
failing; a Put followed by a Get on the same key must return the written value; 
a restarted follower must catch up automatically through AppendEntries backfill; 
with only one node running the cluster must refuse to commit new entries; once 
a value is committed and retrieved it must never be lost unless explicitly 
overwritten.

=== WHAT TO OMIT ===

Do not implement log compaction, snapshotting, disk persistence, or client 
request deduplication. Do not create a separate config package. Do not use gRPC 
or any external library beyond Go's standard library.

=== DELIVERABLE ===

All source files complete with no placeholder functions or TODOs. The project 
must compile cleanly with go build ./... with zero errors. Include a README 
covering: how to start the three nodes, how to run put/get/delete commands, 
how to run the bench mode, how to measure election latency using probe mode 
(kill the leader terminal after starting probe, observe elapsed time), and how 
to test log catchup by killing a follower, writing entries, and restarting it.
```