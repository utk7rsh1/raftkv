package main

import (
	"fmt"
	"log"
	"net/rpc"
	"os"
	"strconv"

	"raftkv/kvserver"
	"raftkv/raft"
)

var peers = []string{"localhost:8001", "localhost:8002", "localhost:8003"}

func main() {
	if len(os.Args) < 2 {
		log.Fatalf("Usage: %s <node_index_0_1_2>", os.Args[0])
	}

	me, err := strconv.Atoi(os.Args[1])
	if err != nil || me < 0 || me >= len(peers) {
		log.Fatalf("Invalid node index: %s (must be 0, 1, or 2)", os.Args[1])
	}

	fmt.Printf("Starting RaftKV server node %d on %s...\n", me, peers[me])

	applyCh := make(chan raft.ApplyMsg, 100)

	rf, listener := raft.MakeRaft(peers, me, applyCh)

	kv := kvserver.NewKVServer(rf, applyCh)
	rpc.Register(kv)

	fmt.Printf("Node %d is successfully running. Listening on %s. Block serving RPCs indefinitely.\n", me, listener.Addr())

	select {}
}
