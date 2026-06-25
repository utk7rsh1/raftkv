package main

import (
	"encoding/gob"
	"flag"
	"fmt"
	"log"
	"net/rpc"
	"os"
	"time"

	"raftkv/kvserver"
)

var peers = []string{"localhost:8001", "localhost:8002", "localhost:8003"}

func main() {
	benchFlag := flag.Bool("bench", false, "Run benchmark mode")
	probeFlag := flag.Bool("probe", false, "Run election latency probe mode")
	flag.Parse()

	gob.Register(kvserver.KVCommand{})

	if *benchFlag {
		runBench()
		return
	}
	if *probeFlag {
		runProbe()
		return
	}

	args := flag.Args()
	if len(args) < 2 {
		fmt.Println("Usage: client <op> <key> [value]")
		fmt.Println("       client -bench")
		fmt.Println("       client -probe")
		fmt.Println("Ops: put, get, delete")
		os.Exit(1)
	}

	op := args[0]
	key := args[1]
	value := ""
	if len(args) > 2 {
		value = args[2]
	}

	cmdOp := ""
	switch op {
	case "put":
		cmdOp = "Put"
	case "get":
		cmdOp = "Get"
	case "delete":
		cmdOp = "Delete"
	default:
		log.Fatalf("Unknown operation: %s", op)
	}

	cmd := kvserver.KVCommand{
		Op:    cmdOp,
		Key:   key,
		Value: value,
	}

	res, err := sendCommandNormal(cmd)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(1)
	}

	if cmdOp == "Get" {
		fmt.Println(res)
	} else {
		fmt.Println("OK")
	}
}

func sendCommandNormal(cmd kvserver.KVCommand) (string, error) {
	for _, addr := range peers {
		client, err := rpc.Dial("tcp", addr)
		if err != nil {
			continue
		}

		args := kvserver.SubmitArgs{Cmd: cmd}
		var reply kvserver.SubmitReply
		err = client.Call("KVServer.Submit", &args, &reply)
		client.Close()
		if err != nil {
			continue
		}

		if reply.Err == "" {
			return reply.Result, nil
		}

	}
	return "", fmt.Errorf("all peers failed")
}

func sendCommandWithRetry(cmd kvserver.KVCommand) string {
	for {
		for _, addr := range peers {
			client, err := rpc.Dial("tcp", addr)
			if err != nil {
				continue
			}

			args := kvserver.SubmitArgs{Cmd: cmd}
			var reply kvserver.SubmitReply
			err = client.Call("KVServer.Submit", &args, &reply)
			client.Close()
			if err == nil && reply.Err == "" {
				return reply.Result
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func runBench() {
	fmt.Println("Starting benchmark: 1000 sequential Puts...")
	startPut := time.Now()
	for i := 0; i < 1000; i++ {
		key := fmt.Sprintf("bench-key-%d", i)
		val := fmt.Sprintf("bench-val-%d", i)
		cmd := kvserver.KVCommand{Op: "Put", Key: key, Value: val}
		sendCommandWithRetry(cmd)
	}
	durationPut := time.Since(startPut)
	opsPut := float64(1000) / durationPut.Seconds()
	latencyPut := durationPut / 1000

	fmt.Printf("Puts completed in: %v\n", durationPut)
	fmt.Printf("Puts throughput: %.2f ops/sec\n", opsPut)
	fmt.Printf("Puts average latency: %v\n\n", latencyPut)

	fmt.Println("Starting benchmark: 1000 sequential Gets...")
	startGet := time.Now()
	for i := 0; i < 1000; i++ {
		key := fmt.Sprintf("bench-key-%d", i)
		cmd := kvserver.KVCommand{Op: "Get", Key: key}
		sendCommandWithRetry(cmd)
	}
	durationGet := time.Since(startGet)
	opsGet := float64(1000) / durationGet.Seconds()
	latencyGet := durationGet / 1000

	fmt.Printf("Gets completed in: %v\n", durationGet)
	fmt.Printf("Gets throughput: %.2f ops/sec\n", opsGet)
	fmt.Printf("Gets average latency: %v\n", latencyGet)
}

func runProbe() {
	fmt.Println("Probe started. Please kill the current leader now.")

	start := time.Now()
	attempts := 0

	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()

	for range ticker.C {
		fmt.Print(".")
		attempts++

		cmd := kvserver.KVCommand{
			Op:    "Put",
			Key:   "probe-key",
			Value: fmt.Sprintf("probe-val-%d", attempts),
		}

		success := false
		for _, addr := range peers {
			client, err := rpc.Dial("tcp", addr)
			if err != nil {
				continue
			}

			args := kvserver.SubmitArgs{Cmd: cmd}
			var reply kvserver.SubmitReply
			err = client.Call("KVServer.Submit", &args, &reply)
			client.Close()
			if err == nil && reply.Err == "" {
				success = true
				break
			}
		}

		if success {
			elapsed := time.Since(start)
			fmt.Println()
			fmt.Printf("First successful write returned in %v after %d attempts.\n", elapsed, attempts)
			return
		}
	}
}
