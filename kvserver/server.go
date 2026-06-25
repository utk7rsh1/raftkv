package kvserver

import (
	"encoding/gob"
	"errors"
	"log"
	"sync"
	"time"

	"raftkv/raft"
)

type KVCommand struct {
	Op    string
	Key   string
	Value string
}

type KVStore struct {
	mu sync.Mutex
	db map[string]string
}

func NewKVStore() *KVStore {
	return &KVStore{
		db: make(map[string]string),
	}
}

func (kv *KVStore) Apply(cmd KVCommand) string {
	kv.mu.Lock()
	defer kv.mu.Unlock()

	switch cmd.Op {
	case "Put":
		kv.db[cmd.Key] = cmd.Value
		return ""
	case "Get":
		return kv.db[cmd.Key]
	case "Delete":
		delete(kv.db, cmd.Key)
		return ""
	default:
		return ""
	}
}

type KVServer struct {
	mu      sync.Mutex
	rf      *raft.Raft
	store   *KVStore
	applyCh chan raft.ApplyMsg
	pending map[int]chan string
}

func NewKVServer(rf *raft.Raft, applyCh chan raft.ApplyMsg) *KVServer {
	kv := &KVServer{
		rf:      rf,
		store:   NewKVStore(),
		applyCh: applyCh,
		pending: make(map[int]chan string),
	}

	go kv.applyLoop()

	return kv
}

type SubmitArgs struct {
	Cmd KVCommand
}

type SubmitReply struct {
	Result string
	Err    string
}

func (kv *KVServer) Submit(args *SubmitArgs, reply *SubmitReply) error {
	idx, _, isLeader := kv.rf.Start(args.Cmd)
	if !isLeader {
		reply.Err = "not leader"
		return nil
	}

	ch := make(chan string, 1)
	kv.mu.Lock()
	kv.pending[idx] = ch
	kv.mu.Unlock()

	select {
	case res := <-ch:
		reply.Result = res
		reply.Err = ""
	case <-time.After(2 * time.Second):
		kv.mu.Lock()
		delete(kv.pending, idx)
		kv.mu.Unlock()
		reply.Err = "timeout"
	}

	return nil
}

func (kv *KVServer) applyLoop() {
	for !kv.rf.Killed() {
		select {
		case msg, ok := <-kv.applyCh:
			if !ok {
				return
			}
			cmd, ok := msg.Command.(KVCommand)
			if !ok {
				log.Printf("KVServer applyLoop error: applied command is not a KVCommand: %T", msg.Command)
				continue
			}

			res := kv.store.Apply(cmd)

			kv.mu.Lock()
			ch, exists := kv.pending[msg.CommandIndex]
			if exists {
				select {
				case ch <- res:
				default:
				}
				delete(kv.pending, msg.CommandIndex)
			}
			kv.mu.Unlock()
		case <-time.After(100 * time.Millisecond):

			if kv.rf.Killed() {
				return
			}
		}
	}
}

func init() {

	gob.Register(KVCommand{})
}

var (
	ErrNotLeader = errors.New("not leader")
	ErrTimeout   = errors.New("timeout")
)
