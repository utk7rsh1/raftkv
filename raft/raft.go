package raft

import (
	"log"
	"math/rand"
	"net"
	"net/rpc"
	"sync"
	"sync/atomic"
	"time"
)

type ApplyMsg struct {
	CommandIndex int
	Command      interface{}
}

type LogEntry struct {
	Term    int
	Command interface{}
}

type Role int

const (
	Follower Role = iota
	Candidate
	Leader
)

type Raft struct {
	mu        sync.Mutex
	peers     []string
	me        int
	applyCh   chan ApplyMsg
	timer     *time.Timer
	randGen   *rand.Rand
	listener  net.Listener
	killed    int32
	applyCond *sync.Cond

	currentTerm int
	votedFor    int
	log         []LogEntry

	commitIndex int
	lastApplied int
	role        Role

	nextIndex  []int
	matchIndex []int
}

type RequestVoteArgs struct {
	Term         int
	CandidateId  int
	LastLogIndex int
	LastLogTerm  int
}

type RequestVoteReply struct {
	Term        int
	VoteGranted bool
}

type AppendEntriesArgs struct {
	Term         int
	LeaderId     int
	PrevLogIndex int
	PrevLogTerm  int
	Entries      []LogEntry
	LeaderCommit int
}

type AppendEntriesReply struct {
	Term    int
	Success bool
}

func MakeRaft(peers []string, me int, applyCh chan ApplyMsg) (*Raft, net.Listener) {
	rf := &Raft{}
	rf.peers = peers
	rf.me = me
	rf.applyCh = applyCh
	rf.randGen = rand.New(rand.NewSource(time.Now().UnixNano() + int64(me)))

	rf.currentTerm = 0
	rf.votedFor = -1
	rf.log = make([]LogEntry, 0)
	rf.commitIndex = -1
	rf.lastApplied = -1
	rf.role = Follower
	rf.nextIndex = make([]int, len(peers))
	rf.matchIndex = make([]int, len(peers))
	rf.applyCond = sync.NewCond(&rf.mu)

	rpc.Register(rf)

	l, err := net.Listen("tcp", peers[me])
	if err != nil {
		log.Fatalf("node %d failed to listen on %s: %v", me, peers[me], err)
	}
	rf.listener = l

	go func() {
		for {
			conn, err := l.Accept()
			if err != nil {
				if rf.Killed() {
					return
				}
				continue
			}
			go rpc.ServeConn(conn)
		}
	}()

	rf.mu.Lock()
	rf.resetElectionTimer()
	rf.mu.Unlock()

	go rf.monitorElection()
	go rf.applyTicker()

	return rf, l
}

func (rf *Raft) Kill() {
	atomic.StoreInt32(&rf.killed, 1)
	rf.mu.Lock()
	if rf.timer != nil {
		rf.timer.Stop()
	}
	if rf.listener != nil {
		rf.listener.Close()
	}
	rf.applyCond.Broadcast()
	rf.mu.Unlock()
}

func (rf *Raft) Killed() bool {
	return atomic.LoadInt32(&rf.killed) == 1
}

func (rf *Raft) Start(command interface{}) (int, int, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if rf.Killed() {
		return -1, 0, false
	}

	if rf.role != Leader {
		return -1, 0, false
	}

	entry := LogEntry{
		Term:    rf.currentTerm,
		Command: command,
	}
	rf.log = append(rf.log, entry)
	lastIdx := len(rf.log) - 1
	rf.matchIndex[rf.me] = lastIdx

	for i, addr := range rf.peers {
		if i == rf.me {
			continue
		}
		go rf.sendAppendEntries(i, addr, rf.currentTerm)
	}

	return lastIdx, rf.currentTerm, true
}

func (rf *Raft) GetState() (int, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.currentTerm, rf.role == Leader
}

func (rf *Raft) getLastLogIndexAndTerm() (int, int) {
	if len(rf.log) == 0 {
		return -1, 0
	}
	return len(rf.log) - 1, rf.log[len(rf.log)-1].Term
}

func (rf *Raft) isLogUpToDate(lastLogIndex, lastLogTerm int) bool {
	myLastIdx, myLastTerm := rf.getLastLogIndexAndTerm()
	if lastLogTerm > myLastTerm {
		return true
	}
	if lastLogTerm == myLastTerm && lastLogIndex >= myLastIdx {
		return true
	}
	return false
}

func (rf *Raft) resetElectionTimer() {
	if rf.timer != nil {
		rf.timer.Stop()
	}
	d := time.Duration(300+rf.randGen.Intn(201)) * time.Millisecond
	if rf.timer == nil {
		rf.timer = time.NewTimer(d)
	} else {
		select {
		case <-rf.timer.C:
		default:
		}
		rf.timer.Reset(d)
	}
}

func (rf *Raft) stepDown(term int) {
	rf.role = Follower
	rf.currentTerm = term
	rf.votedFor = -1
}

func (rf *Raft) checkAndAdvanceCommitIndex() {
	if rf.role != Leader {
		return
	}
	highestN := rf.commitIndex
	for n := rf.commitIndex + 1; n < len(rf.log); n++ {
		if rf.log[n].Term == rf.currentTerm {
			count := 0
			for i := range rf.peers {
				if rf.matchIndex[i] >= n {
					count++
				}
			}
			if count > len(rf.peers)/2 {
				highestN = n
			}
		}
	}
	if highestN > rf.commitIndex {
		rf.commitIndex = highestN
		rf.applyCond.Broadcast()
	}
}

func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) error {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if rf.Killed() {
		reply.VoteGranted = false
		return nil
	}

	if args.Term < rf.currentTerm {
		reply.Term = rf.currentTerm
		reply.VoteGranted = false
		return nil
	}

	if args.Term > rf.currentTerm {
		rf.stepDown(args.Term)
	}

	if (rf.votedFor == -1 || rf.votedFor == args.CandidateId) && rf.isLogUpToDate(args.LastLogIndex, args.LastLogTerm) {
		rf.votedFor = args.CandidateId
		reply.VoteGranted = true
		rf.resetElectionTimer()
	} else {
		reply.VoteGranted = false
	}

	reply.Term = rf.currentTerm
	return nil
}

func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) error {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if rf.Killed() {
		reply.Success = false
		return nil
	}

	if args.Term < rf.currentTerm {
		reply.Term = rf.currentTerm
		reply.Success = false
		return nil
	}

	if args.Term >= rf.currentTerm {
		if args.Term > rf.currentTerm || rf.role != Follower {
			rf.stepDown(args.Term)
		}
		rf.resetElectionTimer()
	}

	if args.PrevLogIndex >= 0 {
		if args.PrevLogIndex >= len(rf.log) {
			reply.Term = rf.currentTerm
			reply.Success = false
			return nil
		}
		if rf.log[args.PrevLogIndex].Term != args.PrevLogTerm {
			reply.Term = rf.currentTerm
			reply.Success = false
			return nil
		}
	}

	startIndex := args.PrevLogIndex + 1
	for i, entry := range args.Entries {
		idx := startIndex + i
		if idx < len(rf.log) && idx >= 0 {
			if rf.log[idx].Term != entry.Term {
				rf.log = rf.log[:idx]
				rf.log = append(rf.log, args.Entries[i:]...)
				break
			}
		} else if idx >= len(rf.log) {
			rf.log = append(rf.log, args.Entries[i:]...)
			break
		}
	}

	if args.LeaderCommit > rf.commitIndex {
		lastNewEntryIdx := args.PrevLogIndex + len(args.Entries)
		if args.LeaderCommit < lastNewEntryIdx {
			rf.commitIndex = args.LeaderCommit
		} else {
			rf.commitIndex = lastNewEntryIdx
		}
		rf.applyCond.Broadcast()
	}

	reply.Term = rf.currentTerm
	reply.Success = true
	return nil
}

func (rf *Raft) monitorElection() {
	for !rf.Killed() {
		rf.mu.Lock()
		if rf.Killed() {
			rf.mu.Unlock()
			return
		}
		t := rf.timer
		rf.mu.Unlock()

		<-t.C

		rf.mu.Lock()
		if rf.Killed() {
			rf.mu.Unlock()
			return
		}
		if rf.role == Leader {
			rf.resetElectionTimer()
			rf.mu.Unlock()
			continue
		}

		rf.startElection()
		rf.mu.Unlock()
	}
}

func (rf *Raft) startElection() {
	rf.role = Candidate
	rf.currentTerm++
	rf.votedFor = rf.me
	rf.resetElectionTimer()

	term := rf.currentTerm
	lastLogIndex, lastLogTerm := rf.getLastLogIndexAndTerm()
	votes := 1

	for i, addr := range rf.peers {
		if i == rf.me {
			continue
		}
		go func(peerIdx int, peerAddr string) {
			args := RequestVoteArgs{
				Term:         term,
				CandidateId:  rf.me,
				LastLogIndex: lastLogIndex,
				LastLogTerm:  lastLogTerm,
			}
			var reply RequestVoteReply
			ok := Call(peerAddr, "Raft.RequestVote", &args, &reply)
			if !ok {
				return
			}

			rf.mu.Lock()
			defer rf.mu.Unlock()

			if reply.Term > rf.currentTerm {
				rf.stepDown(reply.Term)
				rf.resetElectionTimer()
				return
			}

			if rf.role != Candidate || rf.currentTerm != term || rf.Killed() {
				return
			}

			if reply.VoteGranted {
				votes++
				if votes > len(rf.peers)/2 {
					rf.becomeLeader()
				}
			}
		}(i, addr)
	}
}

func (rf *Raft) becomeLeader() {
	rf.role = Leader
	lastLogIndex, _ := rf.getLastLogIndexAndTerm()
	for i := range rf.peers {
		rf.nextIndex[i] = lastLogIndex + 1
		rf.matchIndex[i] = -1
	}
	rf.matchIndex[rf.me] = lastLogIndex

	if rf.timer != nil {
		rf.timer.Stop()
	}

	go rf.heartbeatLoop(rf.currentTerm)
}

func (rf *Raft) heartbeatLoop(term int) {
	for !rf.Killed() {
		rf.mu.Lock()
		if rf.role != Leader || rf.currentTerm != term || rf.Killed() {
			rf.mu.Unlock()
			return
		}

		for i, addr := range rf.peers {
			if i == rf.me {
				continue
			}
			go rf.sendAppendEntries(i, addr, term)
		}
		rf.mu.Unlock()

		time.Sleep(100 * time.Millisecond)
	}
}

func (rf *Raft) sendAppendEntries(peerIdx int, peerAddr string, term int) {
	rf.mu.Lock()
	if rf.role != Leader || rf.currentTerm != term || rf.Killed() {
		rf.mu.Unlock()
		return
	}

	next := rf.nextIndex[peerIdx]
	prevLogIndex := next - 1
	prevLogTerm := 0
	if prevLogIndex >= 0 {
		if prevLogIndex < len(rf.log) {
			prevLogTerm = rf.log[prevLogIndex].Term
		}
	}

	var entries []LogEntry
	if next < len(rf.log) {
		entries = make([]LogEntry, len(rf.log)-next)
		copy(entries, rf.log[next:])
	}

	args := AppendEntriesArgs{
		Term:         term,
		LeaderId:     rf.me,
		PrevLogIndex: prevLogIndex,
		PrevLogTerm:  prevLogTerm,
		Entries:      entries,
		LeaderCommit: rf.commitIndex,
	}
	rf.mu.Unlock()

	var reply AppendEntriesReply
	ok := Call(peerAddr, "Raft.AppendEntries", &args, &reply)
	if !ok {
		return
	}

	rf.mu.Lock()
	defer rf.mu.Unlock()

	if reply.Term > rf.currentTerm {
		rf.stepDown(reply.Term)
		rf.resetElectionTimer()
		return
	}

	if rf.role != Leader || rf.currentTerm != term || rf.Killed() {
		return
	}

	if reply.Success {
		newNext := next + len(entries)
		newMatch := prevLogIndex + len(entries)
		if newNext > rf.nextIndex[peerIdx] {
			rf.nextIndex[peerIdx] = newNext
		}
		if newMatch > rf.matchIndex[peerIdx] {
			rf.matchIndex[peerIdx] = newMatch
		}
		rf.checkAndAdvanceCommitIndex()
	} else {
		rf.nextIndex[peerIdx] = 0
		if rf.nextIndex[peerIdx] < 0 {
			rf.nextIndex[peerIdx] = 0
		}
	}
}

func (rf *Raft) applyTicker() {
	for !rf.Killed() {
		rf.mu.Lock()
		for rf.lastApplied >= rf.commitIndex && !rf.Killed() {
			rf.applyCond.Wait()
		}
		if rf.Killed() {
			rf.mu.Unlock()
			return
		}

		start := rf.lastApplied + 1
		end := rf.commitIndex

		var entries []LogEntry
		if start <= end && start >= 0 && end < len(rf.log) {
			entries = make([]LogEntry, end-start+1)
			copy(entries, rf.log[start:end+1])
		}
		rf.mu.Unlock()

		for i, entry := range entries {
			msg := ApplyMsg{
				CommandIndex: start + i,
				Command:      entry.Command,
			}
			rf.applyCh <- msg
		}

		rf.mu.Lock()
		if end > rf.lastApplied {
			rf.lastApplied = end
		}
		rf.mu.Unlock()
	}
}

func Call(addr string, method string, args interface{}, reply interface{}) bool {
	conn, err := net.DialTimeout("tcp", addr, 200*time.Millisecond)
	if err != nil {
		return false
	}
	defer conn.Close()

	conn.SetDeadline(time.Now().Add(500 * time.Millisecond))

	client := rpc.NewClient(conn)
	defer client.Close()

	err = client.Call(method, args, reply)
	return err == nil
}
