package raft

import (
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"sync"
	"time"
)

// NodeState 表示Raft节点的状态
type NodeState int

const (
	Follower NodeState = iota
	Candidate
	Leader
)

func (s NodeState) String() string {
	switch s {
	case Follower:
		return "Follower"
	case Candidate:
		return "Candidate"
	case Leader:
		return "Leader"
	default:
		return "Unknown"
	}
}

// LogEntry 表示Raft日志条目
type LogEntry struct {
	Term    int         `json:"term"`
	Index   int         `json:"index"`
	Command interface{} `json:"command"`
}

// AppendEntriesArgs RPC参数
type AppendEntriesArgs struct {
	Term         int        `json:"term"`
	LeaderID     string     `json:"leader_id"`
	PrevLogIndex int        `json:"prev_log_index"`
	PrevLogTerm  int        `json:"prev_log_term"`
	Entries      []LogEntry `json:"entries"`
	LeaderCommit int        `json:"leader_commit"`
}

// AppendEntriesReply RPC回复
type AppendEntriesReply struct {
	Term    int  `json:"term"`
	Success bool `json:"success"`
}

// RequestVoteArgs RPC参数
type RequestVoteArgs struct {
	Term         int    `json:"term"`
	CandidateID  string `json:"candidate_id"`
	LastLogIndex int    `json:"last_log_index"`
	LastLogTerm  int    `json:"last_log_term"`
}

// RequestVoteReply RPC回复
type RequestVoteReply struct {
	Term        int  `json:"term"`
	VoteGranted bool `json:"vote_granted"`
}

// RaftNode 表示一个Raft节点
type RaftNode struct {
	mu sync.RWMutex

	// 持久化状态
	currentTerm int
	votedFor    string
	log         []LogEntry

	// 易失状态
	commitIndex int
	lastApplied int

	// Leader状态（选举后重新初始化）
	nextIndex  map[string]int
	matchIndex map[string]int

	// 节点信息
	id    string
	peers map[string]RaftPeer
	state NodeState

	// 选举超时
	electionTimeout  time.Duration
	heartbeatTimeout time.Duration
	lastHeartbeat    time.Time

	// 应用状态机的通道
	applyCh chan LogEntry

	// 停止信号
	stopCh chan struct{}

	// 持久化接口
	persister Persister

	// 日志
	logger *log.Logger
}

// RaftPeer 表示其他Raft节点的接口
type RaftPeer interface {
	RequestVote(args *RequestVoteArgs) (*RequestVoteReply, error)
	AppendEntries(args *AppendEntriesArgs) (*AppendEntriesReply, error)
	GetID() string
}

// Persister 持久化接口
type Persister interface {
	SaveRaftState(data []byte) error
	LoadRaftState() ([]byte, error)
}

// NewRaftNode 创建新的Raft节点
func NewRaftNode(id string, peers map[string]RaftPeer, persister Persister, applyCh chan LogEntry) *RaftNode {
	rf := &RaftNode{
		id:               id,
		peers:            peers,
		state:            Follower,
		currentTerm:      0,
		votedFor:         "",
		log:              make([]LogEntry, 1), // 索引0为空条目
		commitIndex:      0,
		lastApplied:      0,
		nextIndex:        make(map[string]int),
		matchIndex:       make(map[string]int),
		electionTimeout:  time.Duration(150+rand.Intn(150)) * time.Millisecond,
		heartbeatTimeout: 50 * time.Millisecond,
		lastHeartbeat:    time.Now(),
		applyCh:          applyCh,
		stopCh:           make(chan struct{}),
		persister:        persister,
		logger:           log.New(log.Writer(), fmt.Sprintf("[Raft-%s] ", id), log.LstdFlags),
	}

	// 尝试从持久化存储恢复状态
	rf.readPersist()

	return rf
}

// Start 启动Raft节点
func (rf *RaftNode) Start() {
	go rf.ticker()
}

// Stop 停止Raft节点
func (rf *RaftNode) Stop() {
	close(rf.stopCh)
}

// ticker 主循环
func (rf *RaftNode) ticker() {
	for {
		select {
		case <-rf.stopCh:
			return
		default:
			rf.mu.Lock()
			state := rf.state
			rf.mu.Unlock()

			switch state {
			case Follower:
				rf.runFollower()
			case Candidate:
				rf.runCandidate()
			case Leader:
				rf.runLeader()
			}
		}
	}
}

// runFollower Follower状态的处理逻辑
func (rf *RaftNode) runFollower() {
	rf.mu.Lock()
	timeout := rf.electionTimeout
	lastHeartbeat := rf.lastHeartbeat
	rf.mu.Unlock()

	if time.Since(lastHeartbeat) > timeout {
		rf.mu.Lock()
		rf.state = Candidate
		rf.mu.Unlock()
		rf.logger.Printf("Election timeout, becoming candidate")
	} else {
		time.Sleep(10 * time.Millisecond)
	}
}

// runCandidate Candidate状态的处理逻辑
func (rf *RaftNode) runCandidate() {
	rf.mu.Lock()
	rf.currentTerm++
	rf.votedFor = rf.id
	rf.lastHeartbeat = time.Now()
	currentTerm := rf.currentTerm
	lastLogIndex := len(rf.log) - 1
	lastLogTerm := 0
	if lastLogIndex > 0 {
		lastLogTerm = rf.log[lastLogIndex].Term
	}
	rf.persist()
	rf.mu.Unlock()

	rf.logger.Printf("Starting election for term %d", currentTerm)

	// 发送RequestVote RPC
	votes := 1 // 自己的票
	var wg sync.WaitGroup
	var voteMu sync.Mutex

	for _, peer := range rf.peers {
		wg.Add(1)
		go func(peer RaftPeer) {
			defer wg.Done()

			args := &RequestVoteArgs{
				Term:         currentTerm,
				CandidateID:  rf.id,
				LastLogIndex: lastLogIndex,
				LastLogTerm:  lastLogTerm,
			}

			reply, err := peer.RequestVote(args)
			if err != nil {
				rf.logger.Printf("RequestVote to %s failed: %v", peer.GetID(), err)
				return
			}

			rf.mu.Lock()
			if reply.Term > rf.currentTerm {
				rf.currentTerm = reply.Term
				rf.votedFor = ""
				rf.state = Follower
				rf.persist()
				rf.mu.Unlock()
				return
			}
			rf.mu.Unlock()

			if reply.VoteGranted {
				voteMu.Lock()
				votes++
				voteMu.Unlock()
			}
		}(peer)
	}

	wg.Wait()

	rf.mu.Lock()
	if rf.state == Candidate && votes > len(rf.peers)/2 {
		rf.state = Leader
		rf.logger.Printf("Became leader for term %d with %d votes", rf.currentTerm, votes)
		rf.initLeaderState()
	} else if rf.state == Candidate {
		rf.state = Follower
		rf.logger.Printf("Lost election for term %d with %d votes", rf.currentTerm, votes)
	}
	rf.mu.Unlock()
}

// runLeader Leader状态的处理逻辑
func (rf *RaftNode) runLeader() {
	rf.sendHeartbeats()
	time.Sleep(rf.heartbeatTimeout)
}

// initLeaderState 初始化Leader状态
func (rf *RaftNode) initLeaderState() {
	lastLogIndex := len(rf.log) - 1
	for peerID := range rf.peers {
		rf.nextIndex[peerID] = lastLogIndex + 1
		rf.matchIndex[peerID] = 0
	}
}

// sendHeartbeats 发送心跳
func (rf *RaftNode) sendHeartbeats() {
	rf.mu.RLock()
	if rf.state != Leader {
		rf.mu.RUnlock()
		return
	}

	currentTerm := rf.currentTerm
	leaderID := rf.id
	commitIndex := rf.commitIndex
	rf.mu.RUnlock()

	for _, peer := range rf.peers {
		go func(peer RaftPeer) {
			rf.mu.RLock()
			nextIndex := rf.nextIndex[peer.GetID()]
			prevLogIndex := nextIndex - 1
			prevLogTerm := 0
			if prevLogIndex > 0 && prevLogIndex < len(rf.log) {
				prevLogTerm = rf.log[prevLogIndex].Term
			}

			entries := make([]LogEntry, 0)
			if nextIndex < len(rf.log) {
				entries = rf.log[nextIndex:]
			}
			rf.mu.RUnlock()

			args := &AppendEntriesArgs{
				Term:         currentTerm,
				LeaderID:     leaderID,
				PrevLogIndex: prevLogIndex,
				PrevLogTerm:  prevLogTerm,
				Entries:      entries,
				LeaderCommit: commitIndex,
			}

			reply, err := peer.AppendEntries(args)
			if err != nil {
				return
			}

			rf.mu.Lock()
			if reply.Term > rf.currentTerm {
				rf.currentTerm = reply.Term
				rf.votedFor = ""
				rf.state = Follower
				rf.persist()
				rf.mu.Unlock()
				return
			}

			if rf.state == Leader && args.Term == rf.currentTerm {
				if reply.Success {
					rf.nextIndex[peer.GetID()] = prevLogIndex + len(entries) + 1
					rf.matchIndex[peer.GetID()] = prevLogIndex + len(entries)
				} else {
					rf.nextIndex[peer.GetID()] = max(1, rf.nextIndex[peer.GetID()]-1)
				}
			}
			rf.mu.Unlock()
		}(peer)
	}
}

// Submit 提交新的日志条目
func (rf *RaftNode) Submit(command interface{}) (int, int, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if rf.state != Leader {
		return -1, rf.currentTerm, false
	}

	index := len(rf.log)
	entry := LogEntry{
		Term:    rf.currentTerm,
		Index:   index,
		Command: command,
	}

	rf.log = append(rf.log, entry)
	rf.persist()

	// 对于单节点集群，立即提交并应用日志条目
	if len(rf.peers) == 0 {
		rf.commitIndex = index
		rf.applyLogs()
	}

	rf.logger.Printf("Submitted command at index %d, term %d", index, rf.currentTerm)
	return index, rf.currentTerm, true
}

// RequestVote 处理RequestVote RPC
func (rf *RaftNode) RequestVote(args *RequestVoteArgs) *RequestVoteReply {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	reply := &RequestVoteReply{
		Term:        rf.currentTerm,
		VoteGranted: false,
	}

	if args.Term > rf.currentTerm {
		rf.currentTerm = args.Term
		rf.votedFor = ""
		rf.state = Follower
		rf.persist()
	}

	if args.Term < rf.currentTerm {
		return reply
	}

	lastLogIndex := len(rf.log) - 1
	lastLogTerm := 0
	if lastLogIndex > 0 {
		lastLogTerm = rf.log[lastLogIndex].Term
	}

	logUpToDate := args.LastLogTerm > lastLogTerm ||
		(args.LastLogTerm == lastLogTerm && args.LastLogIndex >= lastLogIndex)

	if (rf.votedFor == "" || rf.votedFor == args.CandidateID) && logUpToDate {
		rf.votedFor = args.CandidateID
		rf.lastHeartbeat = time.Now()
		reply.VoteGranted = true
		rf.persist()
		rf.logger.Printf("Voted for %s in term %d", args.CandidateID, args.Term)
	}

	reply.Term = rf.currentTerm
	return reply
}

// AppendEntries 处理AppendEntries RPC
func (rf *RaftNode) AppendEntries(args *AppendEntriesArgs) *AppendEntriesReply {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	reply := &AppendEntriesReply{
		Term:    rf.currentTerm,
		Success: false,
	}

	if args.Term > rf.currentTerm {
		rf.currentTerm = args.Term
		rf.votedFor = ""
		rf.state = Follower
		rf.persist()
	}

	if args.Term < rf.currentTerm {
		return reply
	}

	rf.lastHeartbeat = time.Now()
	rf.state = Follower

	// 检查日志一致性
	if args.PrevLogIndex > 0 && (args.PrevLogIndex >= len(rf.log) ||
		rf.log[args.PrevLogIndex].Term != args.PrevLogTerm) {
		return reply
	}

	// 追加新条目
	if len(args.Entries) > 0 {
		rf.log = rf.log[:args.PrevLogIndex+1]
		rf.log = append(rf.log, args.Entries...)
		rf.persist()
	}

	// 更新commitIndex
	if args.LeaderCommit > rf.commitIndex {
		rf.commitIndex = min(args.LeaderCommit, len(rf.log)-1)
		rf.applyLogs()
	}

	reply.Success = true
	reply.Term = rf.currentTerm
	return reply
}

// applyLogs 应用已提交的日志
func (rf *RaftNode) applyLogs() {
	for rf.lastApplied < rf.commitIndex {
		rf.lastApplied++
		if rf.lastApplied < len(rf.log) {
			entry := rf.log[rf.lastApplied]
			select {
			case rf.applyCh <- entry:
			default:
			}
		}
	}
}

// persist 持久化状态
func (rf *RaftNode) persist() {
	data := rf.encodeState()
	rf.persister.SaveRaftState(data)
}

// readPersist 读取持久化状态
func (rf *RaftNode) readPersist() {
	data, err := rf.persister.LoadRaftState()
	if err != nil || len(data) == 0 {
		return
	}

	var state struct {
		CurrentTerm int        `json:"current_term"`
		VotedFor    string     `json:"voted_for"`
		Log         []LogEntry `json:"log"`
	}

	if err := json.Unmarshal(data, &state); err != nil {
		rf.logger.Printf("Failed to decode persisted state: %v", err)
		return
	}

	rf.currentTerm = state.CurrentTerm
	rf.votedFor = state.VotedFor
	rf.log = state.Log
}

// encodeState 编码状态
func (rf *RaftNode) encodeState() []byte {
	state := struct {
		CurrentTerm int        `json:"current_term"`
		VotedFor    string     `json:"voted_for"`
		Log         []LogEntry `json:"log"`
	}{
		CurrentTerm: rf.currentTerm,
		VotedFor:    rf.votedFor,
		Log:         rf.log,
	}

	data, _ := json.Marshal(state)
	return data
}

// GetState 获取当前状态
func (rf *RaftNode) GetState() (int, bool) {
	rf.mu.RLock()
	defer rf.mu.RUnlock()
	return rf.currentTerm, rf.state == Leader
}

// IsLeader 检查是否为Leader
func (rf *RaftNode) IsLeader() bool {
	rf.mu.RLock()
	defer rf.mu.RUnlock()
	return rf.state == Leader
}

// 辅助函数
func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}

func max(a, b int) int {
	if a > b {
		return a
	}
	return b
}