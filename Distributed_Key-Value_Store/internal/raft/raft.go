package raft

import (
	"context"
	"math/rand"
	"sync"
	"time"

	"distributed-kvstore/pkg/api"
)

const (
	// 选举超时时间范围 (毫秒)
	ElectionTimeoutMin = 150
	ElectionTimeoutMax = 300

	// 心跳间隔 (毫秒)
	HeartbeatInterval = 50
)

// Raft 表示一个 Raft 节点
type Raft struct {
	mu sync.RWMutex

	// 持久化状态
	currentTerm uint64
	votedFor    api.NodeID
	log         []api.RaftLogEntry

	// 易失状态
	commitIndex uint64
	lastApplied uint64

	// Leader 状态 (选举后重新初始化)
	nextIndex  map[api.NodeID]uint64
	matchIndex map[api.NodeID]uint64

	// 节点信息
	id       api.NodeID
	peers    []api.NodeID
	state    api.RaftState
	leaderID api.NodeID

	// 通信通道
	applyCh     chan api.RaftLogEntry
	voteCh      chan bool
	heartbeatCh chan bool

	// 持久化接口
	persister Persister

	// 网络接口
	transport Transport

	// 上下文控制
	ctx    context.Context
	cancel context.CancelFunc
}

// Persister 持久化接口
type Persister interface {
	SaveState(term uint64, votedFor api.NodeID, log []api.RaftLogEntry) error
	LoadState() (uint64, api.NodeID, []api.RaftLogEntry, error)
}

// Transport 网络传输接口
type Transport interface {
	SendRequestVote(target api.NodeID, req *RequestVoteRequest) (*RequestVoteResponse, error)
	SendAppendEntries(target api.NodeID, req *AppendEntriesRequest) (*AppendEntriesResponse, error)
}

// RequestVoteRequest 投票请求
type RequestVoteRequest struct {
	Term         uint64     `json:"term"`
	CandidateID  api.NodeID `json:"candidate_id"`
	LastLogIndex uint64     `json:"last_log_index"`
	LastLogTerm  uint64     `json:"last_log_term"`
}

// RequestVoteResponse 投票响应
type RequestVoteResponse struct {
	Term        uint64 `json:"term"`
	VoteGranted bool   `json:"vote_granted"`
}

// AppendEntriesRequest 日志追加请求
type AppendEntriesRequest struct {
	Term         uint64             `json:"term"`
	LeaderID     api.NodeID         `json:"leader_id"`
	PrevLogIndex uint64             `json:"prev_log_index"`
	PrevLogTerm  uint64             `json:"prev_log_term"`
	Entries      []api.RaftLogEntry `json:"entries"`
	LeaderCommit uint64             `json:"leader_commit"`
}

// AppendEntriesResponse 日志追加响应
type AppendEntriesResponse struct {
	Term    uint64 `json:"term"`
	Success bool   `json:"success"`
}

// NewRaft 创建新的 Raft 节点
func NewRaft(id api.NodeID, peers []api.NodeID, persister Persister, transport Transport, applyCh chan api.RaftLogEntry) *Raft {
	ctx, cancel := context.WithCancel(context.Background())

	rf := &Raft{
		id:          id,
		peers:       peers,
		state:       api.Follower,
		applyCh:     applyCh,
		voteCh:      make(chan bool, 1),
		heartbeatCh: make(chan bool, 1),
		persister:   persister,
		transport:   transport,
		ctx:         ctx,
		cancel:      cancel,
		nextIndex:   make(map[api.NodeID]uint64),
		matchIndex:  make(map[api.NodeID]uint64),
	}

	// 从持久化存储加载状态
	rf.loadState()

	// 启动 Raft 协议
	go rf.run()

	return rf
}

// Start 提交新的命令到 Raft 日志
func (rf *Raft) Start(command api.KVRequest) (uint64, uint64, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if rf.state != api.Leader {
		return 0, 0, false
	}

	// 创建新的日志条目
	entry := api.RaftLogEntry{
		Index:     rf.getLastLogIndex() + 1,
		Term:      rf.currentTerm,
		Command:   command,
		Timestamp: time.Now(),
	}

	rf.log = append(rf.log, entry)
	rf.persist()

	// 立即发送心跳以快速复制日志
	go rf.sendHeartbeats()

	return entry.Index, entry.Term, true
}

// GetState 获取当前状态
func (rf *Raft) GetState() (uint64, bool) {
	rf.mu.RLock()
	defer rf.mu.RUnlock()

	return rf.currentTerm, rf.state == api.Leader
}

// GetLeader 获取当前 Leader
func (rf *Raft) GetLeader() api.NodeID {
	rf.mu.RLock()
	defer rf.mu.RUnlock()

	return rf.leaderID
}

// Stop 停止 Raft 节点
func (rf *Raft) Stop() {
	rf.cancel()
}

// run 运行 Raft 主循环
func (rf *Raft) run() {
	for {
		select {
		case <-rf.ctx.Done():
			return
		default:
			switch rf.state {
			case api.Follower:
				rf.runFollower()
			case api.Candidate:
				rf.runCandidate()
			case api.Leader:
				rf.runLeader()
			}
		}
	}
}

// runFollower 运行 Follower 状态
func (rf *Raft) runFollower() {
	timeout := rf.getElectionTimeout()

	select {
	case <-rf.ctx.Done():
		return
	case <-rf.heartbeatCh:
		// 收到心跳，继续作为 Follower
	case <-rf.voteCh:
		// 投票给了某个候选人，继续作为 Follower
	case <-time.After(timeout):
		// 选举超时，转为候选人
		rf.mu.Lock()
		rf.state = api.Candidate
		rf.mu.Unlock()
	}
}

// runCandidate 运行 Candidate 状态
func (rf *Raft) runCandidate() {
	rf.mu.Lock()
	rf.currentTerm++
	rf.votedFor = rf.id
	rf.persist()
	rf.mu.Unlock()

	// 发起选举
	votes := rf.startElection()

	timeout := rf.getElectionTimeout()

	select {
	case <-rf.ctx.Done():
		return
	case <-rf.heartbeatCh:
		// 收到心跳，说明有新的 Leader，转为 Follower
		rf.mu.Lock()
		rf.state = api.Follower
		rf.mu.Unlock()
	case <-time.After(timeout):
		// 选举超时，重新开始选举
	default:
		// 检查是否获得多数票
		if votes > len(rf.peers)/2 {
			rf.mu.Lock()
			rf.state = api.Leader
			rf.leaderID = rf.id
			rf.initLeaderState()
			rf.mu.Unlock()

			// 立即发送心跳确立领导地位
			go rf.sendHeartbeats()
		}
	}
}

// runLeader 运行 Leader 状态
func (rf *Raft) runLeader() {
	// 发送心跳
	rf.sendHeartbeats()

	// 等待心跳间隔
	select {
	case <-rf.ctx.Done():
		return
	case <-time.After(time.Duration(HeartbeatInterval) * time.Millisecond):
		// 继续下一轮心跳
	}
}

// getElectionTimeout 获取随机的选举超时时间
func (rf *Raft) getElectionTimeout() time.Duration {
	timeout := ElectionTimeoutMin + rand.Intn(ElectionTimeoutMax-ElectionTimeoutMin)
	return time.Duration(timeout) * time.Millisecond
}

// getLastLogIndex 获取最后一个日志条目的索引
func (rf *Raft) getLastLogIndex() uint64 {
	if len(rf.log) == 0 {
		return 0
	}
	return rf.log[len(rf.log)-1].Index
}

// getLastLogTerm 获取最后一个日志条目的任期
func (rf *Raft) getLastLogTerm() uint64 {
	if len(rf.log) == 0 {
		return 0
	}
	return rf.log[len(rf.log)-1].Term
}

// persist 持久化状态
func (rf *Raft) persist() {
	if rf.persister != nil {
		rf.persister.SaveState(rf.currentTerm, rf.votedFor, rf.log)
	}
}

// loadState 加载持久化状态
func (rf *Raft) loadState() {
	if rf.persister != nil {
		term, votedFor, log, err := rf.persister.LoadState()
		if err == nil {
			rf.currentTerm = term
			rf.votedFor = votedFor
			rf.log = log
		}
	}
}

// initLeaderState 初始化 Leader 状态
func (rf *Raft) initLeaderState() {
	lastLogIndex := rf.getLastLogIndex()

	for _, peer := range rf.peers {
		if peer != rf.id {
			rf.nextIndex[peer] = lastLogIndex + 1
			rf.matchIndex[peer] = 0
		}
	}
}
