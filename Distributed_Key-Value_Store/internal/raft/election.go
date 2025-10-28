package raft

import (
	"sync"
	"time"

	"distributed-kvstore/pkg/api"
)

// startElection 发起选举
func (rf *Raft) startElection() int {
	rf.mu.RLock()
	term := rf.currentTerm
	candidateID := rf.id
	lastLogIndex := rf.getLastLogIndex()
	lastLogTerm := rf.getLastLogTerm()
	peers := make([]api.NodeID, len(rf.peers))
	copy(peers, rf.peers)
	rf.mu.RUnlock()

	votes := 1 // 给自己投票
	var mu sync.Mutex
	var wg sync.WaitGroup

	// 并发向所有节点发送投票请求
	for _, peer := range peers {
		if peer == rf.id {
			continue
		}

		wg.Add(1)
		go func(peerID api.NodeID) {
			defer wg.Done()

			req := &RequestVoteRequest{
				Term:         term,
				CandidateID:  candidateID,
				LastLogIndex: lastLogIndex,
				LastLogTerm:  lastLogTerm,
			}

			resp, err := rf.transport.SendRequestVote(peerID, req)
			if err != nil {
				return
			}

			rf.mu.Lock()
			defer rf.mu.Unlock()

			// 检查任期是否过期
			if resp.Term > rf.currentTerm {
				rf.currentTerm = resp.Term
				rf.votedFor = ""
				rf.state = api.Follower
				rf.persist()
				return
			}

			// 如果还是候选人状态且任期匹配，统计票数
			if rf.state == api.Candidate && resp.Term == rf.currentTerm && resp.VoteGranted {
				mu.Lock()
				votes++
				mu.Unlock()
			}
		}(peer)
	}

	// 等待所有投票请求完成或超时
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(time.Duration(ElectionTimeoutMin) * time.Millisecond):
		// 投票超时
	}

	mu.Lock()
	defer mu.Unlock()
	return votes
}

// RequestVote 处理投票请求
func (rf *Raft) RequestVote(req *RequestVoteRequest) *RequestVoteResponse {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	resp := &RequestVoteResponse{
		Term:        rf.currentTerm,
		VoteGranted: false,
	}

	// 如果请求的任期小于当前任期，拒绝投票
	if req.Term < rf.currentTerm {
		return resp
	}

	// 如果请求的任期大于当前任期，更新当前任期并转为 Follower
	if req.Term > rf.currentTerm {
		rf.currentTerm = req.Term
		rf.votedFor = ""
		rf.state = api.Follower
		rf.leaderID = ""
	}

	resp.Term = rf.currentTerm

	// 检查是否可以投票
	canVote := (rf.votedFor == "" || rf.votedFor == req.CandidateID)

	// 检查候选人的日志是否至少和自己一样新
	lastLogIndex := rf.getLastLogIndex()
	lastLogTerm := rf.getLastLogTerm()

	logUpToDate := (req.LastLogTerm > lastLogTerm) ||
		(req.LastLogTerm == lastLogTerm && req.LastLogIndex >= lastLogIndex)

	if canVote && logUpToDate {
		rf.votedFor = req.CandidateID
		rf.state = api.Follower
		resp.VoteGranted = true

		// 重置选举超时
		select {
		case rf.voteCh <- true:
		default:
		}
	}

	rf.persist()
	return resp
}
