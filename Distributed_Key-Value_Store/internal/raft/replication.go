package raft

import (
	"sync"
	"time"

	"distributed-kvstore/pkg/api"
)

// sendHeartbeats 发送心跳到所有 Follower
func (rf *Raft) sendHeartbeats() {
	rf.mu.RLock()
	if rf.state != api.Leader {
		rf.mu.RUnlock()
		return
	}

	peers := make([]api.NodeID, len(rf.peers))
	copy(peers, rf.peers)
	rf.mu.RUnlock()

	var wg sync.WaitGroup

	for _, peer := range peers {
		if peer == rf.id {
			continue
		}

		wg.Add(1)
		go func(peerID api.NodeID) {
			defer wg.Done()
			rf.sendAppendEntries(peerID)
		}(peer)
	}

	wg.Wait()
}

// sendAppendEntries 向指定节点发送日志追加请求
func (rf *Raft) sendAppendEntries(peerID api.NodeID) {
	rf.mu.Lock()

	if rf.state != api.Leader {
		rf.mu.Unlock()
		return
	}

	nextIndex := rf.nextIndex[peerID]
	prevLogIndex := nextIndex - 1
	var prevLogTerm uint64

	// 获取前一个日志条目的任期
	if prevLogIndex > 0 {
		for _, entry := range rf.log {
			if entry.Index == prevLogIndex {
				prevLogTerm = entry.Term
				break
			}
		}
	}

	// 准备要发送的日志条目
	var entries []api.RaftLogEntry
	for _, entry := range rf.log {
		if entry.Index >= nextIndex {
			entries = append(entries, entry)
		}
	}

	req := &AppendEntriesRequest{
		Term:         rf.currentTerm,
		LeaderID:     rf.id,
		PrevLogIndex: prevLogIndex,
		PrevLogTerm:  prevLogTerm,
		Entries:      entries,
		LeaderCommit: rf.commitIndex,
	}

	rf.mu.Unlock()

	// 发送请求
	resp, err := rf.transport.SendAppendEntries(peerID, req)
	if err != nil {
		return
	}

	rf.mu.Lock()
	defer rf.mu.Unlock()

	// 检查任期
	if resp.Term > rf.currentTerm {
		rf.currentTerm = resp.Term
		rf.votedFor = ""
		rf.state = api.Follower
		rf.leaderID = ""
		rf.persist()
		return
	}

	// 只有在还是 Leader 且任期匹配时才处理响应
	if rf.state != api.Leader || req.Term != rf.currentTerm {
		return
	}

	if resp.Success {
		// 成功复制，更新 nextIndex 和 matchIndex
		if len(entries) > 0 {
			rf.nextIndex[peerID] = entries[len(entries)-1].Index + 1
			rf.matchIndex[peerID] = entries[len(entries)-1].Index
		}

		// 检查是否可以提交新的日志条目
		rf.updateCommitIndex()
	} else {
		// 复制失败，减少 nextIndex 重试
		if rf.nextIndex[peerID] > 1 {
			rf.nextIndex[peerID]--
		}
	}
}

// AppendEntries 处理日志追加请求
func (rf *Raft) AppendEntries(req *AppendEntriesRequest) *AppendEntriesResponse {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	resp := &AppendEntriesResponse{
		Term:    rf.currentTerm,
		Success: false,
	}

	// 如果请求的任期小于当前任期，拒绝请求
	if req.Term < rf.currentTerm {
		return resp
	}

	// 如果请求的任期大于等于当前任期，更新状态
	if req.Term >= rf.currentTerm {
		rf.currentTerm = req.Term
		rf.votedFor = ""
		rf.state = api.Follower
		rf.leaderID = req.LeaderID
		rf.persist()
	}

	resp.Term = rf.currentTerm

	// 重置选举超时
	select {
	case rf.heartbeatCh <- true:
	default:
	}

	// 检查日志一致性
	if req.PrevLogIndex > 0 {
		found := false
		for _, entry := range rf.log {
			if entry.Index == req.PrevLogIndex && entry.Term == req.PrevLogTerm {
				found = true
				break
			}
		}
		if !found {
			return resp
		}
	}

	// 删除冲突的日志条目
	if len(req.Entries) > 0 {
		// 找到第一个冲突的位置
		conflictIndex := -1
		for i, newEntry := range req.Entries {
			found := false
			for j, existingEntry := range rf.log {
				if existingEntry.Index == newEntry.Index {
					if existingEntry.Term != newEntry.Term {
						// 发现冲突，删除从这里开始的所有条目
						rf.log = rf.log[:j]
						conflictIndex = i
					}
					found = true
					break
				}
			}
			if !found {
				conflictIndex = i
				break
			}
		}

		// 追加新的日志条目
		if conflictIndex >= 0 {
			rf.log = append(rf.log, req.Entries[conflictIndex:]...)
		}
	}

	// 更新提交索引
	if req.LeaderCommit > rf.commitIndex {
		lastNewIndex := rf.getLastLogIndex()
		if req.LeaderCommit < lastNewIndex {
			rf.commitIndex = req.LeaderCommit
		} else {
			rf.commitIndex = lastNewIndex
		}

		// 应用已提交的日志条目
		rf.applyCommittedEntries()
	}

	rf.persist()
	resp.Success = true
	return resp
}

// updateCommitIndex 更新提交索引
func (rf *Raft) updateCommitIndex() {
	if rf.state != api.Leader {
		return
	}

	// 找到大多数节点都已复制的最大索引
	for index := rf.getLastLogIndex(); index > rf.commitIndex; index-- {
		count := 1 // Leader 自己

		// 检查这个索引是否在当前任期内
		var termMatches bool
		for _, entry := range rf.log {
			if entry.Index == index && entry.Term == rf.currentTerm {
				termMatches = true
				break
			}
		}

		if !termMatches {
			continue
		}

		// 统计有多少个节点已经复制了这个索引
		for _, peer := range rf.peers {
			if peer != rf.id && rf.matchIndex[peer] >= index {
				count++
			}
		}

		// 如果大多数节点都已复制，则可以提交
		if count > len(rf.peers)/2 {
			rf.commitIndex = index
			rf.applyCommittedEntries()
			break
		}
	}
}

// applyCommittedEntries 应用已提交的日志条目
func (rf *Raft) applyCommittedEntries() {
	for rf.lastApplied < rf.commitIndex {
		rf.lastApplied++

		// 找到要应用的日志条目
		for _, entry := range rf.log {
			if entry.Index == rf.lastApplied {
				// 发送到应用通道
				select {
				case rf.applyCh <- entry:
				case <-time.After(100 * time.Millisecond):
					// 避免阻塞
				}
				break
			}
		}
	}
}
