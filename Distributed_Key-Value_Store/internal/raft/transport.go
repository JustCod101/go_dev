package raft

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"time"

	"distributed-kvstore/pkg/api"
)

// HTTPTransport HTTP 传输实现
type HTTPTransport struct {
	mu        sync.RWMutex
	nodeAddrs map[api.NodeID]string
	client    *http.Client
}

// NewHTTPTransport 创建 HTTP 传输
func NewHTTPTransport(nodeAddrs map[api.NodeID]string) *HTTPTransport {
	return &HTTPTransport{
		nodeAddrs: nodeAddrs,
		client: &http.Client{
			Timeout: 5 * time.Second,
		},
	}
}

// UpdateNodeAddrs 更新节点地址映射
func (ht *HTTPTransport) UpdateNodeAddrs(nodeAddrs map[api.NodeID]string) {
	ht.mu.Lock()
	defer ht.mu.Unlock()

	ht.nodeAddrs = make(map[api.NodeID]string)
	for id, addr := range nodeAddrs {
		ht.nodeAddrs[id] = addr
	}
}

// SendRequestVote 发送投票请求
func (ht *HTTPTransport) SendRequestVote(target api.NodeID, req *RequestVoteRequest) (*RequestVoteResponse, error) {
	ht.mu.RLock()
	addr, exists := ht.nodeAddrs[target]
	ht.mu.RUnlock()

	if !exists {
		return nil, fmt.Errorf("unknown node: %s", target)
	}

	url := fmt.Sprintf("http://%s/raft/vote", addr)

	data, err := json.Marshal(req)
	if err != nil {
		return nil, err
	}

	resp, err := ht.client.Post(url, "application/json", bytes.NewBuffer(data))
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("request failed with status: %d", resp.StatusCode)
	}

	var voteResp RequestVoteResponse
	err = json.NewDecoder(resp.Body).Decode(&voteResp)
	if err != nil {
		return nil, err
	}

	return &voteResp, nil
}

// SendAppendEntries 发送日志追加请求
func (ht *HTTPTransport) SendAppendEntries(target api.NodeID, req *AppendEntriesRequest) (*AppendEntriesResponse, error) {
	ht.mu.RLock()
	addr, exists := ht.nodeAddrs[target]
	ht.mu.RUnlock()

	if !exists {
		return nil, fmt.Errorf("unknown node: %s", target)
	}

	url := fmt.Sprintf("http://%s/raft/append", addr)

	data, err := json.Marshal(req)
	if err != nil {
		return nil, err
	}

	resp, err := ht.client.Post(url, "application/json", bytes.NewBuffer(data))
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("request failed with status: %d", resp.StatusCode)
	}

	var appendResp AppendEntriesResponse
	err = json.NewDecoder(resp.Body).Decode(&appendResp)
	if err != nil {
		return nil, err
	}

	return &appendResp, nil
}

// MockTransport 模拟传输（用于测试）
type MockTransport struct {
	mu    sync.RWMutex
	nodes map[api.NodeID]*Raft
}

// NewMockTransport 创建模拟传输
func NewMockTransport() *MockTransport {
	return &MockTransport{
		nodes: make(map[api.NodeID]*Raft),
	}
}

// RegisterNode 注册节点
func (mt *MockTransport) RegisterNode(nodeID api.NodeID, raft *Raft) {
	mt.mu.Lock()
	defer mt.mu.Unlock()

	mt.nodes[nodeID] = raft
}

// SendRequestVote 发送投票请求（模拟）
func (mt *MockTransport) SendRequestVote(target api.NodeID, req *RequestVoteRequest) (*RequestVoteResponse, error) {
	mt.mu.RLock()
	targetNode, exists := mt.nodes[target]
	mt.mu.RUnlock()

	if !exists {
		return nil, fmt.Errorf("unknown node: %s", target)
	}

	return targetNode.RequestVote(req), nil
}

// SendAppendEntries 发送日志追加请求（模拟）
func (mt *MockTransport) SendAppendEntries(target api.NodeID, req *AppendEntriesRequest) (*AppendEntriesResponse, error) {
	mt.mu.RLock()
	targetNode, exists := mt.nodes[target]
	mt.mu.RUnlock()

	if !exists {
		return nil, fmt.Errorf("unknown node: %s", target)
	}

	return targetNode.AppendEntries(req), nil
}
