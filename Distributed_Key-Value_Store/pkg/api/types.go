package api

import "time"

// NodeID 表示节点的唯一标识符
type NodeID string

// ShardID 表示分片的唯一标识符
type ShardID uint64

// Node 表示集群中的一个节点
type Node struct {
	ID       NodeID `json:"id"`
	Address  string `json:"address"`
	IsActive bool   `json:"is_active"`
}

// KVRequest 表示键值操作请求
type KVRequest struct {
	Type      RequestType `json:"type"`
	Key       string      `json:"key"`
	Value     string      `json:"value,omitempty"`
	Timestamp time.Time   `json:"timestamp"`
}

// KVResponse 表示键值操作响应
type KVResponse struct {
	Success   bool      `json:"success"`
	Value     string    `json:"value,omitempty"`
	Error     string    `json:"error,omitempty"`
	Timestamp time.Time `json:"timestamp"`
}

// RequestType 定义请求类型
type RequestType int

const (
	GET RequestType = iota
	PUT
	DELETE
)

// RaftLogEntry 表示 Raft 日志条目
type RaftLogEntry struct {
	Index     uint64    `json:"index"`
	Term      uint64    `json:"term"`
	Command   KVRequest `json:"command"`
	Timestamp time.Time `json:"timestamp"`
}

// RaftState 表示 Raft 节点状态
type RaftState int

const (
	Follower RaftState = iota
	Candidate
	Leader
)

// ShardInfo 表示分片信息
type ShardInfo struct {
	ID        ShardID  `json:"id"`
	StartHash uint64   `json:"start_hash"`
	EndHash   uint64   `json:"end_hash"`
	Nodes     []NodeID `json:"nodes"`
	Leader    NodeID   `json:"leader"`
}

// ClusterMetadata 表示集群元数据
type ClusterMetadata struct {
	Shards    []ShardInfo `json:"shards"`
	Nodes     []Node      `json:"nodes"`
	Version   uint64      `json:"version"`
	Timestamp time.Time   `json:"timestamp"`
}
