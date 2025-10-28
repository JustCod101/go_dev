package common

import (
	"time"
)

// ChunkHandle 是 Chunk 的唯一标识符
type ChunkHandle uint64

// ChunkVersion 是 Chunk 的版本号
type ChunkVersion uint64

// LeaseID 是租约的唯一标识符
type LeaseID uint64

// ServerID 是服务器的唯一标识符
type ServerID string

// 常量定义
const (
	// ChunkSize 是每个 Chunk 的大小 (64MB)
	ChunkSize = 64 * 1024 * 1024

	// DefaultReplicationFactor 是默认的副本数量
	DefaultReplicationFactor = 3

	// HeartbeatInterval 是心跳间隔
	HeartbeatInterval = 5 * time.Second

	// LeaseTimeout 是租约超时时间
	LeaseTimeout = 60 * time.Second

	// MasterPort 是 Master 节点的默认端口
	MasterPort = 8000

	// ChunkserverBasePort 是 Chunkserver 的基础端口
	ChunkserverBasePort = 8001
)

// FileInfo 表示文件的元数据信息
type FileInfo struct {
	Name      string        `json:"name"`
	Size      int64         `json:"size"`
	Chunks    []ChunkHandle `json:"chunks"`
	CreatedAt time.Time     `json:"created_at"`
	UpdatedAt time.Time     `json:"updated_at"`
}

// ChunkInfo 表示 Chunk 的元数据信息
type ChunkInfo struct {
	Handle    ChunkHandle   `json:"handle"`
	Version   ChunkVersion  `json:"version"`
	Size      int64         `json:"size"`
	Locations []ServerID    `json:"locations"` // 存储该 Chunk 的 Chunkserver 列表
	Primary   ServerID      `json:"primary"`   // 主副本所在的 Chunkserver
	LeaseID   LeaseID       `json:"lease_id"`
	LeaseExp  time.Time     `json:"lease_exp"`
}

// ChunkserverInfo 表示 Chunkserver 的信息
type ChunkserverInfo struct {
	ID               ServerID    `json:"id"`
	Address          string      `json:"address"`
	Port             int         `json:"port"`
	LastHeartbeat    time.Time   `json:"last_heartbeat"`
	Chunks           []ChunkHandle `json:"chunks"` // 该服务器存储的 Chunk 列表
	Available        bool        `json:"available"`
	ReplicationTasks interface{} `json:"replication_tasks,omitempty"` // 待处理的复制任务
}

// OperationType 表示操作类型
type OperationType string

const (
	OperationRead  OperationType = "read"
	OperationWrite OperationType = "write"
	OperationAppend OperationType = "append"
)

// Lease 表示租约信息
type Lease struct {
	ID          LeaseID       `json:"id"`
	ChunkHandle ChunkHandle   `json:"chunk_handle"`
	ClientID    string        `json:"client_id"`
	Operation   OperationType `json:"operation"`
	Primary     ServerID      `json:"primary"`
	Secondary   []ServerID    `json:"secondary"`
	ExpiresAt   time.Time     `json:"expires_at"`
}

// ClientRequest 表示客户端请求
type ClientRequest struct {
	Type     OperationType `json:"type"`
	Filename string        `json:"filename"`
	Offset   int64         `json:"offset"`
	Length   int64         `json:"length"`
	Data     []byte        `json:"data,omitempty"`
}

// ErrorCode 表示错误代码
type ErrorCode int

const (
	ErrOK ErrorCode = iota
	ErrNotFound
	ErrPermissionDenied
	ErrInvalidArgument
	ErrInternalError
	ErrChunkserverUnavailable
	ErrLeaseExpired
	ErrVersionMismatch
)

// Error 表示 GFS 错误
type Error struct {
	Code    ErrorCode `json:"code"`
	Message string    `json:"message"`
}

func (e *Error) Error() string {
	return e.Message
}

// NewError 创建新的错误
func NewError(code ErrorCode, message string) *Error {
	return &Error{
		Code:    code,
		Message: message,
	}
}