package storage

import (
	"context"
	"time"

	"distributed-task-queue/pkg/task"
)

// Storage 持久化存储接口
type Storage interface {
	// 任务存储
	SaveTask(ctx context.Context, task *task.Task) error
	GetTask(ctx context.Context, taskID string) (*task.Task, error)
	UpdateTask(ctx context.Context, task *task.Task) error
	DeleteTask(ctx context.Context, taskID string) error
	ListTasks(ctx context.Context, status task.TaskStatus, limit int) ([]*task.Task, error)
	
	// Worker存储
	SaveWorker(ctx context.Context, worker *WorkerInfo) error
	GetWorker(ctx context.Context, workerID string) (*WorkerInfo, error)
	UpdateWorker(ctx context.Context, worker *WorkerInfo) error
	DeleteWorker(ctx context.Context, workerID string) error
	ListWorkers(ctx context.Context) ([]*WorkerInfo, error)
	
	// Raft日志存储
	SaveLogEntry(ctx context.Context, entry *LogEntry) error
	GetLogEntry(ctx context.Context, index uint64) (*LogEntry, error)
	GetLogEntries(ctx context.Context, startIndex, endIndex uint64) ([]*LogEntry, error)
	GetLastLogIndex(ctx context.Context) (uint64, error)
	DeleteLogEntries(ctx context.Context, fromIndex uint64) error
	
	// 元数据存储
	SaveMetadata(ctx context.Context, key string, value []byte) error
	GetMetadata(ctx context.Context, key string) ([]byte, error)
	DeleteMetadata(ctx context.Context, key string) error
	
	// 事务支持
	BeginTransaction(ctx context.Context) (Transaction, error)
	
	// 关闭存储
	Close() error
}

// Transaction 事务接口
type Transaction interface {
	SaveTask(ctx context.Context, task *task.Task) error
	UpdateTask(ctx context.Context, task *task.Task) error
	DeleteTask(ctx context.Context, taskID string) error
	SaveLogEntry(ctx context.Context, entry *LogEntry) error
	Commit(ctx context.Context) error
	Rollback(ctx context.Context) error
}

// WorkerInfo Worker信息
type WorkerInfo struct {
	ID             string    `json:"id"`
	Address        string    `json:"address"`
	SupportedTypes []string  `json:"supported_types"`
	Status         string    `json:"status"` // "idle", "busy", "offline"
	LastHeartbeat  time.Time `json:"last_heartbeat"`
	CurrentTaskID  string    `json:"current_task_id,omitempty"`
	CreatedAt      time.Time `json:"created_at"`
	UpdatedAt      time.Time `json:"updated_at"`
}

// LogEntry Raft日志条目
type LogEntry struct {
	Index     uint64    `json:"index"`
	Term      uint64    `json:"term"`
	Type      string    `json:"type"` // "task_submit", "task_complete", "worker_register", etc.
	Data      []byte    `json:"data"`
	Timestamp time.Time `json:"timestamp"`
}

// LogEntryType 日志条目类型常量
const (
	LogEntryTypeTaskSubmit   = "task_submit"
	LogEntryTypeTaskComplete = "task_complete"
	LogEntryTypeTaskFailed   = "task_failed"
	LogEntryTypeWorkerRegister = "worker_register"
	LogEntryTypeWorkerUnregister = "worker_unregister"
	LogEntryTypeWorkerHeartbeat = "worker_heartbeat"
)