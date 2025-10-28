package task

import (
	"encoding/json"
	"time"

	"github.com/google/uuid"
)

// TaskStatus 表示任务的状态
type TaskStatus int

const (
	TaskStatusPending TaskStatus = iota
	TaskStatusRunning
	TaskStatusCompleted
	TaskStatusFailed
	TaskStatusRetrying
)

func (s TaskStatus) String() string {
	switch s {
	case TaskStatusPending:
		return "pending"
	case TaskStatusRunning:
		return "running"
	case TaskStatusCompleted:
		return "completed"
	case TaskStatusFailed:
		return "failed"
	case TaskStatusRetrying:
		return "retrying"
	default:
		return "unknown"
	}
}

// Task 表示一个任务
type Task struct {
	ID          string                 `json:"id"`
	Type        string                 `json:"type"`        // 任务类型，如 "send_email", "generate_report"
	Payload     map[string]interface{} `json:"payload"`     // 任务参数
	Status      TaskStatus             `json:"status"`
	CreatedAt   time.Time              `json:"created_at"`
	StartedAt   *time.Time             `json:"started_at,omitempty"`
	CompletedAt *time.Time             `json:"completed_at,omitempty"`
	ScheduledAt time.Time              `json:"scheduled_at"`              // 计划执行时间，用于延迟重试
	WorkerID    string                 `json:"worker_id,omitempty"`
	RetryCount  int                    `json:"retry_count"`
	MaxRetries  int                    `json:"max_retries"`
	Timeout     time.Duration          `json:"timeout"`
	Result      interface{}            `json:"result,omitempty"`
	Error       string                 `json:"error,omitempty"`
}

// NewTask 创建一个新任务
func NewTask(taskType string, payload map[string]interface{}) *Task {
	now := time.Now()
	return &Task{
		ID:          uuid.New().String(),
		Type:        taskType,
		Payload:     payload,
		Status:      TaskStatusPending,
		CreatedAt:   now,
		ScheduledAt: now, // 立即调度
		RetryCount:  0,
		MaxRetries:  3,
		Timeout:     time.Minute * 5, // 默认5分钟超时
	}
}

// ToJSON 将任务序列化为JSON
func (t *Task) ToJSON() ([]byte, error) {
	return json.Marshal(t)
}

// FromJSON 从JSON反序列化任务
func FromJSON(data []byte) (*Task, error) {
	var task Task
	err := json.Unmarshal(data, &task)
	return &task, err
}

// IsExpired 检查任务是否超时
func (t *Task) IsExpired() bool {
	if t.StartedAt == nil {
		return false
	}
	return time.Since(*t.StartedAt) > t.Timeout
}

// CanRetry 检查任务是否可以重试
func (t *Task) CanRetry() bool {
	return t.RetryCount < t.MaxRetries
}

// TaskResult 表示任务执行结果
type TaskResult struct {
	TaskID    string      `json:"task_id"`
	Success   bool        `json:"success"`
	Result    interface{} `json:"result,omitempty"`
	Error     string      `json:"error,omitempty"`
	Duration  time.Duration `json:"duration"`
	WorkerID  string      `json:"worker_id"`
}

// TaskHandler 定义任务处理器接口
type TaskHandler interface {
	Handle(task *Task) *TaskResult
	GetType() string
}