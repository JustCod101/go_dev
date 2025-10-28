package client

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"time"

	"distributed-task-queue/pkg/rpc"
	"distributed-task-queue/pkg/task"
	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// Client 任务队列客户端
type Client struct {
	conn   *grpc.ClientConn
	client rpc.BrokerServiceClient
	config *ClientConfig
}

// ClientConfig 客户端配置
type ClientConfig struct {
	BrokerAddress string
	Timeout       time.Duration
	RetryCount    int
}

// NewClient 创建新的客户端
func NewClient(config *ClientConfig) (*Client, error) {
	if config.Timeout == 0 {
		config.Timeout = 30 * time.Second
	}
	if config.RetryCount == 0 {
		config.RetryCount = 3
	}

	conn, err := grpc.Dial(config.BrokerAddress, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, fmt.Errorf("failed to connect to broker: %v", err)
	}

	client := rpc.NewBrokerServiceClient(conn)

	return &Client{
		conn:   conn,
		client: client,
		config: config,
	}, nil
}

// Close 关闭客户端连接
func (c *Client) Close() error {
	if c.conn != nil {
		return c.conn.Close()
	}
	return nil
}

// SubmitTask 提交任务
func (c *Client) SubmitTask(taskType string, payload map[string]interface{}) (*task.Task, error) {
	return c.SubmitTaskWithOptions(taskType, payload, nil)
}

// TaskOptions 任务选项
type TaskOptions struct {
	MaxRetries *int32
	Timeout    *time.Duration
	Priority   *int32
}

// SubmitTaskWithOptions 提交任务（带选项）
func (c *Client) SubmitTaskWithOptions(taskType string, payload map[string]interface{}, options *TaskOptions) (*task.Task, error) {
	// 序列化payload
	payloadJSON, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("failed to serialize payload: %v", err)
	}

	// 创建请求
	req := &rpc.SubmitTaskRequest{
		Type:    taskType,
		Payload: string(payloadJSON),
	}

	// 应用选项
	if options != nil {
		if options.MaxRetries != nil {
			req.MaxRetries = *options.MaxRetries
		}
		if options.Timeout != nil {
			req.TimeoutSeconds = int64(options.Timeout.Seconds())
		}
	}

	// 提交任务（带重试）
	var lastErr error
	for i := 0; i < c.config.RetryCount; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), c.config.Timeout)
		
		resp, err := c.client.SubmitTask(ctx, req)
		cancel()

		if err == nil && resp.Success {
			// 成功提交
			submittedTask := &task.Task{
				ID:         resp.TaskId,
				Type:       taskType,
				Payload:    payload,
				Status:     task.TaskStatusPending,
				CreatedAt:  time.Now(),
				RetryCount: 0,
				MaxRetries: int(req.MaxRetries),
				Timeout:    time.Duration(req.TimeoutSeconds) * time.Second,
			}
			return submittedTask, nil
		}

		if err != nil {
			lastErr = err
		} else {
			lastErr = fmt.Errorf("submit failed: %s", resp.Error)
		}
		
		log.Printf("Submit task attempt %d failed: %v", i+1, lastErr)

		// 如果不是最后一次重试，等待一段时间
		if i < c.config.RetryCount-1 {
			time.Sleep(time.Duration(i+1) * time.Second)
		}
	}

	return nil, fmt.Errorf("failed to submit task after %d attempts: %v", c.config.RetryCount, lastErr)
}

// QueryTask 查询任务状态
func (c *Client) QueryTask(taskID string) (*task.Task, error) {
	ctx, cancel := context.WithTimeout(context.Background(), c.config.Timeout)
	defer cancel()

	req := &rpc.QueryTaskRequest{
		TaskId: taskID,
	}

	resp, err := c.client.QueryTask(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("failed to query task: %v", err)
	}

	if !resp.Found || resp.Task == nil {
		return nil, fmt.Errorf("task not found")
	}

	// 转换为内部任务格式
	t := &task.Task{
		ID:         resp.Task.Id,
		Type:       resp.Task.Type,
		Status:     convertProtoStatus(resp.Task.Status),
		CreatedAt:  convertProtoTime(resp.Task.CreatedAt),
		WorkerID:   resp.Task.WorkerId,
		RetryCount: int(resp.Task.RetryCount),
		MaxRetries: int(resp.Task.MaxRetries),
		Timeout:    time.Duration(resp.Task.TimeoutSeconds) * time.Second,
	}

	// 设置时间字段
	if resp.Task.StartedAt != nil {
		startedAt := convertProtoTime(resp.Task.StartedAt)
		t.StartedAt = &startedAt
	}
	if resp.Task.CompletedAt != nil {
		completedAt := convertProtoTime(resp.Task.CompletedAt)
		t.CompletedAt = &completedAt
	}

	// 反序列化payload
	if resp.Task.Payload != "" {
		var payload map[string]interface{}
		if err := json.Unmarshal([]byte(resp.Task.Payload), &payload); err != nil {
			log.Printf("Failed to deserialize task payload: %v", err)
		} else {
			t.Payload = payload
		}
	}

	// 设置结果和错误
	if resp.Task.Result != "" {
		t.Result = resp.Task.Result
	}
	if resp.Task.Error != "" {
		t.Error = resp.Task.Error
	}

	return t, nil
}

// convertProtoStatus 转换protobuf状态到内部状态
func convertProtoStatus(status rpc.TaskStatus) task.TaskStatus {
	switch status {
	case rpc.TaskStatus_PENDING:
		return task.TaskStatusPending
	case rpc.TaskStatus_RUNNING:
		return task.TaskStatusRunning
	case rpc.TaskStatus_COMPLETED:
		return task.TaskStatusCompleted
	case rpc.TaskStatus_FAILED:
		return task.TaskStatusFailed
	case rpc.TaskStatus_RETRYING:
		return task.TaskStatusRetrying
	default:
		return task.TaskStatusPending
	}
}

// convertProtoTime 转换protobuf时间到Go时间
func convertProtoTime(ts *timestamppb.Timestamp) time.Time {
	if ts == nil {
		return time.Time{}
	}
	return ts.AsTime()
}

// WaitForTask 等待任务完成
func (c *Client) WaitForTask(taskID string, timeout time.Duration) (*task.Task, error) {
	deadline := time.Now().Add(timeout)
	
	for time.Now().Before(deadline) {
		t, err := c.QueryTask(taskID)
		if err != nil {
			return nil, err
		}

		// 检查任务是否完成
		if t.Status == task.TaskStatusCompleted || t.Status == task.TaskStatusFailed {
			return t, nil
		}

		// 等待一段时间再查询
		time.Sleep(1 * time.Second)
	}

	return nil, fmt.Errorf("task %s did not complete within timeout", taskID)
}

// SubmitAndWait 提交任务并等待完成
func (c *Client) SubmitAndWait(taskType string, payload map[string]interface{}, timeout time.Duration) (*task.Task, error) {
	// 提交任务
	t, err := c.SubmitTask(taskType, payload)
	if err != nil {
		return nil, err
	}

	// 等待完成
	return c.WaitForTask(t.ID, timeout)
}

// BatchSubmitTasks 批量提交任务
func (c *Client) BatchSubmitTasks(tasks []TaskSubmission) ([]*task.Task, error) {
	results := make([]*task.Task, len(tasks))
	errors := make([]error, len(tasks))

	// 并发提交任务
	type result struct {
		index int
		task  *task.Task
		err   error
	}

	resultChan := make(chan result, len(tasks))

	for i, taskSub := range tasks {
		go func(index int, submission TaskSubmission) {
			t, err := c.SubmitTaskWithOptions(submission.Type, submission.Payload, submission.Options)
			resultChan <- result{index: index, task: t, err: err}
		}(i, taskSub)
	}

	// 收集结果
	for i := 0; i < len(tasks); i++ {
		res := <-resultChan
		results[res.index] = res.task
		errors[res.index] = res.err
	}

	// 检查是否有错误
	hasError := false
	for _, err := range errors {
		if err != nil {
			hasError = true
			break
		}
	}

	if hasError {
		return results, fmt.Errorf("some tasks failed to submit")
	}

	return results, nil
}

// TaskSubmission 任务提交信息
type TaskSubmission struct {
	Type    string
	Payload map[string]interface{}
	Options *TaskOptions
}

// GetTaskStats 获取任务统计信息（如果Broker支持）
func (c *Client) GetTaskStats() (map[string]interface{}, error) {
	// 这里可以实现获取任务统计信息的逻辑
	// 目前返回空的统计信息
	return map[string]interface{}{
		"message": "Task stats not implemented yet",
	}, nil
}

// Ping 检查与Broker的连接
func (c *Client) Ping() error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// 尝试查询一个不存在的任务来测试连接
	_, err := c.client.QueryTask(ctx, &rpc.QueryTaskRequest{
		TaskId: uuid.New().String(),
	})

	// 如果返回的是"task not found"类型的错误，说明连接正常
	// 如果是连接错误，会返回其他类型的错误
	if err != nil && err.Error() != "task not found" {
		return fmt.Errorf("broker connection failed: %v", err)
	}

	return nil
}