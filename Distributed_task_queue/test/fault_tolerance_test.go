package test

import (
	"context"
	"encoding/json"
	"os"
	"testing"
	"time"

	"distributed-task-queue/internal/broker"
	"distributed-task-queue/pkg/rpc"
	"distributed-task-queue/pkg/task"
	"distributed-task-queue/pkg/worker"
)

// SimpleEmailHandler 简单的邮件处理器
type SimpleEmailHandler struct{}

func (h *SimpleEmailHandler) Handle(t *task.Task) *task.TaskResult {
	time.Sleep(100 * time.Millisecond)
	return &task.TaskResult{
		TaskID:   t.ID,
		Success:  true,
		Result:   map[string]interface{}{"status": "sent", "recipient": t.Payload["to"]},
		WorkerID: "test-worker",
		Duration: 100 * time.Millisecond,
	}
}

func (h *SimpleEmailHandler) GetType() string {
	return "email"
}

// TestWorkerFailureRecovery 测试Worker故障恢复
func TestWorkerFailureRecovery(t *testing.T) {
	// 创建临时目录用于测试
	tempDir := "/tmp/test_fault_tolerance"
	os.RemoveAll(tempDir)
	os.MkdirAll(tempDir, 0755)
	defer os.RemoveAll(tempDir)

	// 创建Broker配置
	brokerConfig := &broker.BrokerConfig{
		ID:      "test-broker",
		Address: "localhost:8080",
		DataDir: tempDir,
		Peers:   make(map[string]string),
	}

	// 创建并启动Broker
	b := broker.NewBroker(brokerConfig)
	if err := b.Start(); err != nil {
		t.Fatalf("Failed to start broker: %v", err)
	}
	defer b.Stop()

	// 等待Broker成为Leader
	time.Sleep(2 * time.Second)

	// 创建Worker配置
	workerConfig := &worker.WorkerConfig{
		ID:             "test-worker-1",
		Address:        "localhost:8081",
		BrokerAddress:  "localhost:8080",
		SupportedTypes: []string{"email"},
	}

	// 创建并启动Worker
	w := worker.NewWorker(workerConfig)
	emailHandler := &SimpleEmailHandler{}
	w.RegisterHandler(emailHandler)

	if err := w.Start(); err != nil {
		t.Fatalf("Failed to start worker: %v", err)
	}

	// 等待Worker注册
	time.Sleep(1 * time.Second)

	// 提交任务
	ctx := context.Background()
	payload := map[string]interface{}{
		"to":      "test@example.com",
		"subject": "Test Email",
		"body":    "This is a test email",
	}
	payloadJSON, _ := json.Marshal(payload)

	submitReq := &rpc.SubmitTaskRequest{
		Type:           "email",
		Payload:        string(payloadJSON),
		MaxRetries:     3,
		TimeoutSeconds: 10,
	}

	submitResp, err := b.SubmitTask(ctx, submitReq)
	if err != nil {
		t.Fatalf("Failed to submit task: %v", err)
	}

	taskID := submitResp.TaskId
	t.Logf("Submitted task: %s", taskID)

	// 等待任务开始执行
	time.Sleep(200 * time.Millisecond)

	// 模拟Worker故障（停止Worker）
	w.Stop()
	t.Logf("Worker stopped (simulating failure)")

	// 等待Broker检测到Worker故障并重新调度任务
	time.Sleep(6 * time.Second) // 等待超过心跳超时时间

	// 查询任务状态，应该重新变为pending
	queryReq := &rpc.QueryTaskRequest{TaskId: taskID}
	queryResp, err := b.QueryTask(ctx, queryReq)
	if err != nil {
		t.Fatalf("Failed to query task: %v", err)
	}

	if !queryResp.Found || queryResp.Task == nil {
		t.Fatalf("Task not found after worker failure")
	}

	if queryResp.Task.Status != rpc.TaskStatus_PENDING {
		t.Errorf("Expected task status to be PENDING after worker failure, got %v", queryResp.Task.Status)
	}

	t.Logf("Task status after worker failure: %v", queryResp.Task.Status)

	// 重新启动Worker
	w2 := worker.NewWorker(workerConfig)
	emailHandler2 := &SimpleEmailHandler{}
	w2.RegisterHandler(emailHandler2)

	if err := w2.Start(); err != nil {
		t.Fatalf("Failed to restart worker: %v", err)
	}
	defer w2.Stop()

	// 等待任务完成
	time.Sleep(2 * time.Second)

	// 查询最终任务状态
	queryResp, err = b.QueryTask(ctx, queryReq)
	if err != nil {
		t.Fatalf("Failed to query task: %v", err)
	}

	if !queryResp.Found || queryResp.Task == nil {
		t.Fatalf("Task not found after recovery")
	}

	if queryResp.Task.Status != rpc.TaskStatus_COMPLETED {
		t.Errorf("Expected task status to be COMPLETED after recovery, got %v", queryResp.Task.Status)
	}

	t.Logf("Task status after recovery: %v", queryResp.Task.Status)
}

// FailingTaskHandler 会失败的任务处理器
type FailingTaskHandler struct {
	attemptCount *int
}

func (h *FailingTaskHandler) Handle(t *task.Task) *task.TaskResult {
	*h.attemptCount++
	
	if *h.attemptCount < 3 {
		return &task.TaskResult{
			TaskID:   t.ID,
			Success:  false,
			Error:    "simulated failure",
			WorkerID: "test-worker",
			Duration: 50 * time.Millisecond,
		}
	}
	
	return &task.TaskResult{
		TaskID:   t.ID,
		Success:  true,
		Result:   map[string]interface{}{"status": "success", "attempts": *h.attemptCount},
		WorkerID: "test-worker",
		Duration: 50 * time.Millisecond,
	}
}

func (h *FailingTaskHandler) GetType() string {
	return "failing_task"
}

// TestTaskRetryMechanism 测试任务重试机制
func TestTaskRetryMechanism(t *testing.T) {
	// 创建临时目录用于测试
	tempDir := "/tmp/test_retry"
	os.RemoveAll(tempDir)
	os.MkdirAll(tempDir, 0755)
	defer os.RemoveAll(tempDir)

	// 创建Broker配置
	brokerConfig := &broker.BrokerConfig{
		ID:      "test-broker-retry",
		Address: "localhost:8081",
		DataDir: tempDir,
		Peers:   make(map[string]string),
	}

	// 创建并启动Broker
	b := broker.NewBroker(brokerConfig)
	if err := b.Start(); err != nil {
		t.Fatalf("Failed to start broker: %v", err)
	}
	defer b.Stop()

	// 等待Broker成为Leader
	time.Sleep(2 * time.Second)

	// 创建Worker配置
	workerConfig := &worker.WorkerConfig{
		ID:             "test-worker-retry",
		Address:        "localhost:8082",
		BrokerAddress:  "localhost:8081",
		SupportedTypes: []string{"failing_task"},
	}

	w := worker.NewWorker(workerConfig)

	// 注册会失败的任务处理器
	attemptCount := 0
	failingHandler := &FailingTaskHandler{attemptCount: &attemptCount}
	w.RegisterHandler(failingHandler)

	if err := w.Start(); err != nil {
		t.Fatalf("Failed to start worker: %v", err)
	}
	defer w.Stop()

	// 等待Worker注册
	time.Sleep(1 * time.Second)

	// 提交会失败的任务
	ctx := context.Background()
	payload := map[string]interface{}{
		"data": "test data",
	}
	payloadJSON, _ := json.Marshal(payload)

	submitReq := &rpc.SubmitTaskRequest{
		Type:           "failing_task",
		Payload:        string(payloadJSON),
		MaxRetries:     5,
		TimeoutSeconds: 10,
	}

	submitResp, err := b.SubmitTask(ctx, submitReq)
	if err != nil {
		t.Fatalf("Failed to submit task: %v", err)
	}

	taskID := submitResp.TaskId
	t.Logf("Submitted failing task: %s", taskID)

	// 等待任务完成（包括重试）
	time.Sleep(10 * time.Second)

	// 查询最终任务状态
	queryReq := &rpc.QueryTaskRequest{TaskId: taskID}
	queryResp, err := b.QueryTask(ctx, queryReq)
	if err != nil {
		t.Fatalf("Failed to query task: %v", err)
	}

	if !queryResp.Found || queryResp.Task == nil {
		t.Fatalf("Task not found after retries")
	}

	if queryResp.Task.Status != rpc.TaskStatus_COMPLETED {
		t.Errorf("Expected task status to be COMPLETED after retries, got %v", queryResp.Task.Status)
	}

	if queryResp.Task.RetryCount != 2 {
		t.Errorf("Expected retry count to be 2, got %d", queryResp.Task.RetryCount)
	}

	t.Logf("Task completed after %d retries", queryResp.Task.RetryCount)
}

// TestTaskIdempotency 测试任务幂等性
func TestTaskIdempotency(t *testing.T) {
	// 创建临时目录用于测试
	tempDir := "/tmp/test_idempotency"
	os.RemoveAll(tempDir)
	os.MkdirAll(tempDir, 0755)
	defer os.RemoveAll(tempDir)

	// 创建Broker配置
	brokerConfig := &broker.BrokerConfig{
		ID:      "test-broker-idempotency",
		Address: "localhost:8082",
		DataDir: tempDir,
		Peers:   make(map[string]string),
	}

	// 创建并启动Broker
	b := broker.NewBroker(brokerConfig)
	if err := b.Start(); err != nil {
		t.Fatalf("Failed to start broker: %v", err)
	}
	defer b.Stop()

	// 等待Broker成为Leader
	time.Sleep(2 * time.Second)

	// 提交相同的任务多次
	ctx := context.Background()
	payload := map[string]interface{}{
		"report_type": "monthly",
		"month":       "2024-01",
	}
	payloadJSON, _ := json.Marshal(payload)

	submitReq := &rpc.SubmitTaskRequest{
		Type:           "report",
		Payload:        string(payloadJSON),
		MaxRetries:     3,
		TimeoutSeconds: 30,
	}

	// 第一次提交
	resp1, err := b.SubmitTask(ctx, submitReq)
	if err != nil {
		t.Fatalf("Failed to submit first task: %v", err)
	}
	t.Logf("First submission: Success=%v, TaskId=%s, Error=%s", resp1.Success, resp1.TaskId, resp1.Error)

	// 第二次提交相同任务
	resp2, err := b.SubmitTask(ctx, submitReq)
	if err != nil {
		t.Fatalf("Failed to submit second task: %v", err)
	}
	t.Logf("Second submission: Success=%v, TaskId=%s, Error=%s", resp2.Success, resp2.TaskId, resp2.Error)

	// 第三次提交相同任务
	resp3, err := b.SubmitTask(ctx, submitReq)
	if err != nil {
		t.Fatalf("Failed to submit third task: %v", err)
	}
	t.Logf("Third submission: Success=%v, TaskId=%s, Error=%s", resp3.Success, resp3.TaskId, resp3.Error)

	// 显示所有任务ID
	t.Logf("Task IDs: resp1=%s, resp2=%s, resp3=%s", resp1.TaskId, resp2.TaskId, resp3.TaskId)

	// 验证返回的是同一个任务ID（幂等性）
	if resp1.TaskId != resp2.TaskId || resp2.TaskId != resp3.TaskId {
		t.Errorf("Expected same task ID for identical submissions, got %s, %s, %s", 
			resp1.TaskId, resp2.TaskId, resp3.TaskId)
	}

	t.Logf("Idempotency test passed: all submissions returned task ID %s", resp1.TaskId)
}