package worker

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"sync"
	"time"

	"distributed-task-queue/pkg/rpc"
	"distributed-task-queue/pkg/task"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Worker 任务执行器
type Worker struct {
	rpc.UnimplementedWorkerServiceServer

	mu sync.RWMutex

	// 基本信息
	id             string
	address        string
	supportedTypes []string
	status         string // "idle", "busy"

	// 任务处理器
	handlers map[string]task.TaskHandler

	// Broker连接
	brokerAddress string
	brokerClient  rpc.BrokerServiceClient
	grpcConn      *grpc.ClientConn

	// 当前任务
	currentTask *task.Task

	// 错误统计和监控
	errorStats    map[string]int // 错误类型 -> 计数
	taskStats     map[string]int // 任务统计
	lastHeartbeat time.Time

	// 配置
	logger *log.Logger

	// 停止信号
	stopCh chan struct{}
}

// WorkerConfig Worker配置
type WorkerConfig struct {
	ID            string
	Address       string
	BrokerAddress string
	SupportedTypes []string
}

// NewWorker 创建新的Worker
func NewWorker(config *WorkerConfig) *Worker {
	return &Worker{
		id:             config.ID,
		address:        config.Address,
		supportedTypes: config.SupportedTypes,
		status:         "idle",
		handlers:       make(map[string]task.TaskHandler),
		brokerAddress:  config.BrokerAddress,
		errorStats:     make(map[string]int),
		taskStats:      make(map[string]int),
		stopCh:         make(chan struct{}),
		logger:         log.New(os.Stdout, fmt.Sprintf("[Worker-%s] ", config.ID), log.LstdFlags),
	}
}

// RegisterHandler 注册任务处理器
func (w *Worker) RegisterHandler(handler task.TaskHandler) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.handlers[handler.GetType()] = handler
	w.logger.Printf("Registered handler for task type: %s", handler.GetType())
}

// Start 启动Worker
func (w *Worker) Start() error {
	// 连接到Broker
	conn, err := grpc.Dial(w.brokerAddress, grpc.WithInsecure())
	if err != nil {
		w.errorStats["broker_connection_failed"]++
		w.logger.Printf("Failed to connect to broker at %s: %v", w.brokerAddress, err)
		return fmt.Errorf("failed to connect to broker: %v", err)
	}

	w.grpcConn = conn
	w.brokerClient = rpc.NewBrokerServiceClient(conn)

	// 立即发送心跳进行注册
	w.sendHeartbeat()

	// 启动心跳
	go w.heartbeatLoop()

	// 启动任务获取循环
	go w.taskLoop()

	w.logger.Printf("Worker started successfully, connected to broker at %s", w.brokerAddress)
	return nil
}

// Stop 停止Worker
func (w *Worker) Stop() {
	close(w.stopCh)
	if w.grpcConn != nil {
		w.grpcConn.Close()
	}
	w.logger.Printf("Worker stopped")
}

// GetTask 获取任务（由Broker调用）
func (w *Worker) GetTask(ctx context.Context, req *rpc.GetTaskRequest) (*rpc.GetTaskResponse, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	// 检查Worker是否空闲
	if w.status != "idle" {
		return &rpc.GetTaskResponse{
			HasTask: false,
		}, nil
	}

	// 这个方法现在被重新设计为接收Broker分配的任务
	// Broker会在调用这个方法时传递具体的任务信息
	// 但是当前的proto设计中，GetTaskRequest没有包含任务信息
	// 我们需要通过其他方式来传递任务
	
	// 暂时返回没有任务，等待重新设计
	return &rpc.GetTaskResponse{
		HasTask: false,
	}, nil
}

// CompleteTask 完成任务（由Broker调用）
func (w *Worker) CompleteTask(ctx context.Context, req *rpc.CompleteTaskRequest) (*rpc.CompleteTaskResponse, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.currentTask == nil || w.currentTask.ID != req.TaskId {
		return &rpc.CompleteTaskResponse{
			Success: false,
			Error:   "task not found or mismatch",
		}, nil
	}

	// 更新任务状态
	if req.Success {
		w.currentTask.Status = task.TaskStatusCompleted
		if req.Result != "" {
			var result interface{}
			if err := json.Unmarshal([]byte(req.Result), &result); err == nil {
				w.currentTask.Result = result
			}
		}
	} else {
		w.currentTask.Status = task.TaskStatusFailed
		w.currentTask.Error = req.Error
	}

	// 重置Worker状态
	w.currentTask = nil
	w.status = "idle"

	w.logger.Printf("Completed task %s, success: %v", req.TaskId, req.Success)

	return &rpc.CompleteTaskResponse{
		Success: true,
	}, nil
}

// Heartbeat 心跳（由Broker调用）
func (w *Worker) Heartbeat(ctx context.Context, req *rpc.HeartbeatRequest) (*rpc.HeartbeatResponse, error) {
	w.mu.RLock()
	status := w.status
	w.mu.RUnlock()

	return &rpc.HeartbeatResponse{
		Success: true,
		Message: fmt.Sprintf("Worker %s is %s", w.id, status),
	}, nil
}

// heartbeatLoop 心跳循环
func (w *Worker) heartbeatLoop() {
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-w.stopCh:
			return
		case <-ticker.C:
			w.sendHeartbeat()
		}
	}
}

// sendHeartbeat 发送心跳
func (w *Worker) sendHeartbeat() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	req := &rpc.HeartbeatRequest{
		WorkerId:       w.id,
		SupportedTypes: w.supportedTypes,
		Status:         w.status,
	}

	resp, err := w.brokerClient.WorkerHeartbeat(ctx, req)
	if err != nil {
		w.errorStats["heartbeat_failed"]++
		w.logger.Printf("Heartbeat failed: %v", err)
		
		// 检查是否是连接问题
		if st, ok := status.FromError(err); ok {
			switch st.Code() {
			case codes.Unavailable:
				w.logger.Printf("Broker unavailable, will retry heartbeat")
			case codes.DeadlineExceeded:
				w.logger.Printf("Heartbeat timeout, broker may be overloaded")
			default:
				w.logger.Printf("Heartbeat error: %s", st.Message())
			}
		}
		return
	}

	w.lastHeartbeat = time.Now()
	if !resp.Success {
		w.errorStats["heartbeat_rejected"]++
		w.logger.Printf("Heartbeat rejected by broker: %s", resp.Message)
	}
}

// taskLoop 任务获取循环
func (w *Worker) taskLoop() {
	// 等待一小段时间确保gRPC连接建立
	time.Sleep(100 * time.Millisecond)
	
	// 启动时立即请求任务
	if w.status == "idle" {
		w.requestTask()
	}

	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-w.stopCh:
			return
		case <-ticker.C:
			if w.status == "idle" {
				w.requestTask()
			}
		}
	}
}

// requestTask 从Broker请求任务
func (w *Worker) requestTask() {
	if w.brokerClient == nil {
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	req := &rpc.GetTaskRequest{
		WorkerId:       w.id,
		SupportedTypes: w.supportedTypes,
	}

	resp, err := w.brokerClient.RequestTask(ctx, req)
	if err != nil {
		w.errorStats["request_task_failed"]++
		w.logger.Printf("Failed to request task from broker: %v", err)
		return
	}

	if resp.HasTask && resp.Task != nil {
		w.logger.Printf("Received task %s from broker", resp.Task.Id)
		// 执行任务
		w.executeTask(resp.Task)
	}
}

// executeTask 执行任务
func (w *Worker) executeTask(protoTask *rpc.Task) {
	w.mu.Lock()
	w.status = "busy"
	w.currentTask = w.protoToTask(protoTask)
	w.mu.Unlock()

	taskStartTime := time.Now()
	w.logger.Printf("Starting execution of task %s (type: %s)", protoTask.Id, protoTask.Type)

	// 检查是否有对应的处理器
	handler, exists := w.handlers[protoTask.Type]
	if !exists {
		w.errorStats["handler_not_found"]++
		errorMsg := fmt.Sprintf("no handler found for task type: %s", protoTask.Type)
		w.logger.Printf("Task %s failed: %s", protoTask.Id, errorMsg)
		w.reportTaskResult(protoTask.Id, false, nil, errorMsg)
		return
	}

	// 执行任务
	var result *task.TaskResult
	var panicErr error

	// 使用defer捕获panic
	defer func() {
		if r := recover(); r != nil {
			panicErr = fmt.Errorf("task panicked: %v", r)
			w.errorStats["task_panic"]++
			w.logger.Printf("Task %s panicked: %v", protoTask.Id, r)
		}
	}()

	// 设置任务超时
	taskCtx, cancel := context.WithTimeout(context.Background(), time.Duration(protoTask.TimeoutSeconds)*time.Second)
	defer cancel()

	// 在goroutine中执行任务以支持超时
	resultCh := make(chan *task.TaskResult, 1)
	go func() {
		defer func() {
			if r := recover(); r != nil {
				resultCh <- &task.TaskResult{
					TaskID:   protoTask.Id,
					Success:  false,
					Error:    fmt.Sprintf("task panicked: %v", r),
					Duration: time.Since(taskStartTime),
					WorkerID: w.id,
				}
			}
		}()
		
		taskObj := w.protoToTask(protoTask)
		result := handler.Handle(taskObj)
		result.Duration = time.Since(taskStartTime)
		result.WorkerID = w.id
		resultCh <- result
	}()

	// 等待任务完成或超时
	select {
	case result = <-resultCh:
		// 任务正常完成
	case <-taskCtx.Done():
		// 任务超时
		w.errorStats["task_timeout"]++
		errorMsg := fmt.Sprintf("task execution timeout after %v", time.Duration(protoTask.TimeoutSeconds)*time.Second)
		w.logger.Printf("Task %s timeout: %s", protoTask.Id, errorMsg)
		result = &task.TaskResult{
			TaskID:   protoTask.Id,
			Success:  false,
			Error:    errorMsg,
			Duration: time.Since(taskStartTime),
			WorkerID: w.id,
		}
	}

	// 处理panic错误
	if panicErr != nil {
		result = &task.TaskResult{
			TaskID:   protoTask.Id,
			Success:  false,
			Error:    panicErr.Error(),
			Duration: time.Since(taskStartTime),
			WorkerID: w.id,
		}
	}

	// 更新统计
	if result.Success {
		w.taskStats["completed"]++
		w.logger.Printf("Task %s completed successfully in %v", protoTask.Id, result.Duration)
	} else {
		w.taskStats["failed"]++
		w.logger.Printf("Task %s failed after %v: %s", protoTask.Id, result.Duration, result.Error)
	}

	// 报告结果
	w.reportTaskResult(result.TaskID, result.Success, result.Result, result.Error)
}

// reportTaskResult 报告任务结果
func (w *Worker) reportTaskResult(taskID string, success bool, result interface{}, errorMsg string) {
	defer func() {
		w.mu.Lock()
		w.status = "idle"
		w.currentTask = nil
		w.mu.Unlock()
	}()

	// 序列化结果
	var resultData string
	if result != nil {
		if resultBytes, err := json.Marshal(result); err == nil {
			resultData = string(resultBytes)
		} else {
			w.errorStats["result_serialization_failed"]++
			w.logger.Printf("Failed to serialize task result: %v", err)
			errorMsg = fmt.Sprintf("result serialization failed: %v", err)
			success = false
		}
	}

	// 向Broker报告任务完成
	if w.brokerClient != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		req := &rpc.CompleteTaskRequest{
			TaskId:   taskID,
			WorkerId: w.id,
			Success:  success,
			Result:   resultData,
			Error:    errorMsg,
		}

		resp, err := w.brokerClient.ReportTaskCompletion(ctx, req)
		if err != nil {
			w.errorStats["report_completion_failed"]++
			w.logger.Printf("Failed to report task completion to broker: %v", err)
		} else if !resp.Success {
			w.logger.Printf("Broker rejected task completion report: %s", resp.Error)
		} else {
			w.logger.Printf("Successfully reported task %s completion to broker", taskID)
		}
	} else {
		w.logger.Printf("No broker client available to report task completion")
	}
}

// protoToTask 将protobuf任务转换为内部任务格式
func (w *Worker) protoToTask(protoTask *rpc.Task) *task.Task {
	taskObj := &task.Task{
		ID:         protoTask.Id,
		Type:       protoTask.Type,
		Status:     task.TaskStatus(protoTask.Status),
		WorkerID:   protoTask.WorkerId,
		RetryCount: int(protoTask.RetryCount),
		MaxRetries: int(protoTask.MaxRetries),
		Error:      protoTask.Error,
	}

	// 反序列化payload
	if protoTask.Payload != "" {
		var payload map[string]interface{}
		if err := json.Unmarshal([]byte(protoTask.Payload), &payload); err == nil {
			taskObj.Payload = payload
		}
	}

	// 反序列化result
	if protoTask.Result != "" {
		var result interface{}
		if err := json.Unmarshal([]byte(protoTask.Result), &result); err == nil {
			taskObj.Result = result
		}
	}

	return taskObj
}

// GetStatus 获取Worker状态
func (w *Worker) GetStatus() string {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.status
}

// GetCurrentTask 获取当前任务
func (w *Worker) GetCurrentTask() *task.Task {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.currentTask
}

// GetErrorStats 获取错误统计信息
func (w *Worker) GetErrorStats() map[string]int {
	w.mu.RLock()
	defer w.mu.RUnlock()
	
	stats := make(map[string]int)
	for k, v := range w.errorStats {
		stats[k] = v
	}
	return stats
}

// GetTaskStats 获取任务统计信息
func (w *Worker) GetTaskStats() map[string]int {
	w.mu.RLock()
	defer w.mu.RUnlock()
	
	stats := make(map[string]int)
	for k, v := range w.taskStats {
		stats[k] = v
	}
	return stats
}

// LogWorkerStatus 记录Worker状态
func (w *Worker) LogWorkerStatus() {
	w.mu.RLock()
	defer w.mu.RUnlock()
	
	w.logger.Printf("Worker Status - ID: %s, Status: %s, Supported Types: %v", 
		w.id, w.status, w.supportedTypes)
	
	if w.currentTask != nil {
		w.logger.Printf("Current Task: %s (type: %s)", w.currentTask.ID, w.currentTask.Type)
	}
	
	// 记录错误统计
	if len(w.errorStats) > 0 {
		w.logger.Printf("Error Stats: %+v", w.errorStats)
	}
	
	// 记录任务统计
	if len(w.taskStats) > 0 {
		w.logger.Printf("Task Stats: %+v", w.taskStats)
	}
	
	// 记录最后心跳时间
	if !w.lastHeartbeat.IsZero() {
		w.logger.Printf("Last Heartbeat: %v ago", time.Since(w.lastHeartbeat))
	}
}