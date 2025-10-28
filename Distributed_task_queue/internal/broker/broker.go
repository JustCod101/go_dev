package broker

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log"
	"net"
	"os"
	"sync"
	"time"

	"distributed-task-queue/pkg/raft"
	"distributed-task-queue/pkg/rpc"
	"distributed-task-queue/pkg/storage"
	"distributed-task-queue/pkg/task"

	"google.golang.org/grpc"
)

// Broker 任务队列代理
type Broker struct {
	rpc.UnimplementedBrokerServiceServer

	mu sync.RWMutex

	// Raft相关
	raftNode *raft.RaftNode
	applyCh  chan raft.LogEntry

	// 存储系统
	storage storage.Storage

	// 任务管理
	tasks       map[string]*task.Task // taskID -> task
	pendingTasks []string             // 待处理任务队列
	runningTasks map[string]*task.Task // workerID -> task

	// Worker管理
	workers map[string]*WorkerInfo // workerID -> worker info

	// 幂等性处理
	submittedTasks map[string]bool   // 用于任务去重，存储已提交的任务ID
	taskHashes     map[string]string // payload hash -> taskID，用于检测重复任务

	// 命令应用等待机制
	pendingCommands map[uint64]chan string // index -> taskID channel

	// 错误统计和监控
	errorStats map[string]int // 错误类型 -> 计数
	retryStats map[string]int // 重试原因 -> 计数

	// gRPC服务器
	grpcServer *grpc.Server

	id       string
	address  string
	dataDir  string
	logger   *log.Logger

	stopCh chan struct{}
}

// WorkerInfo Worker信息
type WorkerInfo struct {
	ID             string
	Address        string
	SupportedTypes []string
	Status         string // "idle", "busy"
	LastHeartbeat  time.Time
	Client         rpc.WorkerServiceClient
}

// BrokerConfig Broker配置
type BrokerConfig struct {
	ID      string
	Address string
	DataDir string
	Peers   map[string]string // nodeID -> address
}

// NewBroker 创建新的Broker
func NewBroker(config *BrokerConfig) *Broker {
	applyCh := make(chan raft.LogEntry, 100)

	// 初始化存储系统
	dbPath := fmt.Sprintf("%s/broker_%s.db", config.DataDir, config.ID)
	sqliteStorage, err := storage.NewSQLiteStorage(dbPath)
	if err != nil {
		panic(fmt.Sprintf("Failed to initialize storage: %v", err))
	}

	broker := &Broker{
		storage:         sqliteStorage,
		tasks:           make(map[string]*task.Task),
		pendingTasks:    make([]string, 0),
		runningTasks:    make(map[string]*task.Task),
		workers:         make(map[string]*WorkerInfo),
		submittedTasks:  make(map[string]bool),
		taskHashes:      make(map[string]string),
		pendingCommands: make(map[uint64]chan string),
		errorStats:      make(map[string]int),
		retryStats:      make(map[string]int),
		id:              config.ID,
		address:         config.Address,
		dataDir:         config.DataDir,
		logger:          log.New(os.Stdout, fmt.Sprintf("[Broker-%s] ", config.ID), log.LstdFlags),
		applyCh:         applyCh,
		stopCh:          make(chan struct{}),
	}

	// 创建Raft节点
	persister := storage.NewFilePersister(config.DataDir, config.ID)
	peers := make(map[string]raft.RaftPeer)

	// 这里需要实现RaftPeer接口来连接其他节点
	// 为了简化，我们先创建一个单节点的Raft
	broker.raftNode = raft.NewRaftNode(config.ID, peers, persister, applyCh)

	return broker
}

// Start 启动Broker
func (b *Broker) Start() error {
	// 从存储恢复任务状态
	if err := b.recoverTasksFromStorage(); err != nil {
		b.logger.Printf("Failed to recover tasks from storage: %v", err)
		return err
	}

	// 启动Raft节点
	b.raftNode.Start()

	// 启动应用日志处理
	go b.applyLoop()

	// 启动Worker健康检查
	go b.workerHealthCheck()

	// 启动任务调度
	go b.taskScheduler()

	// 启动gRPC服务器
	if err := b.startGRPCServer(); err != nil {
		b.logger.Printf("Failed to start gRPC server: %v", err)
		return err
	}

	b.logger.Printf("Broker started on %s", b.address)
	return nil
}

// Stop 停止Broker
func (b *Broker) Stop() {
	close(b.stopCh)
	if b.grpcServer != nil {
		b.grpcServer.GracefulStop()
	}
	b.raftNode.Stop()
	b.logger.Printf("Broker stopped")
}

// startGRPCServer 启动gRPC服务器
func (b *Broker) startGRPCServer() error {
	lis, err := net.Listen("tcp", b.address)
	if err != nil {
		return fmt.Errorf("failed to listen on %s: %v", b.address, err)
	}

	b.grpcServer = grpc.NewServer()
	rpc.RegisterBrokerServiceServer(b.grpcServer, b)

	go func() {
		b.logger.Printf("gRPC server listening on %s", b.address)
		if err := b.grpcServer.Serve(lis); err != nil {
			b.logger.Printf("gRPC server error: %v", err)
		}
	}()

	return nil
}

// calculateTaskHash 计算任务的hash值用于去重
func (b *Broker) calculateTaskHash(taskType string, payload map[string]interface{}) string {
	data := map[string]interface{}{
		"type":    taskType,
		"payload": payload,
	}
	
	jsonData, _ := json.Marshal(data)
	hash := sha256.Sum256(jsonData)
	return hex.EncodeToString(hash[:])
}

// SubmitTask 提交任务
func (b *Broker) SubmitTask(ctx context.Context, req *rpc.SubmitTaskRequest) (*rpc.SubmitTaskResponse, error) {
	// 检查是否为Leader
	if !b.raftNode.IsLeader() {
		return &rpc.SubmitTaskResponse{
			Success: false,
			Error:   "not leader",
		}, nil
	}

	// 创建任务
	payload := make(map[string]interface{})
	if err := json.Unmarshal([]byte(req.Payload), &payload); err != nil {
		return &rpc.SubmitTaskResponse{
			Success: false,
			Error:   fmt.Sprintf("invalid payload: %v", err),
		}, nil
	}

	// 计算任务hash用于幂等性检查
	taskHash := b.calculateTaskHash(req.Type, payload)
	
	b.mu.Lock()
	// 检查是否已存在相同的任务
	if existingTaskID, exists := b.taskHashes[taskHash]; exists {
		if existingTask, taskExists := b.tasks[existingTaskID]; taskExists {
			b.mu.Unlock()
			return &rpc.SubmitTaskResponse{
				TaskId:  existingTask.ID,
				Success: true,
			}, nil
		}
	}
	b.mu.Unlock()

	newTask := task.NewTask(req.Type, payload)
	if req.MaxRetries > 0 {
		newTask.MaxRetries = int(req.MaxRetries)
	}
	if req.TimeoutSeconds > 0 {
		newTask.Timeout = time.Duration(req.TimeoutSeconds) * time.Second
	}

	// 通过Raft提交任务
	command := map[string]interface{}{
		"type":      "submit_task",
		"task":      newTask,
		"task_hash": taskHash,
	}

	index, term, isLeader := b.raftNode.Submit(command)
	if !isLeader {
		return &rpc.SubmitTaskResponse{
			Success: false,
			Error:   "not leader",
		}, nil
	}

	b.logger.Printf("Submitted task %s at index %d, term %d", newTask.ID, index, term)

	// 等待命令被应用
	resultCh := make(chan string, 1)
	b.mu.Lock()
	b.pendingCommands[uint64(index)] = resultCh
	b.mu.Unlock()

	// 等待应用结果，设置超时
	select {
	case taskID := <-resultCh:
		return &rpc.SubmitTaskResponse{
			TaskId:  taskID,
			Success: true,
		}, nil
	case <-time.After(5 * time.Second):
		// 清理等待通道
		b.mu.Lock()
		delete(b.pendingCommands, uint64(index))
		b.mu.Unlock()
		return &rpc.SubmitTaskResponse{
			Success: false,
			Error:   "timeout waiting for command to be applied",
		}, nil
	}
}

// QueryTask 查询任务状态
func (b *Broker) QueryTask(ctx context.Context, req *rpc.QueryTaskRequest) (*rpc.QueryTaskResponse, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()

	taskObj, exists := b.tasks[req.TaskId]
	if !exists {
		return &rpc.QueryTaskResponse{
			Found: false,
		}, nil
	}

	// 转换任务状态
	protoTask := b.taskToProto(taskObj)

	return &rpc.QueryTaskResponse{
		Task:  protoTask,
		Found: true,
	}, nil
}

// WorkerHeartbeat 处理Worker心跳
func (b *Broker) WorkerHeartbeat(ctx context.Context, req *rpc.HeartbeatRequest) (*rpc.HeartbeatResponse, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	workerID := req.WorkerId
	now := time.Now()

	// 更新或创建Worker信息
	if worker, exists := b.workers[workerID]; exists {
		worker.LastHeartbeat = now
		worker.Status = req.Status
		worker.SupportedTypes = req.SupportedTypes
		b.logger.Printf("Updated heartbeat for worker %s, status: %s", workerID, req.Status)
	} else {
		// 新Worker注册
		b.workers[workerID] = &WorkerInfo{
			ID:             workerID,
			SupportedTypes: req.SupportedTypes,
			Status:         req.Status,
			LastHeartbeat:  now,
		}
		b.logger.Printf("Registered new worker %s with types: %v", workerID, req.SupportedTypes)
	}

	return &rpc.HeartbeatResponse{
		Success: true,
		Message: "Heartbeat received",
	}, nil
}

// RequestTask Worker请求任务
func (b *Broker) RequestTask(ctx context.Context, req *rpc.GetTaskRequest) (*rpc.GetTaskResponse, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	workerID := req.WorkerId
	supportedTypes := req.SupportedTypes

	// 检查Worker是否已注册
	worker, exists := b.workers[workerID]
	if !exists {
		b.logger.Printf("Unknown worker %s requesting task", workerID)
		return &rpc.GetTaskResponse{
			HasTask: false,
		}, nil
	}

	// 检查Worker是否空闲
	if worker.Status != "idle" {
		return &rpc.GetTaskResponse{
			HasTask: false,
		}, nil
	}

	// 查找适合的任务
	for i, taskID := range b.pendingTasks {
		taskObj := b.tasks[taskID]
		
		// 检查任务是否已经到了调度时间
		if taskObj.ScheduledAt.After(time.Now()) {
			continue
		}
		
		// 检查Worker是否支持这种任务类型
		supported := false
		for _, supportedType := range supportedTypes {
			if supportedType == taskObj.Type {
				supported = true
				break
			}
		}
		
		if !supported {
			continue
		}

		// 找到合适的任务，分配给Worker
		taskObj.Status = task.TaskStatusRunning
		taskObj.WorkerID = workerID
		now := time.Now()
		taskObj.StartedAt = &now
		
		// 更新Worker状态
		worker.Status = "busy"
		
		// 从pending队列中移除任务
		b.pendingTasks = append(b.pendingTasks[:i], b.pendingTasks[i+1:]...)
		
		// 添加到运行任务
		b.runningTasks[workerID] = taskObj
		
		b.logger.Printf("Assigned task %s to worker %s", taskID, workerID)
		
		// 返回任务信息
		return &rpc.GetTaskResponse{
			Task:    b.taskToProto(taskObj),
			HasTask: true,
		}, nil
	}

	// 没有找到合适的任务
	return &rpc.GetTaskResponse{
		HasTask: false,
	}, nil
}

// ReportTaskCompletion Worker报告任务完成
func (b *Broker) ReportTaskCompletion(ctx context.Context, req *rpc.CompleteTaskRequest) (*rpc.CompleteTaskResponse, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	taskID := req.TaskId
	workerID := req.WorkerId
	success := req.Success
	result := req.Result
	errorMsg := req.Error

	// 检查任务是否存在
	taskObj, exists := b.tasks[taskID]
	if !exists {
		b.logger.Printf("Worker %s reported completion for unknown task %s", workerID, taskID)
		return &rpc.CompleteTaskResponse{
			Success: false,
			Error:   "Task not found",
		}, nil
	}

	// 检查任务是否正在由该Worker执行
	if taskObj.WorkerID != workerID {
		b.logger.Printf("Worker %s reported completion for task %s, but task is assigned to worker %s", 
			workerID, taskID, taskObj.WorkerID)
		return &rpc.CompleteTaskResponse{
			Success: false,
			Error:   "Task not assigned to this worker",
		}, nil
	}

	// 更新任务状态
	if success {
		taskObj.Status = task.TaskStatusCompleted
		taskObj.Result = map[string]interface{}{
			"data": result,
		}
		b.logger.Printf("Task %s completed successfully by worker %s", taskID, workerID)
	} else {
		taskObj.Status = task.TaskStatusFailed
		taskObj.Error = errorMsg
		b.logger.Printf("Task %s failed on worker %s: %s", taskID, workerID, errorMsg)
	}

	// 设置完成时间
	now := time.Now()
	taskObj.CompletedAt = &now

	// 更新Worker状态
	if worker, exists := b.workers[workerID]; exists {
		worker.Status = "idle"
	}

	// 从运行任务中移除
	delete(b.runningTasks, workerID)

	// 持久化任务状态（异步）
	go func() {
		if err := b.storage.UpdateTask(context.Background(), taskObj); err != nil {
			b.logger.Printf("Failed to persist task %s to storage: %v", taskID, err)
		}
	}()

	return &rpc.CompleteTaskResponse{
		Success: true,
		Error:   "",
	}, nil
}

// RegisterWorker 注册Worker
func (b *Broker) RegisterWorker(workerID, address string, supportedTypes []string) error {
	b.mu.Lock()
	b.workers[workerID] = &WorkerInfo{
		ID:             workerID,
		Address:        address,
		SupportedTypes: supportedTypes,
		Status:         "idle",
		LastHeartbeat:  time.Now(),
		Client:         nil, // Worker主动请求任务，不需要客户端连接
	}
	b.mu.Unlock()

	b.logger.Printf("Registered worker %s at %s", workerID, address)
	return nil
}

// applyLoop 处理Raft应用的日志
func (b *Broker) applyLoop() {
	for {
		select {
		case <-b.stopCh:
			return
		case entry := <-b.applyCh:
			b.applyCommand(entry.Command, entry.Index)
		}
	}
}

// applyCommand 应用命令
func (b *Broker) applyCommand(command interface{}, index int) {
	cmdMap, ok := command.(map[string]interface{})
	if !ok {
		b.logger.Printf("Invalid command format: %v", command)
		return
	}

	cmdType, ok := cmdMap["type"].(string)
	if !ok {
		b.logger.Printf("Invalid command type: %v", cmdMap)
		return
	}

	switch cmdType {
	case "submit_task":
		b.applySubmitTask(cmdMap, uint64(index))
	case "complete_task":
		b.applyCompleteTask(cmdMap)
	default:
		b.logger.Printf("Unknown command type: %s", cmdType)
	}
}

// applySubmitTask 应用提交任务命令
func (b *Broker) applySubmitTask(cmdMap map[string]interface{}, index uint64) {
	taskData, ok := cmdMap["task"]
	if !ok {
		b.logger.Printf("Invalid submit_task command: missing task")
		return
	}

	taskHash, hasHash := cmdMap["task_hash"].(string)

	// 将interface{}转换为Task
	taskBytes, err := json.Marshal(taskData)
	if err != nil {
		b.logger.Printf("Failed to marshal task: %v", err)
		return
	}

	var newTask task.Task
	if err := json.Unmarshal(taskBytes, &newTask); err != nil {
		b.logger.Printf("Failed to unmarshal task: %v", err)
		return
	}

	b.mu.Lock()
	defer b.mu.Unlock()

	// 首先检查是否已有相同hash的任务（幂等性处理）
	if hasHash {
		if existingTaskID, exists := b.taskHashes[taskHash]; exists {
			if _, taskExists := b.tasks[existingTaskID]; taskExists {
				// 通知等待的命令，返回已存在的任务ID
				if ch, exists := b.pendingCommands[index]; exists {
					select {
					case ch <- existingTaskID:
					default:
					}
					delete(b.pendingCommands, index)
				}
				return
			}
		}
	}

	// 检查任务ID是否已经存在
	if _, exists := b.submittedTasks[newTask.ID]; exists {
		b.logger.Printf("Task %s already exists, skipping", newTask.ID)
		return
	}

	// 存储任务
	b.tasks[newTask.ID] = &newTask
	b.submittedTasks[newTask.ID] = true
	b.pendingTasks = append(b.pendingTasks, newTask.ID)

	// 存储任务hash用于去重
		if hasHash {
			b.taskHashes[taskHash] = newTask.ID
		}

	// 持久化任务到存储
	ctx := context.Background()
	if err := b.storage.SaveTask(ctx, &newTask); err != nil {
		b.logger.Printf("Failed to persist task %s to storage: %v", newTask.ID, err)
		b.errorStats["storage_save_error"]++
	}

	b.logger.Printf("Applied submit_task: %s", newTask.ID)

	// 通知等待的命令
	if ch, exists := b.pendingCommands[index]; exists {
		select {
		case ch <- newTask.ID:
		default:
		}
		delete(b.pendingCommands, index)
	}
}

// applyCompleteTask 应用完成任务命令
func (b *Broker) applyCompleteTask(cmdMap map[string]interface{}) {
	taskID, _ := cmdMap["task_id"].(string)
	workerID, _ := cmdMap["worker_id"].(string)
	success, _ := cmdMap["success"].(bool)
	errorMsg, _ := cmdMap["error"].(string)

	// 更新任务状态
	if taskObj, exists := b.tasks[taskID]; exists {
		now := time.Now()
		taskObj.CompletedAt = &now

		if success {
			taskObj.Status = task.TaskStatusCompleted
			b.logger.Printf("Task %s completed successfully on worker %s (duration: %v)", 
				taskID, workerID, now.Sub(*taskObj.StartedAt))
		} else {
			// 任务执行失败
			failureReason := fmt.Sprintf("execution failed: %s", errorMsg)
			b.errorStats["execution_failure"]++
			
			if taskObj.CanRetry() {
				retryReason := fmt.Sprintf("execution_failure_retry_%d", taskObj.RetryCount+1)
				b.retryStats[retryReason]++
				
				taskObj.Status = task.TaskStatusRetrying
				taskObj.RetryCount++
				taskObj.Error = failureReason
				
				// 计算退避延迟
				backoffDelay := b.calculateBackoffDelay(taskObj.RetryCount)
				taskObj.ScheduledAt = time.Now().Add(backoffDelay)
				
				b.pendingTasks = append(b.pendingTasks, taskObj.ID)
				
				b.logger.Printf("Task %s scheduled for retry %d after %v delay due to execution failure: %s", 
					taskID, taskObj.RetryCount, backoffDelay, errorMsg)
			} else {
				taskObj.Status = task.TaskStatusFailed
				taskObj.Error = fmt.Sprintf("%s (max retries %d exceeded)", failureReason, taskObj.MaxRetries)
				
				b.errorStats["execution_failure_max_retries"]++
				b.logger.Printf("Task %s failed permanently due to execution failure: %s", 
					taskID, taskObj.Error)
			}
		}

		// 持久化任务状态更新到存储
		ctx := context.Background()
		if err := b.storage.UpdateTask(ctx, taskObj); err != nil {
			b.logger.Printf("Failed to update task %s in storage: %v", taskID, err)
			b.errorStats["storage_update_error"]++
		}
	}

	// 从运行任务中移除
	delete(b.runningTasks, workerID)

	// 更新Worker状态
	if worker, exists := b.workers[workerID]; exists {
		worker.Status = "idle"
		b.logger.Printf("Worker %s marked as idle after task completion", workerID)
	}

	b.logger.Printf("Applied complete_task: %s, success: %v", taskID, success)
}

// taskScheduler 任务调度器
func (b *Broker) taskScheduler() {
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-b.stopCh:
			return
		case <-ticker.C:
			b.scheduleTasks()
		}
	}
}

// scheduleTasks 调度任务
func (b *Broker) scheduleTasks() {
	if !b.raftNode.IsLeader() {
		return
	}

	b.mu.Lock()
	defer b.mu.Unlock()

	// 检查超时任务
	b.checkTimeoutTasks()

	// 任务调度现在通过Worker的RequestTask调用来完成
	// 这里只需要检查超时任务即可
}

// checkTimeoutTasks 检查超时任务
func (b *Broker) checkTimeoutTasks() {
	for workerID, taskObj := range b.runningTasks {
		if taskObj.IsExpired() {
			timeoutReason := fmt.Sprintf("timeout after %v", taskObj.Timeout)
			b.logger.Printf("Task %s timeout on worker %s (timeout: %v, started: %v)", 
				taskObj.ID, workerID, taskObj.Timeout, taskObj.StartedAt)

			// 更新错误统计
			b.errorStats["timeout"]++

			// 重新调度任务
			if taskObj.CanRetry() {
				retryReason := fmt.Sprintf("timeout_retry_%d", taskObj.RetryCount+1)
				b.retryStats[retryReason]++
				
				taskObj.Status = task.TaskStatusRetrying
				taskObj.RetryCount++
				taskObj.Error = timeoutReason
				
				// 计算退避延迟
				backoffDelay := b.calculateBackoffDelay(taskObj.RetryCount)
				taskObj.ScheduledAt = time.Now().Add(backoffDelay)
				
				b.pendingTasks = append(b.pendingTasks, taskObj.ID)
				
				b.logger.Printf("Task %s scheduled for retry %d after %v delay", 
					taskObj.ID, taskObj.RetryCount, backoffDelay)
			} else {
				taskObj.Status = task.TaskStatusFailed
				taskObj.Error = fmt.Sprintf("%s (max retries %d exceeded)", timeoutReason, taskObj.MaxRetries)
				now := time.Now()
				taskObj.CompletedAt = &now
				
				b.errorStats["max_retries_exceeded"]++
				b.logger.Printf("Task %s failed permanently: %s", taskObj.ID, taskObj.Error)
			}

			// 从运行任务中移除
			delete(b.runningTasks, workerID)

			// 更新Worker状态并记录Worker问题
			if worker, exists := b.workers[workerID]; exists {
				worker.Status = "idle"
				b.logger.Printf("Worker %s marked as idle due to task timeout", workerID)
			}
		}
	}
}

// calculateBackoffDelay 计算退避延迟
func (b *Broker) calculateBackoffDelay(retryCount int) time.Duration {
	// 指数退避：2^retryCount 秒，最大60秒
	delay := time.Duration(1<<uint(retryCount)) * time.Second
	maxDelay := 60 * time.Second
	if delay > maxDelay {
		delay = maxDelay
	}
	return delay
}



// workerHealthCheck Worker健康检查
func (b *Broker) workerHealthCheck() {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-b.stopCh:
			return
		case <-ticker.C:
			b.checkWorkerHealth()
		}
	}
}

// checkWorkerHealth 检查Worker健康状态
func (b *Broker) checkWorkerHealth() {
	unhealthyThreshold := 5 * time.Second
	now := time.Now()

	for workerID, worker := range b.workers {
		if now.Sub(worker.LastHeartbeat) > unhealthyThreshold {
			b.logger.Printf("Worker %s is unhealthy (last heartbeat: %v ago)", 
				workerID, now.Sub(worker.LastHeartbeat))
			
			b.errorStats["worker_unhealthy"]++

			// 检查是否有正在运行的任务
			if runningTask, exists := b.runningTasks[workerID]; exists {
				taskFailureReason := fmt.Sprintf("worker %s became unhealthy", workerID)
				b.logger.Printf("Rescheduling task %s due to worker failure: %s", 
					runningTask.ID, taskFailureReason)

				// 重新调度任务
				if runningTask.CanRetry() {
					retryReason := fmt.Sprintf("worker_failure_retry_%d", runningTask.RetryCount+1)
					b.retryStats[retryReason]++
					
					runningTask.Status = task.TaskStatusRetrying
					runningTask.RetryCount++
					runningTask.Error = taskFailureReason
					
					// 计算退避延迟
					backoffDelay := b.calculateBackoffDelay(runningTask.RetryCount)
					runningTask.ScheduledAt = time.Now().Add(backoffDelay)
					
					b.pendingTasks = append(b.pendingTasks, runningTask.ID)
					
					b.logger.Printf("Task %s scheduled for retry %d after %v delay due to worker failure", 
						runningTask.ID, runningTask.RetryCount, backoffDelay)
				} else {
					runningTask.Status = task.TaskStatusFailed
					runningTask.Error = fmt.Sprintf("%s (max retries %d exceeded)", taskFailureReason, runningTask.MaxRetries)
					now := time.Now()
					runningTask.CompletedAt = &now
					
					b.errorStats["worker_failure_max_retries"]++
					b.logger.Printf("Task %s failed permanently due to worker failure: %s", 
						runningTask.ID, runningTask.Error)
				}

				// 从运行任务中移除
				delete(b.runningTasks, workerID)
			}

			// 移除不健康的Worker
			delete(b.workers, workerID)
			b.logger.Printf("Removed unhealthy worker %s", workerID)
		}
	}
}

// taskToProto 将Task转换为protobuf格式
func (b *Broker) taskToProto(t *task.Task) *rpc.Task {
	protoTask := &rpc.Task{
		Id:             t.ID,
		Type:           t.Type,
		Status:         rpc.TaskStatus(t.Status),
		WorkerId:       t.WorkerID,
		RetryCount:     int32(t.RetryCount),
		MaxRetries:     int32(t.MaxRetries),
		TimeoutSeconds: int64(t.Timeout.Seconds()),
	}

	// 序列化payload
	if payloadBytes, err := json.Marshal(t.Payload); err == nil {
		protoTask.Payload = string(payloadBytes)
	}

	// 序列化result
	if t.Result != nil {
		if resultBytes, err := json.Marshal(t.Result); err == nil {
			protoTask.Result = string(resultBytes)
		}
	}

	protoTask.Error = t.Error

	return protoTask
}

// GetErrorStats 获取错误统计信息
func (b *Broker) GetErrorStats() map[string]int {
	b.mu.RLock()
	defer b.mu.RUnlock()
	
	stats := make(map[string]int)
	for k, v := range b.errorStats {
		stats[k] = v
	}
	return stats
}

// GetRetryStats 获取重试统计信息
func (b *Broker) GetRetryStats() map[string]int {
	b.mu.RLock()
	defer b.mu.RUnlock()
	
	stats := make(map[string]int)
	for k, v := range b.retryStats {
		stats[k] = v
	}
	return stats
}

// LogSystemStatus 记录系统状态
func (b *Broker) LogSystemStatus() {
	b.mu.RLock()
	defer b.mu.RUnlock()
	
	totalTasks := len(b.tasks)
	pendingTasks := len(b.pendingTasks)
	runningTasks := len(b.runningTasks)
	activeWorkers := len(b.workers)
	
	completedTasks := 0
	failedTasks := 0
	for _, taskObj := range b.tasks {
		switch taskObj.Status {
		case task.TaskStatusCompleted:
			completedTasks++
		case task.TaskStatusFailed:
			failedTasks++
		}
	}
	
	b.logger.Printf("System Status - Total: %d, Pending: %d, Running: %d, Completed: %d, Failed: %d, Workers: %d", 
		totalTasks, pendingTasks, runningTasks, completedTasks, failedTasks, activeWorkers)
	
	// 记录错误统计
	if len(b.errorStats) > 0 {
		b.logger.Printf("Error Stats: %+v", b.errorStats)
	}
	
	// 记录重试统计
	if len(b.retryStats) > 0 {
		b.logger.Printf("Retry Stats: %+v", b.retryStats)
	}
}

// recoverTasksFromStorage 从存储恢复任务状态
func (b *Broker) recoverTasksFromStorage() error {
	b.mu.Lock()
	defer b.mu.Unlock()

	ctx := context.Background()

	// 获取所有未完成的任务
	tasks, err := b.storage.ListTasks(ctx, task.TaskStatusPending, 1000)
	if err != nil {
		return fmt.Errorf("failed to get pending tasks: %v", err)
	}

	runningTasks, err := b.storage.ListTasks(ctx, task.TaskStatusRunning, 1000)
	if err != nil {
		return fmt.Errorf("failed to get running tasks: %v", err)
	}

	// 恢复待处理任务
	for _, t := range tasks {
		b.tasks[t.ID] = t
		b.pendingTasks = append(b.pendingTasks, t.ID)
		b.submittedTasks[t.ID] = true
		
		// 重建任务哈希映射
		if t.Payload != nil {
			hash := b.calculateTaskHash(t.Type, t.Payload)
			b.taskHashes[hash] = t.ID
		}
	}

	// 恢复运行中的任务（将其重新标记为待处理，因为Worker可能已经失效）
	for _, t := range runningTasks {
		b.tasks[t.ID] = t
		// 将运行中的任务重新加入待处理队列
		t.Status = task.TaskStatusPending
		t.WorkerID = ""
		b.pendingTasks = append(b.pendingTasks, t.ID)
		b.submittedTasks[t.ID] = true
		
		// 更新存储中的任务状态
		if err := b.storage.UpdateTask(ctx, t); err != nil {
			b.logger.Printf("Failed to update recovered task %s: %v", t.ID, err)
		}
		
		// 重建任务哈希映射
		if t.Payload != nil {
			hash := b.calculateTaskHash(t.Type, t.Payload)
			b.taskHashes[hash] = t.ID
		}
	}

	b.logger.Printf("Recovered %d pending tasks and %d running tasks from storage", 
		len(tasks), len(runningTasks))
	
	return nil
}