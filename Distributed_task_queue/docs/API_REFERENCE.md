# API 参考文档

本文档详细描述了分布式任务队列系统的所有API接口。

## 目录

1. [客户端API](#客户端api)
2. [Broker API](#broker-api)
3. [Worker API](#worker-api)
4. [数据结构](#数据结构)
5. [错误代码](#错误代码)
6. [示例代码](#示例代码)

## 客户端API

### Client

客户端是与Broker交互的主要接口。

#### 构造函数

```go
func NewClient(config *ClientConfig) *Client
```

创建新的客户端实例。

**参数:**
- `config`: 客户端配置

**返回:**
- `*Client`: 客户端实例

#### Connect

```go
func (c *Client) Connect() error
```

连接到Broker。

**返回:**
- `error`: 连接错误，成功时为nil

#### Close

```go
func (c *Client) Close() error
```

关闭与Broker的连接。

**返回:**
- `error`: 关闭错误，成功时为nil

#### SubmitTask

```go
func (c *Client) SubmitTask(taskType string, payload map[string]interface{}) (*task.Task, error)
```

提交单个任务。

**参数:**
- `taskType`: 任务类型
- `payload`: 任务负载数据

**返回:**
- `*task.Task`: 创建的任务对象
- `error`: 提交错误

**示例:**
```go
task, err := client.SubmitTask("send_email", map[string]interface{}{
    "to": "user@example.com",
    "subject": "Hello",
    "body": "Hello World!",
})
```

#### SubmitTaskWithOptions

```go
func (c *Client) SubmitTaskWithOptions(taskType string, payload map[string]interface{}, options *SubmitOptions) (*task.Task, error)
```

使用选项提交任务。

**参数:**
- `taskType`: 任务类型
- `payload`: 任务负载数据
- `options`: 提交选项

**返回:**
- `*task.Task`: 创建的任务对象
- `error`: 提交错误

**示例:**
```go
options := &SubmitOptions{
    Priority: HighPriority,
    Timeout: 300 * time.Second,
    MaxRetries: 5,
    ScheduledAt: time.Now().Add(1 * time.Hour),
}

task, err := client.SubmitTaskWithOptions("process_data", payload, options)
```

#### QueryTask

```go
func (c *Client) QueryTask(taskID string) (*task.Task, error)
```

查询任务状态。

**参数:**
- `taskID`: 任务ID

**返回:**
- `*task.Task`: 任务对象
- `error`: 查询错误

#### WaitForTask

```go
func (c *Client) WaitForTask(ctx context.Context, taskID string) (*task.Task, error)
```

等待任务完成。

**参数:**
- `ctx`: 上下文
- `taskID`: 任务ID

**返回:**
- `*task.Task`: 完成的任务对象
- `error`: 等待错误

#### SubmitAndWait

```go
func (c *Client) SubmitAndWait(ctx context.Context, taskType string, payload map[string]interface{}) (*task.Task, error)
```

提交任务并等待完成。

**参数:**
- `ctx`: 上下文
- `taskType`: 任务类型
- `payload`: 任务负载数据

**返回:**
- `*task.Task`: 完成的任务对象
- `error`: 执行错误

#### BatchSubmitTasks

```go
func (c *Client) BatchSubmitTasks(tasks []TaskRequest) ([]*task.Task, error)
```

批量提交任务。

**参数:**
- `tasks`: 任务请求列表

**返回:**
- `[]*task.Task`: 创建的任务列表
- `error`: 提交错误

**示例:**
```go
tasks := []TaskRequest{
    {Type: "send_email", Payload: emailPayload1},
    {Type: "send_email", Payload: emailPayload2},
    {Type: "generate_report", Payload: reportPayload},
}

results, err := client.BatchSubmitTasks(tasks)
```

#### GetTaskStats

```go
func (c *Client) GetTaskStats() (*TaskStats, error)
```

获取任务统计信息。

**返回:**
- `*TaskStats`: 统计信息
- `error`: 获取错误

#### Ping

```go
func (c *Client) Ping() (bool, error)
```

检查Broker健康状态。

**返回:**
- `bool`: 健康状态
- `error`: 检查错误

### 配置结构

#### ClientConfig

```go
type ClientConfig struct {
    BrokerAddress     string        // Broker地址
    MaxConnections    int           // 最大连接数
    ConnectionTimeout time.Duration // 连接超时
    RequestTimeout    time.Duration // 请求超时
}
```

#### SubmitOptions

```go
type SubmitOptions struct {
    Priority    Priority      // 任务优先级
    Timeout     time.Duration // 任务超时
    MaxRetries  int           // 最大重试次数
    ScheduledAt time.Time     // 调度时间
}
```

#### TaskRequest

```go
type TaskRequest struct {
    Type    string                 // 任务类型
    Payload map[string]interface{} // 任务负载
    Options *SubmitOptions         // 提交选项
}
```

## Broker API

Broker提供gRPC服务接口。

### BrokerService

#### SubmitTask

```protobuf
rpc SubmitTask(SubmitTaskRequest) returns (SubmitTaskResponse);
```

提交任务到队列。

**请求:**
```protobuf
message SubmitTaskRequest {
    string type = 1;
    string payload = 2;
    int32 priority = 3;
    int32 timeout_seconds = 4;
    int32 max_retries = 5;
    int64 scheduled_at = 6;
}
```

**响应:**
```protobuf
message SubmitTaskResponse {
    bool success = 1;
    string task_id = 2;
    string error = 3;
}
```

#### QueryTask

```protobuf
rpc QueryTask(QueryTaskRequest) returns (QueryTaskResponse);
```

查询任务状态。

**请求:**
```protobuf
message QueryTaskRequest {
    string task_id = 1;
}
```

**响应:**
```protobuf
message QueryTaskResponse {
    bool success = 1;
    Task task = 2;
    string error = 3;
}
```

#### WorkerHeartbeat

```protobuf
rpc WorkerHeartbeat(HeartbeatRequest) returns (HeartbeatResponse);
```

Worker心跳。

**请求:**
```protobuf
message HeartbeatRequest {
    string worker_id = 1;
    string address = 2;
    repeated string supported_types = 3;
    string status = 4;
    string current_task_id = 5;
}
```

**响应:**
```protobuf
message HeartbeatResponse {
    bool success = 1;
    string error = 2;
}
```

## Worker API

Worker提供任务执行接口。

### WorkerService

#### GetTask

```protobuf
rpc GetTask(GetTaskRequest) returns (GetTaskResponse);
```

获取待执行任务。

**请求:**
```protobuf
message GetTaskRequest {
    string worker_id = 1;
    repeated string supported_types = 2;
}
```

**响应:**
```protobuf
message GetTaskResponse {
    bool has_task = 1;
    Task task = 2;
    string error = 3;
}
```

#### CompleteTask

```protobuf
rpc CompleteTask(CompleteTaskRequest) returns (CompleteTaskResponse);
```

完成任务执行。

**请求:**
```protobuf
message CompleteTaskRequest {
    string task_id = 1;
    string worker_id = 2;
    bool success = 3;
    string result = 4;
    string error = 5;
}
```

**响应:**
```protobuf
message CompleteTaskResponse {
    bool success = 1;
    string error = 2;
}
```

#### Heartbeat

```protobuf
rpc Heartbeat(HeartbeatRequest) returns (HeartbeatResponse);
```

Worker心跳。

### Worker接口

#### TaskHandler

```go
type TaskHandler interface {
    GetType() string
    Handle(ctx context.Context, task *Task) *TaskResult
}
```

任务处理器接口。

**方法:**
- `GetType()`: 返回处理的任务类型
- `Handle()`: 处理任务并返回结果

#### Worker

```go
type Worker struct {
    // 私有字段
}
```

Worker实例。

##### NewWorker

```go
func NewWorker(config *WorkerConfig) *Worker
```

创建新的Worker实例。

##### RegisterHandler

```go
func (w *Worker) RegisterHandler(handler TaskHandler)
```

注册任务处理器。

##### Start

```go
func (w *Worker) Start() error
```

启动Worker。

##### Stop

```go
func (w *Worker) Stop()
```

停止Worker。

##### GetStatus

```go
func (w *Worker) GetStatus() string
```

获取Worker状态。

##### GetCurrentTask

```go
func (w *Worker) GetCurrentTask() *Task
```

获取当前执行的任务。

##### GetErrorStats

```go
func (w *Worker) GetErrorStats() map[string]int
```

获取错误统计。

##### GetTaskStats

```go
func (w *Worker) GetTaskStats() map[string]int
```

获取任务统计。

#### WorkerConfig

```go
type WorkerConfig struct {
    ID             string   // Worker ID
    Address        string   // Worker地址
    BrokerAddress  string   // Broker地址
    SupportedTypes []string // 支持的任务类型
}
```

## 数据结构

### Task

```go
type Task struct {
    ID          string                 `json:"id"`
    Type        string                 `json:"type"`
    Payload     map[string]interface{} `json:"payload"`
    Status      TaskStatus             `json:"status"`
    Priority    Priority               `json:"priority"`
    CreatedAt   time.Time              `json:"created_at"`
    UpdatedAt   time.Time              `json:"updated_at"`
    ScheduledAt time.Time              `json:"scheduled_at"`
    StartedAt   *time.Time             `json:"started_at,omitempty"`
    CompletedAt *time.Time             `json:"completed_at,omitempty"`
    WorkerID    string                 `json:"worker_id"`
    RetryCount  int                    `json:"retry_count"`
    MaxRetries  int                    `json:"max_retries"`
    Timeout     time.Duration          `json:"timeout"`
    Result      interface{}            `json:"result,omitempty"`
    Error       string                 `json:"error,omitempty"`
}
```

### TaskResult

```go
type TaskResult struct {
    TaskID   string        `json:"task_id"`
    Success  bool          `json:"success"`
    Result   interface{}   `json:"result,omitempty"`
    Error    string        `json:"error,omitempty"`
    Duration time.Duration `json:"duration"`
    WorkerID string        `json:"worker_id"`
}
```

### TaskStatus

```go
type TaskStatus int

const (
    TaskStatusPending TaskStatus = iota
    TaskStatusRunning
    TaskStatusCompleted
    TaskStatusFailed
    TaskStatusRetrying
    TaskStatusCancelled
)
```

### Priority

```go
type Priority int

const (
    LowPriority Priority = iota
    NormalPriority
    HighPriority
    CriticalPriority
)
```

### TaskStats

```go
type TaskStats struct {
    TotalTasks        int           `json:"total_tasks"`
    PendingTasks      int           `json:"pending_tasks"`
    RunningTasks      int           `json:"running_tasks"`
    CompletedTasks    int           `json:"completed_tasks"`
    FailedTasks       int           `json:"failed_tasks"`
    AvgExecutionTime  time.Duration `json:"avg_execution_time"`
    TasksByType       map[string]int `json:"tasks_by_type"`
    TasksByStatus     map[string]int `json:"tasks_by_status"`
    ErrorStats        map[string]int `json:"error_stats"`
}
```

## 错误代码

### 客户端错误

| 错误代码 | 描述 | 解决方案 |
|---------|------|----------|
| `CONNECTION_FAILED` | 连接Broker失败 | 检查Broker地址和网络连接 |
| `INVALID_TASK_TYPE` | 无效的任务类型 | 检查任务类型是否正确 |
| `INVALID_PAYLOAD` | 无效的任务负载 | 检查负载数据格式 |
| `TASK_NOT_FOUND` | 任务不存在 | 检查任务ID是否正确 |
| `TIMEOUT` | 请求超时 | 增加超时时间或检查网络 |

### Broker错误

| 错误代码 | 描述 | 解决方案 |
|---------|------|----------|
| `STORAGE_ERROR` | 存储错误 | 检查数据库连接和权限 |
| `RAFT_ERROR` | Raft共识错误 | 检查集群状态和网络 |
| `WORKER_NOT_AVAILABLE` | 没有可用Worker | 启动更多Worker或检查Worker状态 |
| `QUEUE_FULL` | 队列已满 | 增加队列容量或处理积压任务 |

### Worker错误

| 错误代码 | 描述 | 解决方案 |
|---------|------|----------|
| `HANDLER_NOT_FOUND` | 找不到任务处理器 | 注册对应的任务处理器 |
| `TASK_PANIC` | 任务执行panic | 检查任务处理逻辑 |
| `TASK_TIMEOUT` | 任务执行超时 | 增加任务超时时间 |
| `BROKER_DISCONNECTED` | Broker连接断开 | 检查网络连接 |

## 示例代码

### 完整的客户端示例

```go
package main

import (
    "context"
    "fmt"
    "log"
    "time"
    
    "distributed-task-queue/pkg/client"
)

func main() {
    // 创建客户端
    config := &client.ClientConfig{
        BrokerAddress:     "localhost:8080",
        MaxConnections:    5,
        ConnectionTimeout: 10 * time.Second,
        RequestTimeout:    30 * time.Second,
    }
    
    c := client.NewClient(config)
    
    // 连接到Broker
    if err := c.Connect(); err != nil {
        log.Fatalf("连接失败: %v", err)
    }
    defer c.Close()
    
    // 检查连接
    if healthy, err := c.Ping(); err != nil || !healthy {
        log.Fatalf("Broker不健康: %v", err)
    }
    
    // 提交任务
    task, err := c.SubmitTaskWithOptions("send_email", map[string]interface{}{
        "to":      "user@example.com",
        "subject": "重要通知",
        "body":    "这是一封重要邮件",
    }, &client.SubmitOptions{
        Priority:   client.HighPriority,
        Timeout:    60 * time.Second,
        MaxRetries: 3,
    })
    
    if err != nil {
        log.Fatalf("任务提交失败: %v", err)
    }
    
    fmt.Printf("任务已提交: %s\n", task.ID)
    
    // 等待任务完成
    ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
    defer cancel()
    
    result, err := c.WaitForTask(ctx, task.ID)
    if err != nil {
        log.Fatalf("等待任务失败: %v", err)
    }
    
    if result.Status == task.TaskStatusCompleted {
        fmt.Printf("任务完成: %+v\n", result.Result)
    } else {
        fmt.Printf("任务失败: %s\n", result.Error)
    }
    
    // 获取统计信息
    stats, err := c.GetTaskStats()
    if err != nil {
        log.Printf("获取统计失败: %v", err)
    } else {
        fmt.Printf("任务统计: %+v\n", stats)
    }
}
```

### 完整的Worker示例

```go
package main

import (
    "context"
    "fmt"
    "log"
    "os"
    "os/signal"
    "syscall"
    "time"
    
    "distributed-task-queue/pkg/worker"
    "distributed-task-queue/pkg/task"
)

// 自定义任务处理器
type EmailHandler struct{}

func (h *EmailHandler) GetType() string {
    return "send_email"
}

func (h *EmailHandler) Handle(ctx context.Context, t *task.Task) *task.TaskResult {
    startTime := time.Now()
    
    // 获取邮件参数
    to, _ := t.Payload["to"].(string)
    subject, _ := t.Payload["subject"].(string)
    body, _ := t.Payload["body"].(string)
    
    // 模拟发送邮件
    fmt.Printf("发送邮件到 %s: %s\n", to, subject)
    
    // 模拟处理时间
    select {
    case <-ctx.Done():
        return &task.TaskResult{
            TaskID:   t.ID,
            Success:  false,
            Error:    "任务被取消",
            Duration: time.Since(startTime),
        }
    case <-time.After(2 * time.Second):
        // 邮件发送完成
    }
    
    return &task.TaskResult{
        TaskID:   t.ID,
        Success:  true,
        Result: map[string]interface{}{
            "message_id": "msg_123456",
            "sent_at":    time.Now(),
        },
        Duration: time.Since(startTime),
        WorkerID: "email-worker",
    }
}

func main() {
    // 创建Worker配置
    config := &worker.WorkerConfig{
        ID:            "email-worker-1",
        Address:       "localhost:8081",
        BrokerAddress: "localhost:8080",
        SupportedTypes: []string{"send_email"},
    }
    
    // 创建Worker
    w := worker.NewWorker(config)
    
    // 注册处理器
    w.RegisterHandler(&EmailHandler{})
    
    // 启动Worker
    if err := w.Start(); err != nil {
        log.Fatalf("启动Worker失败: %v", err)
    }
    
    fmt.Printf("Worker %s 已启动\n", config.ID)
    
    // 等待信号
    sigChan := make(chan os.Signal, 1)
    signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
    
    // 定期输出状态
    ticker := time.NewTicker(30 * time.Second)
    defer ticker.Stop()
    
    for {
        select {
        case <-sigChan:
            fmt.Println("收到停止信号，正在关闭Worker...")
            w.Stop()
            return
        case <-ticker.C:
            fmt.Printf("Worker状态: %s\n", w.GetStatus())
            if currentTask := w.GetCurrentTask(); currentTask != nil {
                fmt.Printf("当前任务: %s (%s)\n", currentTask.ID, currentTask.Type)
            }
        }
    }
}
```

### 批量任务处理示例

```go
package main

import (
    "fmt"
    "log"
    
    "distributed-task-queue/pkg/client"
)

func main() {
    config := &client.ClientConfig{
        BrokerAddress: "localhost:8080",
    }
    
    c := client.NewClient(config)
    if err := c.Connect(); err != nil {
        log.Fatal(err)
    }
    defer c.Close()
    
    // 准备批量任务
    tasks := make([]client.TaskRequest, 0, 100)
    
    // 添加邮件任务
    for i := 0; i < 50; i++ {
        tasks = append(tasks, client.TaskRequest{
            Type: "send_email",
            Payload: map[string]interface{}{
                "to":      fmt.Sprintf("user%d@example.com", i),
                "subject": "批量邮件",
                "body":    fmt.Sprintf("这是第%d封邮件", i+1),
            },
        })
    }
    
    // 添加报表任务
    for i := 0; i < 50; i++ {
        tasks = append(tasks, client.TaskRequest{
            Type: "generate_report",
            Payload: map[string]interface{}{
                "type":   "daily",
                "date":   fmt.Sprintf("2024-01-%02d", i+1),
                "format": "pdf",
            },
        })
    }
    
    // 批量提交
    fmt.Printf("提交%d个任务...\n", len(tasks))
    results, err := c.BatchSubmitTasks(tasks)
    if err != nil {
        log.Fatalf("批量提交失败: %v", err)
    }
    
    fmt.Printf("成功提交%d个任务\n", len(results))
    
    // 统计任务类型
    typeCount := make(map[string]int)
    for _, task := range results {
        typeCount[task.Type]++
    }
    
    for taskType, count := range typeCount {
        fmt.Printf("%s: %d个任务\n", taskType, count)
    }
}
```

这个API参考文档提供了完整的接口说明和使用示例，帮助开发者快速上手使用分布式任务队列系统。