# 分布式任务队列使用指南

本指南将详细介绍如何使用分布式任务队列系统，包括安装、配置、开发和部署。

## 目录

1. [系统要求](#系统要求)
2. [安装和构建](#安装和构建)
3. [基本使用](#基本使用)
4. [高级配置](#高级配置)
5. [自定义任务处理器](#自定义任务处理器)
6. [集群部署](#集群部署)
7. [监控和调试](#监控和调试)
8. [性能调优](#性能调优)
9. [故障排除](#故障排除)

## 系统要求

- Go 1.19 或更高版本
- SQLite3 (用于数据持久化)
- 网络连接 (用于集群通信)

## 安装和构建

### 1. 克隆项目

```bash
git clone <repository-url>
cd distributed-task-queue
```

### 2. 安装依赖

```bash
go mod download
```

### 3. 构建应用

```bash
# 构建所有组件
make build

# 或者单独构建
go build -o bin/broker cmd/broker/main.go
go build -o bin/demo_client examples/demo/main.go
go build -o bin/demo_worker examples/demo_worker/main.go
```

## 基本使用

### 启动单节点系统

#### 1. 启动Broker

```bash
./bin/broker
```

默认配置：
- 监听地址: `localhost:8080`
- 数据目录: `./data`
- 单节点模式

#### 2. 启动Worker

```bash
./bin/demo_worker
```

Worker将自动连接到Broker并注册以下任务类型：
- `send_email`: 邮件发送
- `generate_report`: 报表生成
- `calculate`: 数值计算
- `process_image`: 图像处理

#### 3. 提交任务

```bash
./bin/demo_client
```

这将提交多个示例任务并展示系统功能。

### 使用客户端API

#### 基本任务提交

```go
package main

import (
    "context"
    "fmt"
    "log"
    
    "distributed-task-queue/pkg/client"
)

func main() {
    // 创建客户端
    config := &client.ClientConfig{
        BrokerAddress: "localhost:8080",
    }
    c := client.NewClient(config)
    
    // 连接
    if err := c.Connect(); err != nil {
        log.Fatal(err)
    }
    defer c.Close()
    
    // 提交任务
    task, err := c.SubmitTask("send_email", map[string]interface{}{
        "to":      "user@example.com",
        "subject": "测试邮件",
        "body":    "这是一封测试邮件",
    })
    if err != nil {
        log.Fatal(err)
    }
    
    fmt.Printf("任务ID: %s\n", task.ID)
}
```

#### 等待任务完成

```go
// 同步等待任务完成
result, err := c.WaitForTask(context.Background(), task.ID)
if err != nil {
    log.Fatal(err)
}

fmt.Printf("任务结果: %+v\n", result)
```

#### 查询任务状态

```go
// 查询任务状态
task, err := c.QueryTask(task.ID)
if err != nil {
    log.Fatal(err)
}

fmt.Printf("任务状态: %s\n", task.Status)
```

#### 批量提交任务

```go
tasks := []client.TaskRequest{
    {Type: "send_email", Payload: emailPayload1},
    {Type: "send_email", Payload: emailPayload2},
    {Type: "generate_report", Payload: reportPayload},
}

results, err := c.BatchSubmitTasks(tasks)
if err != nil {
    log.Fatal(err)
}

for _, result := range results {
    fmt.Printf("任务ID: %s, 状态: %s\n", result.ID, result.Status)
}
```

## 高级配置

### Broker配置

创建配置文件 `config/broker.yaml`:

```yaml
id: "broker-1"
address: "localhost:8080"
data_dir: "./data"
log_level: "info"

# 集群配置
peers:
  broker-2: "localhost:8081"
  broker-3: "localhost:8082"

# 性能配置
max_tasks: 10000
worker_timeout: 30s
heartbeat_interval: 5s

# 存储配置
storage:
  type: "sqlite"
  connection_string: "./data/tasks.db"
  max_connections: 10
```

使用配置文件启动：

```bash
./bin/broker -config=config/broker.yaml
```

### Worker配置

创建配置文件 `config/worker.yaml`:

```yaml
id: "worker-1"
address: "localhost:8081"
broker_address: "localhost:8080"

# 支持的任务类型
supported_types:
  - "send_email"
  - "generate_report"
  - "calculate"
  - "process_image"

# 性能配置
max_concurrent_tasks: 5
heartbeat_interval: 5s
task_timeout: 300s

# 重试配置
max_retries: 3
retry_backoff: "exponential"
```

## 自定义任务处理器

### 创建处理器

```go
package handlers

import (
    "context"
    "fmt"
    "time"
    
    "distributed-task-queue/pkg/task"
)

// 数据备份处理器
type BackupHandler struct{}

func (h *BackupHandler) GetType() string {
    return "backup_data"
}

func (h *BackupHandler) Handle(ctx context.Context, t *task.Task) *task.TaskResult {
    startTime := time.Now()
    
    // 获取任务参数
    source, ok := t.Payload["source"].(string)
    if !ok {
        return &task.TaskResult{
            TaskID:   t.ID,
            Success:  false,
            Error:    "missing source parameter",
            Duration: time.Since(startTime),
        }
    }
    
    destination, ok := t.Payload["destination"].(string)
    if !ok {
        return &task.TaskResult{
            TaskID:   t.ID,
            Success:  false,
            Error:    "missing destination parameter",
            Duration: time.Since(startTime),
        }
    }
    
    // 执行备份逻辑
    fmt.Printf("开始备份: %s -> %s\n", source, destination)
    
    // 模拟备份过程
    select {
    case <-ctx.Done():
        return &task.TaskResult{
            TaskID:   t.ID,
            Success:  false,
            Error:    "task cancelled",
            Duration: time.Since(startTime),
        }
    case <-time.After(10 * time.Second):
        // 备份完成
    }
    
    return &task.TaskResult{
        TaskID:   t.ID,
        Success:  true,
        Result: map[string]interface{}{
            "backup_size": "1.2GB",
            "files_count": 1500,
            "backup_path": destination,
        },
        Duration: time.Since(startTime),
    }
}
```

### 注册处理器

```go
func main() {
    config := &worker.WorkerConfig{
        ID:            "backup-worker",
        Address:       "localhost:8082",
        BrokerAddress: "localhost:8080",
        SupportedTypes: []string{"backup_data"},
    }
    
    w := worker.NewWorker(config)
    
    // 注册自定义处理器
    w.RegisterHandler(&BackupHandler{})
    
    if err := w.Start(); err != nil {
        log.Fatal(err)
    }
    
    // 等待信号
    sigChan := make(chan os.Signal, 1)
    signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
    <-sigChan
    
    w.Stop()
}
```

### 提交自定义任务

```go
task, err := client.SubmitTask("backup_data", map[string]interface{}{
    "source":      "/data/important",
    "destination": "/backup/important_20240101",
    "compression": true,
})
```

## 集群部署

### 三节点集群示例

#### 节点1 (Leader)

```bash
./bin/broker \
  -id=broker-1 \
  -address=192.168.1.10:8080 \
  -data-dir=/data/broker-1 \
  -peers=broker-2:192.168.1.11:8080,broker-3:192.168.1.12:8080
```

#### 节点2

```bash
./bin/broker \
  -id=broker-2 \
  -address=192.168.1.11:8080 \
  -data-dir=/data/broker-2 \
  -peers=broker-1:192.168.1.10:8080,broker-3:192.168.1.12:8080
```

#### 节点3

```bash
./bin/broker \
  -id=broker-3 \
  -address=192.168.1.12:8080 \
  -data-dir=/data/broker-3 \
  -peers=broker-1:192.168.1.10:8080,broker-2:192.168.1.11:8080
```

### 负载均衡配置

使用Nginx进行负载均衡：

```nginx
upstream task_queue_brokers {
    server 192.168.1.10:8080;
    server 192.168.1.11:8080;
    server 192.168.1.12:8080;
}

server {
    listen 80;
    server_name taskqueue.example.com;
    
    location / {
        grpc_pass grpc://task_queue_brokers;
    }
}
```

## 监控和调试

### 启用详细日志

```bash
./bin/broker -log-level=debug
./bin/demo_worker -log-level=debug
```

### 任务统计

```go
// 获取任务统计
stats, err := client.GetTaskStats()
if err != nil {
    log.Fatal(err)
}

fmt.Printf("总任务数: %d\n", stats.TotalTasks)
fmt.Printf("完成任务数: %d\n", stats.CompletedTasks)
fmt.Printf("失败任务数: %d\n", stats.FailedTasks)
fmt.Printf("平均执行时间: %v\n", stats.AvgExecutionTime)
```

### 健康检查

```go
// 检查Broker健康状态
healthy, err := client.Ping()
if err != nil {
    log.Printf("Broker不可用: %v", err)
} else if healthy {
    fmt.Println("Broker运行正常")
}
```

### 监控Worker状态

```bash
# 查看Worker日志
tail -f /var/log/worker.log

# 检查Worker进程
ps aux | grep demo_worker
```

## 性能调优

### Broker调优

1. **增加并发处理能力**
   ```yaml
   max_concurrent_tasks: 100
   worker_pool_size: 50
   ```

2. **优化数据库连接**
   ```yaml
   storage:
     max_connections: 20
     connection_timeout: 30s
   ```

3. **调整心跳间隔**
   ```yaml
   heartbeat_interval: 3s
   worker_timeout: 15s
   ```

### Worker调优

1. **增加并发任务数**
   ```yaml
   max_concurrent_tasks: 10
   ```

2. **优化任务超时**
   ```yaml
   task_timeout: 600s
   ```

3. **调整重试策略**
   ```yaml
   max_retries: 5
   retry_backoff: "exponential"
   initial_retry_delay: 1s
   max_retry_delay: 60s
   ```

### 客户端调优

1. **使用连接池**
   ```go
   config := &client.ClientConfig{
       BrokerAddress: "localhost:8080",
       MaxConnections: 10,
       ConnectionTimeout: 30 * time.Second,
   }
   ```

2. **批量提交任务**
   ```go
   // 批量提交减少网络开销
   tasks := make([]client.TaskRequest, 100)
   // ... 填充任务
   results, err := client.BatchSubmitTasks(tasks)
   ```

## 故障排除

### 常见问题

#### 1. Broker无法启动

**症状**: Broker启动失败，提示端口被占用

**解决方案**:
```bash
# 检查端口占用
lsof -i :8080

# 杀死占用进程
kill -9 <PID>

# 或使用其他端口
./bin/broker -address=localhost:8081
```

#### 2. Worker连接失败

**症状**: Worker无法连接到Broker

**解决方案**:
1. 检查Broker是否运行
2. 检查网络连接
3. 验证地址配置

```bash
# 测试连接
telnet localhost 8080

# 检查防火墙
sudo ufw status
```

#### 3. 任务执行超时

**症状**: 任务长时间处于运行状态

**解决方案**:
1. 增加任务超时时间
2. 检查Worker负载
3. 优化任务处理逻辑

```go
// 增加超时时间
task, err := client.SubmitTaskWithOptions("long_task", payload, &client.SubmitOptions{
    Timeout: 600 * time.Second,
})
```

#### 4. 内存使用过高

**症状**: 系统内存使用持续增长

**解决方案**:
1. 检查任务队列积压
2. 增加Worker数量
3. 优化任务处理逻辑
4. 调整垃圾回收参数

```bash
# 设置Go垃圾回收参数
export GOGC=50
./bin/broker
```

### 日志分析

#### 启用结构化日志

```go
import "github.com/sirupsen/logrus"

logger := logrus.New()
logger.SetFormatter(&logrus.JSONFormatter{})
logger.SetLevel(logrus.DebugLevel)
```

#### 常用日志查询

```bash
# 查找错误日志
grep "ERROR" /var/log/broker.log

# 查找特定任务
grep "task_id:abc123" /var/log/worker.log

# 统计任务类型
grep "task_type" /var/log/broker.log | awk '{print $3}' | sort | uniq -c
```

### 性能分析

#### 使用pprof

```go
import _ "net/http/pprof"

go func() {
    log.Println(http.ListenAndServe("localhost:6060", nil))
}()
```

访问性能分析页面:
- CPU分析: http://localhost:6060/debug/pprof/profile
- 内存分析: http://localhost:6060/debug/pprof/heap
- Goroutine分析: http://localhost:6060/debug/pprof/goroutine

#### 监控指标

建议监控以下指标:
- 任务提交率
- 任务完成率
- 任务失败率
- 平均执行时间
- 队列长度
- Worker利用率
- 内存使用量
- CPU使用率

## 最佳实践

1. **任务设计**
   - 保持任务幂等性
   - 避免长时间运行的任务
   - 合理设置超时时间
   - 实现优雅的错误处理

2. **部署策略**
   - 使用容器化部署
   - 实现健康检查
   - 配置自动重启
   - 监控系统状态

3. **安全考虑**
   - 使用TLS加密通信
   - 实现身份认证
   - 限制网络访问
   - 定期更新依赖

4. **数据备份**
   - 定期备份数据库
   - 实现数据恢复流程
   - 测试备份有效性

通过遵循本指南，您应该能够成功部署和使用分布式任务队列系统。如有问题，请参考故障排除部分或联系技术支持。