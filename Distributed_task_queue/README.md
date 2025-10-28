# 分布式任务队列系统

一个基于Go语言实现的高性能分布式任务队列系统，支持任务调度、负载均衡、故障恢复和幂等性保证。

## 特性

- **分布式架构**: 基于Raft共识算法实现的分布式Broker集群
- **任务调度**: 支持优先级、延迟执行、重试机制
- **负载均衡**: 智能任务分配和Worker负载均衡
- **故障恢复**: 自动故障检测和任务重新调度
- **幂等性保证**: 基于任务哈希的幂等性检查
- **持久化存储**: SQLite数据库持久化任务和状态
- **gRPC通信**: 高性能的gRPC通信协议
- **监控统计**: 详细的任务执行统计和错误监控

## 系统架构

```
┌─────────────┐    ┌─────────────┐    ┌─────────────┐
│   Client    │    │   Client    │    │   Client    │
└─────┬───────┘    └─────┬───────┘    └─────┬───────┘
      │                  │                  │
      └──────────────────┼──────────────────┘
                         │
                ┌────────▼────────┐
                │  Broker Cluster │
                │   (Raft Based)  │
                └────────┬────────┘
                         │
      ┌──────────────────┼──────────────────┐
      │                  │                  │
┌─────▼───────┐    ┌─────▼───────┐    ┌─────▼───────┐
│   Worker    │    │   Worker    │    │   Worker    │
└─────────────┘    └─────────────┘    └─────────────┘
```

## 快速开始

### 1. 启动Broker

```bash
# 启动单节点Broker
go run cmd/broker/main.go

# 或者启动集群模式
go run cmd/broker/main.go -id=broker1 -address=localhost:8080 -peers=broker2:localhost:8081,broker3:localhost:8082
```

### 2. 启动Worker

```bash
# 启动示例Worker
go run examples/demo_worker/main.go
```

### 3. 提交任务

```bash
# 运行示例客户端
go run examples/demo/main.go
```

## 使用示例

### 客户端提交任务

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
    
    // 连接到Broker
    if err := c.Connect(); err != nil {
        log.Fatal(err)
    }
    defer c.Close()
    
    // 提交邮件发送任务
    task, err := c.SubmitTask("send_email", map[string]interface{}{
        "to":      "user@example.com",
        "subject": "Hello",
        "body":    "Hello World!",
    })
    if err != nil {
        log.Fatal(err)
    }
    
    fmt.Printf("任务已提交: %s\n", task.ID)
    
    // 等待任务完成
    result, err := c.WaitForTask(context.Background(), task.ID)
    if err != nil {
        log.Fatal(err)
    }
    
    fmt.Printf("任务完成: %+v\n", result)
}
```

### 自定义任务处理器

```go
package main

import (
    "context"
    "fmt"
    
    "distributed-task-queue/pkg/task"
)

// 自定义任务处理器
type CustomHandler struct{}

func (h *CustomHandler) GetType() string {
    return "custom_task"
}

func (h *CustomHandler) Handle(ctx context.Context, t *task.Task) *task.TaskResult {
    // 处理任务逻辑
    fmt.Printf("处理自定义任务: %+v\n", t.Payload)
    
    // 模拟处理时间
    time.Sleep(2 * time.Second)
    
    return &task.TaskResult{
        TaskID:   t.ID,
        Success:  true,
        Result:   map[string]interface{}{"status": "completed"},
        WorkerID: "worker-1",
        Duration: 2 * time.Second,
    }
}

func main() {
    // 创建Worker并注册处理器
    config := &worker.WorkerConfig{
        ID:            "custom-worker",
        Address:       "localhost:8082",
        BrokerAddress: "localhost:8080",
        SupportedTypes: []string{"custom_task"},
    }
    
    w := worker.NewWorker(config)
    w.RegisterHandler(&CustomHandler{})
    
    if err := w.Start(); err != nil {
        log.Fatal(err)
    }
    
    // 等待信号
    // ...
}
```

## 内置任务类型

系统提供了以下内置任务处理器：

### 1. 邮件发送 (send_email)

```go
payload := map[string]interface{}{
    "to":      "user@example.com",
    "subject": "邮件主题",
    "body":    "邮件内容",
}
```

### 2. 报表生成 (generate_report)

```go
payload := map[string]interface{}{
    "type":       "sales",
    "start_date": "2024-01-01",
    "end_date":   "2024-01-31",
    "format":     "pdf",
}
```

### 3. 数值计算 (calculate)

```go
payload := map[string]interface{}{
    "operation": "fibonacci",
    "n":         30,
}
```

### 4. 图像处理 (process_image)

```go
payload := map[string]interface{}{
    "image_url": "https://example.com/image.jpg",
    "operations": []string{"resize", "compress"},
    "width":     800,
    "height":    600,
}
```

## 配置说明

### Broker配置

```go
type BrokerConfig struct {
    ID      string            // Broker节点ID
    Address string            // 监听地址
    DataDir string            // 数据目录
    Peers   map[string]string // 集群节点
}
```

### Worker配置

```go
type WorkerConfig struct {
    ID             string   // Worker ID
    Address        string   // Worker地址
    BrokerAddress  string   // Broker地址
    SupportedTypes []string // 支持的任务类型
}
```

### 客户端配置

```go
type ClientConfig struct {
    BrokerAddress string // Broker地址
}
```

## 监控和统计

系统提供了丰富的监控指标：

- 任务提交统计
- 任务执行统计
- 错误统计
- Worker健康状态
- 重试统计
- 性能指标

可以通过客户端API查询这些统计信息：

```go
stats, err := client.GetTaskStats()
if err != nil {
    log.Fatal(err)
}
fmt.Printf("任务统计: %+v\n", stats)
```

## 故障处理

### Worker故障

- 自动检测Worker心跳超时
- 重新调度正在执行的任务
- 支持任务重试机制

### Broker故障

- 基于Raft算法的Leader选举
- 自动故障转移
- 数据一致性保证

### 网络分区

- 支持网络分区容错
- 任务状态持久化
- 自动重连机制

## 性能优化

- 连接池管理
- 批量任务提交
- 异步任务处理
- 内存缓存优化
- 数据库索引优化

## 开发和测试

### 运行测试

```bash
# 运行所有测试
go test ./...

# 运行特定测试
go test ./pkg/broker -v

# 运行幂等性测试
go test ./tests -run TestIdempotency
```

### 构建

```bash
# 构建Broker
go build -o bin/broker cmd/broker/main.go

# 构建示例
go build -o bin/demo_client examples/demo/main.go
go build -o bin/demo_worker examples/demo_worker/main.go
```

## 许可证

MIT License

## 贡献

欢迎提交Issue和Pull Request来改进这个项目。

## 联系方式

如有问题或建议，请通过GitHub Issues联系我们。