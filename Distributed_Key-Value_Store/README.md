# Distributed Key-Value Store

一个用Go语言实现的分布式键值存储系统，具有以下特性：

- **Raft共识算法**：确保强一致性
- **一致性哈希**：数据均匀分布
- **Gossip协议**：节点发现和元数据同步
- **HTTP API**：客户端交互接口
- **可配置的复制和分片**：灵活的数据管理

## 系统架构

系统由以下核心组件组成：

### 1. Raft共识模块 (`internal/raft/`)
- **选举机制** (`election.go`): 实现Leader选举
- **日志复制** (`replication.go`): 处理日志同步和心跳
- **持久化** (`persister.go`): 状态持久化存储
- **成员变更** (`membership.go`): 动态集群成员管理
- **网络传输** (`transport.go`): 节点间通信

### 2. 一致性哈希 (`internal/consistent/`)
- 虚拟节点支持，提高负载均衡
- 动态节点添加/删除
- 最小化数据迁移

### 3. Gossip协议 (`internal/gossip/`)
- 去中心化节点发现
- 集群元数据同步
- 故障检测和恢复

### 4. 分片管理 (`internal/shard/`)
- 数据分片和路由
- 副本管理
- 负载均衡

### 5. 键值存储 (`internal/kvstore/`)
- 内存存储引擎
- 快照和恢复
- 范围查询支持

### 6. 配置管理 (`internal/config/`)
- YAML配置文件支持
- 环境变量配置
- 配置验证

## 快速开始

### 环境要求

- Go 1.19 或更高版本
- Make (可选，用于使用Makefile)

### 安装依赖

```bash
make deps
```

### 构建项目

```bash
# 构建所有组件
make build

# 或者单独构建
make server  # 构建服务器
make client  # 构建客户端
```

### 运行单节点

```bash
# 启动单个节点
make run-server

# 或者手动启动
./bin/server --node-id=node1 --address=localhost:8001 --http-port=9001
```

### 运行集群

```bash
# 启动3节点集群
make run-cluster

# 停止集群
make stop-cluster
```

### 使用客户端

```bash
# 启动客户端
make run-client

# 或者手动启动
./bin/client --server=localhost:9001
```

## API文档

### 键值操作

| 方法 | 路径 | 描述 | 示例 |
|------|------|------|------|
| GET | `/kv/{key}` | 获取键的值 | `curl http://localhost:9001/kv/mykey` |
| PUT | `/kv/{key}` | 设置键的值 | `curl -X PUT -d "value" http://localhost:9001/kv/mykey` |
| DELETE | `/kv/{key}` | 删除键 | `curl -X DELETE http://localhost:9001/kv/mykey` |

### 集群管理

| 方法 | 路径 | 描述 |
|------|------|------|
| GET | `/nodes` | 获取所有节点信息 |
| GET | `/metadata` | 获取集群元数据 |
| GET | `/shards` | 获取分片信息 |
| GET | `/health` | 健康检查 |

### Raft操作

| 方法 | 路径 | 描述 |
|------|------|------|
| POST | `/raft/vote` | 投票请求 |
| POST | `/raft/append` | 日志追加 |

### Gossip协议

| 方法 | 路径 | 描述 |
|------|------|------|
| POST | `/gossip` | Gossip消息处理 |

## 配置

系统支持多种配置方式：

### 1. 配置文件 (config.yaml)

```yaml
node:
  id: "node1"
  address: "localhost:8001"
  data_dir: "./data"

cluster:
  name: "kvstore-cluster"
  replication_factor: 3
  shard_count: 16

raft:
  election_timeout: "150ms"
  heartbeat_interval: "50ms"

# 更多配置选项见 config.yaml
```

### 2. 命令行参数

```bash
./bin/server \
  --node-id=node1 \
  --address=localhost:8001 \
  --http-port=9001 \
  --config=config.yaml
```

### 3. 环境变量

```bash
export KVSTORE_NODE_ID=node1
export KVSTORE_NODE_ADDRESS=localhost:8001
export KVSTORE_HTTP_PORT=9001
```

## 测试

### 运行所有测试

```bash
make test
```

### 运行特定测试

```bash
# 单元测试
make test-unit

# 集成测试
make test-integration

# 性能测试
make benchmark
```

### 测试覆盖

```bash
go test -cover ./...
```

## 开发

### 代码格式化

```bash
make fmt
```

### 代码检查

```bash
make check  # 运行 fmt, vet, lint
```

### 安装开发工具

```bash
make install-tools
```

## 部署

### Docker部署

```dockerfile
FROM golang:1.19-alpine AS builder
WORKDIR /app
COPY . .
RUN make build

FROM alpine:latest
RUN apk --no-cache add ca-certificates
WORKDIR /root/
COPY --from=builder /app/bin/server .
EXPOSE 8001 9001
CMD ["./server"]
```

### Kubernetes部署

```yaml
apiVersion: apps/v1
kind: StatefulSet
metadata:
  name: kvstore
spec:
  serviceName: kvstore
  replicas: 3
  selector:
    matchLabels:
      app: kvstore
  template:
    metadata:
      labels:
        app: kvstore
    spec:
      containers:
      - name: kvstore
        image: kvstore:latest
        ports:
        - containerPort: 8001
        - containerPort: 9001
```

## 性能特性

- **高可用性**: 支持节点故障自动恢复
- **强一致性**: 通过Raft算法保证数据一致性
- **水平扩展**: 支持动态添加/删除节点
- **负载均衡**: 一致性哈希确保数据均匀分布
- **低延迟**: 优化的网络通信和存储引擎

## 监控和日志

### 日志配置

```yaml
logging:
  level: "info"
  format: "json"
  file: "./logs/kvstore.log"
```

### 指标监控

系统提供以下监控指标：
- 请求延迟
- 吞吐量
- 错误率
- 集群健康状态
- Raft状态

## 故障排除

### 常见问题

1. **节点无法加入集群**
   - 检查网络连接
   - 验证种子节点配置
   - 查看日志文件

2. **数据不一致**
   - 检查Raft日志
   - 验证复制因子配置
   - 重启受影响的节点

3. **性能问题**
   - 调整批处理大小
   - 优化网络配置
   - 增加节点数量

### 日志分析

```bash
# 查看错误日志
grep "ERROR" logs/kvstore.log

# 查看Raft状态变化
grep "raft" logs/kvstore.log | grep "state"
```

## 贡献

欢迎贡献代码！请遵循以下步骤：

1. Fork项目
2. 创建特性分支
3. 提交更改
4. 推送到分支
5. 创建Pull Request

## 许可证

MIT License

## 联系方式

如有问题或建议，请创建Issue或联系维护者。