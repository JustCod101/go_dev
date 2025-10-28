# Mini-GFS (Google File System)

一个使用 Go 语言实现的 Google File System 核心概念模型，涵盖 MIT 6.824 分布式系统课程的关键知识点。

## 核心特性

- **中心化元数据管理**: Master 节点管理文件元数据和目录树
- **数据/元数据分离**: Client 直接与 Chunkserver 进行数据传输
- **RPC 通信**: 基于 gRPC 的分布式通信
- **容错与复制**: 多副本机制和故障恢复
- **并发控制**: 租约(Lease)机制管理并发写入
- **高可用性**: 基于 Raft 算法的 Master 高可用

## 项目结构

```
mini-gfs/
├── cmd/                    # 可执行程序入口
│   ├── master/            # Master 节点启动程序
│   ├── chunkserver/       # Chunkserver 节点启动程序
│   └── client/            # Client 测试程序
├── internal/              # 内部包
│   ├── master/            # Master 节点实现
│   ├── chunkserver/       # Chunkserver 节点实现
│   ├── client/            # Client 实现
│   ├── common/            # 公共数据结构和常量
│   └── raft/              # Raft 算法实现
├── proto/                 # Protocol Buffers 定义
├── pkg/                   # 公共库
└── test/                  # 测试文件
```

## 快速开始

1. 启动 Master 节点:
```bash
go run cmd/master/main.go
```

2. 启动 Chunkserver 节点:
```bash
go run cmd/chunkserver/main.go -addr :8001 -master localhost:8000
```

3. 运行 Client 测试:
```bash
go run cmd/client/main.go
```

## 6.824 知识点覆盖

- **Lab 1 (RPC)**: gRPC 通信框架
- **Lab 3 (Raft)**: Master 高可用性
- **分布式存储**: Chunk 分片和副本管理
- **容错机制**: 心跳检测和故障恢复
- **并发控制**: 租约机制