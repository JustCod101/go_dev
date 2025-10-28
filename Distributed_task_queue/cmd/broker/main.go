package main

import (
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"google.golang.org/grpc"

	"distributed-task-queue/internal/broker"
	"distributed-task-queue/pkg/raft"
	"distributed-task-queue/pkg/rpc"
	"distributed-task-queue/pkg/storage"
)

func main() {
	// 命令行参数
	nodeID := flag.String("id", "broker-1", "Broker node ID")
	addr := flag.String("addr", ":8080", "Broker gRPC address")
	raftAddr := flag.String("raft-addr", ":9090", "Raft communication address")
	dataDir := flag.String("data-dir", "./data", "Data directory")
	_ = flag.Bool("bootstrap", false, "Bootstrap mode (first node)")
	peers := flag.String("peers", "", "Comma-separated list of peer addresses")
	flag.Parse()

	// 解析peer地址
	var peerAddrs []string
	if *peers != "" {
		peerAddrs = strings.Split(*peers, ",")
	}

	// 创建数据目录
	if err := os.MkdirAll(*dataDir, 0755); err != nil {
		log.Fatalf("Failed to create data directory: %v", err)
	}

	// 创建持久化存储
	persister := storage.NewFilePersister(*dataDir, *nodeID)

	// 创建应用通道
	applyCh := make(chan raft.LogEntry, 100)

	// 创建peers映射（暂时为空，实际应用中需要实现RaftPeer接口）
	raftPeers := make(map[string]raft.RaftPeer)

	// 创建Raft节点
	raftNode := raft.NewRaftNode(*nodeID, raftPeers, persister, applyCh)

	// 创建Broker配置
	config := &broker.BrokerConfig{
		ID:      *nodeID,
		Address: *addr,
		DataDir: *dataDir,
		Peers:   make(map[string]string), // 暂时为空
	}

	// 创建Broker实例
	b := broker.NewBroker(config)
	
	// 启动Raft节点
	raftNode.Start()

	// 创建gRPC服务器
	lis, err := net.Listen("tcp", *addr)
	if err != nil {
		log.Fatalf("Failed to listen: %v", err)
	}

	s := grpc.NewServer()
	rpc.RegisterBrokerServiceServer(s, b)

	// 启动服务器
	go func() {
		log.Printf("Broker listening on %s", *addr)
		if err := s.Serve(lis); err != nil {
			log.Fatalf("Failed to serve: %v", err)
		}
	}()

	// 启动Broker
	go b.Start()

	// 打印启动信息
	printStartupInfo(*nodeID, *addr, *raftAddr, peerAddrs)

	// 等待中断信号
	c := make(chan os.Signal, 1)
	signal.Notify(c, os.Interrupt, syscall.SIGTERM)
	<-c

	log.Println("Shutting down...")

	// 优雅关闭
	s.GracefulStop()
	b.Stop()
	raftNode.Stop()

	log.Println("Broker stopped gracefully")
}

func printStartupInfo(nodeID, addr, raftAddr string, peers []string) {
	fmt.Println(strings.Repeat("=", 60))
	fmt.Printf("🚀 Distributed Task Queue Broker Started\n")
	fmt.Println(strings.Repeat("=", 60))
	fmt.Printf("Node ID:      %s\n", nodeID)
	fmt.Printf("Broker Addr:  %s\n", addr)
	fmt.Printf("Raft Addr:    %s\n", raftAddr)
	fmt.Printf("Peers:        %s\n", strings.Join(peers, ", "))
	if len(peers) == 0 {
		fmt.Printf("Peers:        (none - bootstrap mode)\n")
	}
	fmt.Printf("Time:         %s\n", time.Now().Format("2006-01-02 15:04:05"))
	fmt.Println(strings.Repeat("=", 60))
	fmt.Println("📋 Available endpoints:")
	fmt.Printf("  - Submit Task:  grpc://%s/SubmitTask\n", addr)
	fmt.Printf("  - Query Task:   grpc://%s/QueryTask\n", addr)
	fmt.Println(strings.Repeat("=", 60))
	fmt.Println("Press Ctrl+C to stop")
	fmt.Println()
}