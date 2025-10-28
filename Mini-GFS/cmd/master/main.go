package main

import (
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"

	"mini-gfs/internal/common"
	"mini-gfs/internal/master"
)

func main() {
	var port = flag.Int("port", common.MasterPort, "Master server port")
	var replicationFactor = flag.Int("replication", common.DefaultReplicationFactor, "Replication factor")
	flag.Parse()

	// 创建配置
	config := &master.MasterConfig{
		Port:              *port,
		ReplicationFactor: *replicationFactor,
		HeartbeatInterval: common.HeartbeatInterval,
		LeaseTimeout:      common.LeaseTimeout,
	}

	// 创建 Master 实例
	m := master.NewMaster(config)

	// 设置信号处理
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	// 启动服务器
	go func() {
		if err := m.Start(); err != nil {
			log.Fatalf("Failed to start master server: %v", err)
		}
	}()

	// 等待信号
	<-sigChan
	log.Println("Shutting down master server...")
	m.Stop()
}