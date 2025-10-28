package main

import (
	"flag"
	"fmt"
	"log"
	"mini-gfs/internal/chunkserver"
	"mini-gfs/internal/common"
	"os"
	"os/signal"
	"syscall"
)

func main() {
	var (
		id         = flag.String("id", "", "Chunkserver ID (required)")
		address    = flag.String("address", "localhost", "Chunkserver address")
		port       = flag.Int("port", common.ChunkserverBasePort, "Chunkserver port")
		masterAddr = flag.String("master", "localhost:8000", "Master server address")
		dataDir    = flag.String("data", "./data", "Data directory")
	)
	flag.Parse()

	if *id == "" {
		// 如果没有指定 ID，使用地址和端口生成
		*id = fmt.Sprintf("%s:%d", *address, *port)
	}

	// 创建 Chunkserver 实例
	cs := chunkserver.NewChunkserver(*id, *address, *port, *masterAddr, *dataDir)

	// 设置信号处理
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	// 启动服务器
	go func() {
		if err := cs.Start(); err != nil {
			log.Fatalf("Failed to start chunkserver: %v", err)
		}
	}()

	// 等待信号
	<-sigChan
	log.Println("Shutting down chunkserver...")
	cs.Stop()
}