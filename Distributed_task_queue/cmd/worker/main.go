package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"distributed-task-queue/examples"
	"distributed-task-queue/pkg/worker"
)

func main() {
	// 命令行参数
	workerID := flag.String("id", "worker-1", "Worker ID")
	brokerAddr := flag.String("broker", "localhost:8080", "Broker address")
	types := flag.String("types", "email,report,calculation,image", "Supported task types (comma-separated)")
	flag.Parse()

	// 解析支持的任务类型
	supportedTypes := strings.Split(*types, ",")
	for i, t := range supportedTypes {
		supportedTypes[i] = strings.TrimSpace(t)
	}

	// 创建Worker配置
	config := &worker.WorkerConfig{
		ID:             *workerID,
		Address:        "", // Worker不需要监听地址
		BrokerAddress:  *brokerAddr,
		SupportedTypes: supportedTypes,
	}

	// 创建Worker实例
	w := worker.NewWorker(config)

	// 注册任务处理器
	w.RegisterHandler(&examples.EmailHandler{})
	w.RegisterHandler(&examples.ReportHandler{})
	w.RegisterHandler(&examples.CalculationHandler{})
	w.RegisterHandler(&examples.ImageProcessingHandler{})

	// 打印启动信息
	printStartupInfo(*workerID, *brokerAddr, supportedTypes)

	// 启动Worker
	if err := w.Start(); err != nil {
		log.Fatalf("Failed to start worker: %v", err)
	}

	// 等待中断信号
	c := make(chan os.Signal, 1)
	signal.Notify(c, os.Interrupt, syscall.SIGTERM)
	<-c

	log.Println("Shutting down...")

	// 优雅关闭
	w.Stop()

	log.Println("Worker stopped gracefully")
}

func printStartupInfo(workerID, brokerAddr string, supportedTypes []string) {
	fmt.Println(strings.Repeat("=", 60))
	fmt.Printf("🔧 Distributed Task Queue Worker Started\n")
	fmt.Println(strings.Repeat("=", 60))
	fmt.Printf("Worker ID:       %s\n", workerID)
	fmt.Printf("Broker Address:  %s\n", brokerAddr)
	fmt.Printf("Supported Types: %s\n", strings.Join(supportedTypes, ", "))
	fmt.Printf("Time:            %s\n", time.Now().Format("2006-01-02 15:04:05"))
	fmt.Println(strings.Repeat("=", 60))
	fmt.Println("📋 Registered handlers:")
	for _, taskType := range supportedTypes {
		fmt.Printf("  - %s\n", taskType)
	}
	fmt.Println(strings.Repeat("=", 60))
	fmt.Println("Press Ctrl+C to stop")
	fmt.Println()
}