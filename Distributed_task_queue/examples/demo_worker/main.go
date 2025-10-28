package main

import (
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	"distributed-task-queue/examples"
	"distributed-task-queue/pkg/worker"
)

func main() {
	fmt.Println("=== 分布式任务队列 Demo Worker ===")
	
	// 创建Worker配置
	config := &worker.WorkerConfig{
		ID:            "demo-worker-1",
		Address:       "localhost:8081",
		BrokerAddress: "localhost:8080",
		SupportedTypes: []string{"send_email", "generate_report", "calculate", "process_image"},
	}

	// 创建Worker实例
	w := worker.NewWorker(config)

	// 注册任务处理器
	fmt.Println("注册任务处理器...")
	
	// 邮件发送处理器
	emailHandler := &examples.EmailHandler{}
	w.RegisterHandler(emailHandler)
	fmt.Printf("✓ 注册邮件处理器: %s\n", emailHandler.GetType())

	// 报表生成处理器
	reportHandler := &examples.ReportHandler{}
	w.RegisterHandler(reportHandler)
	fmt.Printf("✓ 注册报表处理器: %s\n", reportHandler.GetType())

	// 计算处理器
	calcHandler := &examples.CalculationHandler{}
	w.RegisterHandler(calcHandler)
	fmt.Printf("✓ 注册计算处理器: %s\n", calcHandler.GetType())

	// 图像处理器
	imageHandler := &examples.ImageProcessingHandler{}
	w.RegisterHandler(imageHandler)
	fmt.Printf("✓ 注册图像处理器: %s\n", imageHandler.GetType())

	// 启动Worker
	fmt.Println("\n启动Worker...")
	if err := w.Start(); err != nil {
		log.Fatalf("Failed to start worker: %v", err)
	}

	fmt.Printf("Worker %s 已启动，等待任务...\n", config.ID)
	fmt.Println("支持的任务类型:")
	fmt.Println("  - send_email: 邮件发送")
	fmt.Println("  - generate_report: 报表生成")
	fmt.Println("  - calculation: 数学计算")
	fmt.Println("  - image_processing: 图像处理")
	fmt.Println()
	fmt.Println("按 Ctrl+C 停止Worker")

	// 等待中断信号
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	// 阻塞等待信号
	<-sigChan

	fmt.Println("\n正在停止Worker...")
	w.Stop()

	fmt.Println("Worker已停止")
}