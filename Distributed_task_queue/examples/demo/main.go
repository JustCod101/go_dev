package main

import (
	"fmt"
	"log"
	"time"

	"distributed-task-queue/internal/client"
)

func main() {
	// 连接到 Broker
	config := &client.ClientConfig{
		BrokerAddress: "localhost:8080",
		Timeout:       30 * time.Second,
		RetryCount:    3,
	}
	c, err := client.NewClient(config)
	if err != nil {
		log.Fatalf("Failed to connect to broker: %v", err)
	}
	defer c.Close()

	fmt.Println("=== 分布式任务队列示例演示 ===")
	fmt.Println()

	// 示例1: 邮件发送任务
	fmt.Println("1. 提交邮件发送任务...")
	emailPayload := map[string]interface{}{
		"to":      "user@example.com",
		"subject": "欢迎使用分布式任务队列",
		"body":    "这是一封测试邮件，演示分布式任务队列的邮件发送功能。",
	}

	emailTask, err := c.SubmitTask("send_email", emailPayload)
	if err != nil {
		log.Printf("Failed to submit email task: %v", err)
	} else {
		fmt.Printf("邮件任务已提交，任务ID: %s\n", emailTask.ID)
	}

	// 示例2: 报表生成任务
	fmt.Println("\n2. 提交报表生成任务...")
	reportPayload := map[string]interface{}{
		"type":       "sales",
		"start_date": "2024-01-01",
		"end_date":   "2024-01-31",
		"format":     "pdf",
	}

	reportTask, err := c.SubmitTask("generate_report", reportPayload)
	if err != nil {
		log.Printf("Failed to submit report task: %v", err)
	} else {
		fmt.Printf("报表任务已提交，任务ID: %s\n", reportTask.ID)
	}

	// 示例3: 计算任务
	fmt.Println("\n3. 提交计算任务...")
	calcPayload := map[string]interface{}{
		"operation": "multiply",
		"a":         123.45,
		"b":         67.89,
	}

	calcTask, err := c.SubmitTask("calculation", calcPayload)
	if err != nil {
		log.Printf("Failed to submit calculation task: %v", err)
	} else {
		fmt.Printf("计算任务已提交，任务ID: %s\n", calcTask.ID)
	}

	// 示例4: 图像处理任务
	fmt.Println("\n4. 提交图像处理任务...")
	imagePayload := map[string]interface{}{
		"image_path": "/uploads/photo.jpg",
		"operation":  "resize",
		"width":      800,
		"height":     600,
	}

	imageTask, err := c.SubmitTask("image_processing", imagePayload)
	if err != nil {
		log.Printf("Failed to submit image processing task: %v", err)
	} else {
		fmt.Printf("图像处理任务已提交，任务ID: %s\n", imageTask.ID)
	}

	// 示例5: 测试幂等性 - 重复提交相同任务
	fmt.Println("\n5. 测试幂等性 - 重复提交相同的邮件任务...")
	duplicateEmailPayload := map[string]interface{}{
		"to":      "user@example.com",
		"subject": "欢迎使用分布式任务队列",
		"body":    "这是一封测试邮件，演示分布式任务队列的邮件发送功能。",
	}

	duplicateTask, err := c.SubmitTask("send_email", duplicateEmailPayload)
	if err != nil {
		log.Printf("Failed to submit duplicate email task: %v", err)
	} else {
		fmt.Printf("重复邮件任务返回ID: %s\n", duplicateTask.ID)
		if emailTask != nil && emailTask.ID == duplicateTask.ID {
			fmt.Println("✓ 幂等性验证成功！重复任务返回了相同的任务ID")
		} else {
			fmt.Println("✗ 幂等性验证失败！重复任务返回了不同的任务ID")
		}
	}

	// 等待一段时间，然后查询任务状态
	fmt.Println("\n6. 等待任务执行并查询状态...")
	time.Sleep(3 * time.Second)

	// 查询所有提交的任务状态
	taskIDs := []string{}
	if emailTask != nil {
		taskIDs = append(taskIDs, emailTask.ID)
	}
	if reportTask != nil {
		taskIDs = append(taskIDs, reportTask.ID)
	}
	if calcTask != nil {
		taskIDs = append(taskIDs, calcTask.ID)
	}
	if imageTask != nil {
		taskIDs = append(taskIDs, imageTask.ID)
	}

	for i, taskID := range taskIDs {
		task, err := c.QueryTask(taskID)
		if err != nil {
			log.Printf("Failed to query task %s: %v", taskID, err)
			continue
		}

		if task != nil {
			fmt.Printf("\n任务 %d 状态:\n", i+1)
			fmt.Printf("  ID: %s\n", task.ID)
			fmt.Printf("  类型: %s\n", task.Type)
			fmt.Printf("  状态: %s\n", task.Status.String())
			fmt.Printf("  创建时间: %s\n", task.CreatedAt.Format("2006-01-02 15:04:05"))
			if task.StartedAt != nil {
				fmt.Printf("  开始时间: %s\n", task.StartedAt.Format("2006-01-02 15:04:05"))
			}
			if task.CompletedAt != nil {
				fmt.Printf("  完成时间: %s\n", task.CompletedAt.Format("2006-01-02 15:04:05"))
			}
			if task.WorkerID != "" {
				fmt.Printf("  处理Worker: %s\n", task.WorkerID)
			}
			if task.Error != "" {
				fmt.Printf("  错误信息: %s\n", task.Error)
			}
			if task.Result != nil {
				fmt.Printf("  执行结果: %v\n", task.Result)
			}
		}
	}

	fmt.Println("\n=== 演示完成 ===")
	fmt.Println("提示：")
	fmt.Println("1. 确保 Broker 服务正在运行 (go run cmd/broker/main.go)")
	fmt.Println("2. 确保至少有一个 Worker 正在运行 (go run cmd/worker/main.go)")
	fmt.Println("3. Worker 需要注册支持的任务类型才能处理相应任务")
}