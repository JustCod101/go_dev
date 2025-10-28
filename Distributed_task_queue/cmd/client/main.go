package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"time"

	"distributed-task-queue/internal/client"
)

func main() {
	// 命令行参数
	brokerAddr := flag.String("broker", "localhost:8080", "Broker address")
	taskType := flag.String("type", "email", "Task type")
	payload := flag.String("payload", "", "Task payload (JSON)")
	wait := flag.Bool("wait", false, "Wait for task completion")
	flag.Parse()

	// 创建客户端
	c, err := client.NewClient(&client.ClientConfig{
		BrokerAddress: *brokerAddr,
	})
	if err != nil {
		log.Fatalf("Failed to create client: %v", err)
	}
	defer c.Close()

	// 准备任务负载
	var taskPayload map[string]interface{}
	if *payload != "" {
		if err := json.Unmarshal([]byte(*payload), &taskPayload); err != nil {
			log.Fatalf("Invalid payload JSON: %v", err)
		}
	} else {
		// 默认负载示例
		switch *taskType {
		case "email":
			taskPayload = map[string]interface{}{
				"to":      "user@example.com",
				"subject": "Test Email",
				"body":    "This is a test email from the distributed task queue.",
			}
		case "report":
			taskPayload = map[string]interface{}{
				"type":       "sales",
				"start_date": "2024-01-01",
				"end_date":   "2024-01-31",
			}
		case "calculation":
			taskPayload = map[string]interface{}{
				"operation": "fibonacci",
				"number":    20,
			}
		case "image":
			taskPayload = map[string]interface{}{
				"url":    "https://example.com/image.jpg",
				"width":  800,
				"height": 600,
			}
		default:
			taskPayload = map[string]interface{}{
				"message": "Hello from distributed task queue!",
			}
		}
	}

	fmt.Printf("🚀 Submitting task...\n")
	fmt.Printf("Type: %s\n", *taskType)
	fmt.Printf("Payload: %+v\n", taskPayload)
	fmt.Println()

	// 提交任务
	submittedTask, err := c.SubmitTask(*taskType, taskPayload)
	if err != nil {
		log.Fatalf("Failed to submit task: %v", err)
	}

	fmt.Printf("✅ Task submitted successfully!\n")
	fmt.Printf("Task ID: %s\n", submittedTask.ID)
	fmt.Println()

	if *wait {
		fmt.Printf("⏳ Waiting for task completion...\n")
		
		// 等待任务完成
		result, err := c.WaitForTask(submittedTask.ID, 60*time.Second)
		if err != nil {
			log.Fatalf("Failed to wait for task: %v", err)
		}

		fmt.Printf("🎉 Task completed!\n")
		fmt.Printf("Status: %s\n", result.Status)
		if result.Result != "" {
			fmt.Printf("Result: %s\n", result.Result)
		}
		if result.Error != "" {
			fmt.Printf("Error: %s\n", result.Error)
		}
		if result.CompletedAt != nil && result.StartedAt != nil {
			fmt.Printf("Duration: %v\n", result.CompletedAt.Sub(*result.StartedAt))
		}
	} else {
		fmt.Printf("💡 Use --wait flag to wait for completion\n")
		fmt.Printf("💡 Or query task status with: go run cmd/client/main.go -broker %s -query %s\n", *brokerAddr, submittedTask.ID)
	}
}