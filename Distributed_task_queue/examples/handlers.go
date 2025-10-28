package examples

import (
	"fmt"
	"math/rand"
	"time"

	"distributed-task-queue/pkg/task"
)

// EmailHandler 邮件发送任务处理器
type EmailHandler struct{}

func (h *EmailHandler) GetType() string {
	return "send_email"
}

func (h *EmailHandler) Handle(t *task.Task) *task.TaskResult {
	startTime := time.Now()

	// 从payload中获取邮件信息
	to, ok := t.Payload["to"].(string)
	if !ok {
		return &task.TaskResult{
			TaskID:   t.ID,
			Success:  false,
			Error:    "missing 'to' field in payload",
			Duration: time.Since(startTime),
			WorkerID: t.WorkerID,
		}
	}

	subject, _ := t.Payload["subject"].(string)
	// body, _ := t.Payload["body"].(string)

	// 模拟邮件发送过程
	time.Sleep(time.Duration(rand.Intn(2000)) * time.Millisecond)

	// 模拟偶尔失败
	if rand.Float32() < 0.1 {
		return &task.TaskResult{
			TaskID:   t.ID,
			Success:  false,
			Error:    "SMTP server temporarily unavailable",
			Duration: time.Since(startTime),
			WorkerID: t.WorkerID,
		}
	}

	result := map[string]interface{}{
		"message_id": fmt.Sprintf("msg_%d", time.Now().Unix()),
		"to":         to,
		"subject":    subject,
		"sent_at":    time.Now().Format(time.RFC3339),
	}

	return &task.TaskResult{
		TaskID:   t.ID,
		Success:  true,
		Result:   result,
		Duration: time.Since(startTime),
		WorkerID: t.WorkerID,
	}
}

// ReportHandler 报表生成任务处理器
type ReportHandler struct{}

func (h *ReportHandler) GetType() string {
	return "generate_report"
}

func (h *ReportHandler) Handle(t *task.Task) *task.TaskResult {
	startTime := time.Now()

	// 从payload中获取报表信息
	reportType, ok := t.Payload["type"].(string)
	if !ok {
		return &task.TaskResult{
			TaskID:   t.ID,
			Success:  false,
			Error:    "missing 'type' field in payload",
			Duration: time.Since(startTime),
			WorkerID: t.WorkerID,
		}
	}

	startDate, _ := t.Payload["start_date"].(string)
	endDate, _ := t.Payload["end_date"].(string)

	// 模拟报表生成过程（较长时间）
	time.Sleep(time.Duration(3000+rand.Intn(5000)) * time.Millisecond)

	// 模拟偶尔失败
	if rand.Float32() < 0.05 {
		return &task.TaskResult{
			TaskID:   t.ID,
			Success:  false,
			Error:    "database connection timeout",
			Duration: time.Since(startTime),
			WorkerID: t.WorkerID,
		}
	}

	result := map[string]interface{}{
		"report_id":   fmt.Sprintf("report_%d", time.Now().Unix()),
		"type":        reportType,
		"start_date":  startDate,
		"end_date":    endDate,
		"file_path":   fmt.Sprintf("/reports/%s_%d.pdf", reportType, time.Now().Unix()),
		"generated_at": time.Now().Format(time.RFC3339),
		"records_processed": rand.Intn(10000) + 1000,
	}

	return &task.TaskResult{
		TaskID:   t.ID,
		Success:  true,
		Result:   result,
		Duration: time.Since(startTime),
		WorkerID: t.WorkerID,
	}
}

// CalculationHandler 计算任务处理器
type CalculationHandler struct{}

func (h *CalculationHandler) GetType() string {
	return "calculation"
}

func (h *CalculationHandler) Handle(t *task.Task) *task.TaskResult {
	startTime := time.Now()

	// 从payload中获取计算参数
	operation, ok := t.Payload["operation"].(string)
	if !ok {
		return &task.TaskResult{
			TaskID:   t.ID,
			Success:  false,
			Error:    "missing 'operation' field in payload",
			Duration: time.Since(startTime),
			WorkerID: t.WorkerID,
		}
	}

	a, aOk := t.Payload["a"].(float64)
	b, bOk := t.Payload["b"].(float64)

	if !aOk || !bOk {
		return &task.TaskResult{
			TaskID:   t.ID,
			Success:  false,
			Error:    "invalid numeric parameters",
			Duration: time.Since(startTime),
			WorkerID: t.WorkerID,
		}
	}

	// 模拟计算过程
	time.Sleep(time.Duration(rand.Intn(1000)) * time.Millisecond)

	var result float64

	switch operation {
	case "add":
		result = a + b
	case "subtract":
		result = a - b
	case "multiply":
		result = a * b
	case "divide":
		if b == 0 {
			return &task.TaskResult{
				TaskID:   t.ID,
				Success:  false,
				Error:    "division by zero",
				Duration: time.Since(startTime),
				WorkerID: t.WorkerID,
			}
		}
		result = a / b
	default:
		return &task.TaskResult{
			TaskID:   t.ID,
			Success:  false,
			Error:    fmt.Sprintf("unsupported operation: %s", operation),
			Duration: time.Since(startTime),
			WorkerID: t.WorkerID,
		}
	}

	resultData := map[string]interface{}{
		"operation": operation,
		"a":         a,
		"b":         b,
		"result":    result,
		"calculated_at": time.Now().Format(time.RFC3339),
	}

	return &task.TaskResult{
		TaskID:   t.ID,
		Success:  true,
		Result:   resultData,
		Duration: time.Since(startTime),
		WorkerID: t.WorkerID,
	}
}

// ImageProcessingHandler 图像处理任务处理器
type ImageProcessingHandler struct{}

func (h *ImageProcessingHandler) GetType() string {
	return "image_processing"
}

func (h *ImageProcessingHandler) Handle(t *task.Task) *task.TaskResult {
	startTime := time.Now()

	// 从payload中获取图像处理参数
	imagePath, ok := t.Payload["image_path"].(string)
	if !ok {
		return &task.TaskResult{
			TaskID:   t.ID,
			Success:  false,
			Error:    "missing 'image_path' field in payload",
			Duration: time.Since(startTime),
			WorkerID: t.WorkerID,
		}
	}

	operation, _ := t.Payload["operation"].(string)
	if operation == "" {
		operation = "resize"
	}

	// 模拟图像处理过程（较长时间）
	time.Sleep(time.Duration(2000+rand.Intn(8000)) * time.Millisecond)

	// 模拟偶尔失败
	if rand.Float32() < 0.08 {
		return &task.TaskResult{
			TaskID:   t.ID,
			Success:  false,
			Error:    "image file corrupted or not found",
			Duration: time.Since(startTime),
			WorkerID: t.WorkerID,
		}
	}

	result := map[string]interface{}{
		"original_path": imagePath,
		"operation":     operation,
		"output_path":   fmt.Sprintf("/processed/%s_%s_%d.jpg", operation, "processed", time.Now().Unix()),
		"processed_at":  time.Now().Format(time.RFC3339),
		"file_size":     rand.Intn(5000000) + 100000, // 随机文件大小
	}

	return &task.TaskResult{
		TaskID:   t.ID,
		Success:  true,
		Result:   result,
		Duration: time.Since(startTime),
		WorkerID: t.WorkerID,
	}
}