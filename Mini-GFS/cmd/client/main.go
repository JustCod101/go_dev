package main

import (
	"flag"
	"fmt"
	"log"
	"mini-gfs/internal/client"
	"os"
)

func main() {
	var (
		masterAddr = flag.String("master", "localhost:8000", "Master server address")
		operation  = flag.String("op", "test", "Operation: create, read, write, delete, test")
		filename   = flag.String("file", "test.txt", "File name")
		data       = flag.String("data", "Hello, Mini-GFS!", "Data to write")
	)
	flag.Parse()

	// 创建客户端
	c := client.NewClient(*masterAddr)
	defer c.Close()

	// 连接到 Master
	if err := c.Connect(); err != nil {
		log.Fatalf("Failed to connect to master: %v", err)
	}

	switch *operation {
	case "create":
		if err := c.CreateFile(*filename); err != nil {
			log.Fatalf("Failed to create file: %v", err)
		}
		fmt.Printf("Created file: %s\n", *filename)

	case "read":
		data, err := c.ReadFile(*filename, 0, 1024*1024) // 读取从偏移0开始的1MB数据
		if err != nil {
			log.Fatalf("Failed to read file: %v", err)
		}
		fmt.Printf("Read %d bytes from %s:\n%s\n", len(data), *filename, string(data))

	case "write":
		if err := c.WriteFile(*filename, 0, []byte(*data)); err != nil { // 从偏移0开始写入
			log.Fatalf("Failed to write file: %v", err)
		}
		fmt.Printf("Wrote %d bytes to %s\n", len(*data), *filename)

	case "delete":
		if err := c.DeleteFile(*filename); err != nil {
			log.Fatalf("Failed to delete file: %v", err)
		}
		fmt.Printf("Deleted file: %s\n", *filename)

	case "info":
		info, err := c.GetFileInfo(*filename)
		if err != nil {
			log.Fatalf("Failed to get file info: %v", err)
		}
		fmt.Printf("File: %s\n", info.Name)
		fmt.Printf("Size: %d bytes\n", info.Size)
		fmt.Printf("Chunks: %d\n", len(info.Chunks))
		fmt.Printf("Created: %s\n", info.CreatedAt.Format("2006-01-02 15:04:05"))
		fmt.Printf("Updated: %s\n", info.UpdatedAt.Format("2006-01-02 15:04:05"))

	case "test":
		runTest(c)

	default:
		fmt.Printf("Unknown operation: %s\n", *operation)
		fmt.Println("Available operations: create, read, write, delete, info, test")
		os.Exit(1)
	}
}

func runTest(c *client.Client) {
	testFile := "test_file.txt"
	testData := "This is a test file for Mini-GFS!\nIt contains multiple lines.\nAnd some more data to test the system."

	fmt.Println("=== Mini-GFS Test ===")

	// 测试创建文件
	fmt.Println("1. Creating file...")
	if err := c.CreateFile(testFile); err != nil {
		log.Printf("Create file error (may already exist): %v", err)
	}

	// 测试写入文件
	fmt.Println("2. Writing file...")
	if err := c.WriteFile(testFile, 0, []byte(testData)); err != nil {
		log.Fatalf("Failed to write file: %v", err)
	}
	fmt.Printf("Wrote %d bytes\n", len(testData))

	// 测试读取文件
	fmt.Println("3. Reading file...")
	readData, err := c.ReadFile(testFile, 0, 1024*1024)
	if err != nil {
		log.Fatalf("Failed to read file: %v", err)
	}
	fmt.Printf("Read %d bytes\n", len(readData))

	// 验证数据
	if string(readData) == testData {
		fmt.Println("✓ Data verification passed!")
	} else {
		fmt.Println("✗ Data verification failed!")
		fmt.Printf("Expected: %s\n", testData)
		fmt.Printf("Got: %s\n", string(readData))
	}

	// 测试文件信息
	fmt.Println("4. Getting file info...")
	info, err := c.GetFileInfo(testFile)
	if err != nil {
		log.Fatalf("Failed to get file info: %v", err)
	}
	fmt.Printf("File: %s, Size: %d bytes, Chunks: %d\n", 
		info.Name, info.Size, len(info.Chunks))

	// 测试追加文件
	fmt.Println("5. Appending to file...")
	appendData := "\nThis is appended data."
	if err := c.AppendFile(testFile, []byte(appendData)); err != nil {
		log.Printf("Append failed (expected in simple implementation): %v", err)
	} else {
		fmt.Printf("Appended %d bytes\n", len(appendData))
	}

	fmt.Println("=== Test completed ===")
}