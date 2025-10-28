package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"strings"
	"time"

	"distributed-kvstore/pkg/api"
)

// Client 分布式键值存储客户端
type Client struct {
	servers []string
	client  *http.Client
}

// NewClient 创建新的客户端
func NewClient(servers []string) *Client {
	return &Client{
		servers: servers,
		client: &http.Client{
			Timeout: 10 * time.Second,
		},
	}
}

// Get 获取键值
func (c *Client) Get(key string) (*api.KVResponse, error) {
	for _, server := range c.servers {
		url := fmt.Sprintf("http://%s/api/v1/kv/%s", server, key)

		resp, err := c.client.Get(url)
		if err != nil {
			continue
		}
		defer resp.Body.Close()

		if resp.StatusCode == http.StatusOK {
			var kvResp api.KVResponse
			if err := json.NewDecoder(resp.Body).Decode(&kvResp); err != nil {
				continue
			}
			return &kvResp, nil
		}
	}

	return nil, fmt.Errorf("failed to get key from all servers")
}

// Put 设置键值
func (c *Client) Put(key, value string) (*api.KVResponse, error) {
	body := map[string]string{"value": value}
	jsonBody, err := json.Marshal(body)
	if err != nil {
		return nil, err
	}

	for _, server := range c.servers {
		url := fmt.Sprintf("http://%s/api/v1/kv/%s", server, key)

		req, err := http.NewRequest("PUT", url, bytes.NewBuffer(jsonBody))
		if err != nil {
			continue
		}
		req.Header.Set("Content-Type", "application/json")

		resp, err := c.client.Do(req)
		if err != nil {
			continue
		}
		defer resp.Body.Close()

		if resp.StatusCode == http.StatusOK {
			var kvResp api.KVResponse
			if err := json.NewDecoder(resp.Body).Decode(&kvResp); err != nil {
				continue
			}
			return &kvResp, nil
		}
	}

	return nil, fmt.Errorf("failed to put key to all servers")
}

// Delete 删除键值
func (c *Client) Delete(key string) (*api.KVResponse, error) {
	for _, server := range c.servers {
		url := fmt.Sprintf("http://%s/api/v1/kv/%s", server, key)

		req, err := http.NewRequest("DELETE", url, nil)
		if err != nil {
			continue
		}

		resp, err := c.client.Do(req)
		if err != nil {
			continue
		}
		defer resp.Body.Close()

		if resp.StatusCode == http.StatusOK {
			var kvResp api.KVResponse
			if err := json.NewDecoder(resp.Body).Decode(&kvResp); err != nil {
				continue
			}
			return &kvResp, nil
		}
	}

	return nil, fmt.Errorf("failed to delete key from all servers")
}

// GetNodes 获取集群节点信息
func (c *Client) GetNodes() (map[api.NodeID]string, error) {
	for _, server := range c.servers {
		url := fmt.Sprintf("http://%s/cluster/nodes", server)

		resp, err := c.client.Get(url)
		if err != nil {
			continue
		}
		defer resp.Body.Close()

		if resp.StatusCode == http.StatusOK {
			var nodes map[api.NodeID]string
			if err := json.NewDecoder(resp.Body).Decode(&nodes); err != nil {
				continue
			}
			return nodes, nil
		}
	}

	return nil, fmt.Errorf("failed to get nodes from all servers")
}

// GetMetadata 获取集群元数据
func (c *Client) GetMetadata() (*api.ClusterMetadata, error) {
	for _, server := range c.servers {
		url := fmt.Sprintf("http://%s/cluster/metadata", server)

		resp, err := c.client.Get(url)
		if err != nil {
			continue
		}
		defer resp.Body.Close()

		if resp.StatusCode == http.StatusOK {
			var metadata api.ClusterMetadata
			if err := json.NewDecoder(resp.Body).Decode(&metadata); err != nil {
				continue
			}
			return &metadata, nil
		}
	}

	return nil, fmt.Errorf("failed to get metadata from all servers")
}

// GetShards 获取分片信息
func (c *Client) GetShards() ([]map[string]interface{}, error) {
	for _, server := range c.servers {
		url := fmt.Sprintf("http://%s/cluster/shards", server)

		resp, err := c.client.Get(url)
		if err != nil {
			continue
		}
		defer resp.Body.Close()

		if resp.StatusCode == http.StatusOK {
			var shards []map[string]interface{}
			if err := json.NewDecoder(resp.Body).Decode(&shards); err != nil {
				continue
			}
			return shards, nil
		}
	}

	return nil, fmt.Errorf("failed to get shards from all servers")
}

// CheckHealth 检查服务器健康状态
func (c *Client) CheckHealth() (map[string]interface{}, error) {
	for _, server := range c.servers {
		url := fmt.Sprintf("http://%s/health", server)

		resp, err := c.client.Get(url)
		if err != nil {
			continue
		}
		defer resp.Body.Close()

		if resp.StatusCode == http.StatusOK {
			var health map[string]interface{}
			if err := json.NewDecoder(resp.Body).Decode(&health); err != nil {
				continue
			}
			return health, nil
		}
	}

	return nil, fmt.Errorf("failed to check health from all servers")
}

func main() {
	var (
		servers = flag.String("servers", "localhost:8080", "Comma-separated list of server addresses")
		command = flag.String("cmd", "", "Command to execute (get, put, delete, nodes, metadata, shards, health)")
		key     = flag.String("key", "", "Key for get/put/delete operations")
		value   = flag.String("value", "", "Value for put operation")
	)
	flag.Parse()

	if *command == "" {
		fmt.Println("Usage:")
		fmt.Println("  -cmd get -key <key>")
		fmt.Println("  -cmd put -key <key> -value <value>")
		fmt.Println("  -cmd delete -key <key>")
		fmt.Println("  -cmd nodes")
		fmt.Println("  -cmd metadata")
		fmt.Println("  -cmd shards")
		fmt.Println("  -cmd health")
		os.Exit(1)
	}

	serverList := strings.Split(*servers, ",")
	client := NewClient(serverList)

	switch *command {
	case "get":
		if *key == "" {
			log.Fatal("Key is required for get operation")
		}

		resp, err := client.Get(*key)
		if err != nil {
			log.Fatalf("Get failed: %v", err)
		}

		if resp.Success {
			fmt.Printf("Value: %s\n", resp.Value)
		} else {
			fmt.Printf("Key not found: %s\n", resp.Error)
		}

	case "put":
		if *key == "" || *value == "" {
			log.Fatal("Key and value are required for put operation")
		}

		resp, err := client.Put(*key, *value)
		if err != nil {
			log.Fatalf("Put failed: %v", err)
		}

		if resp.Success {
			fmt.Printf("Put successful\n")
		} else {
			fmt.Printf("Put failed: %s\n", resp.Error)
		}

	case "delete":
		if *key == "" {
			log.Fatal("Key is required for delete operation")
		}

		resp, err := client.Delete(*key)
		if err != nil {
			log.Fatalf("Delete failed: %v", err)
		}

		if resp.Success {
			fmt.Printf("Delete successful\n")
		} else {
			fmt.Printf("Delete failed: %s\n", resp.Error)
		}

	case "nodes":
		nodes, err := client.GetNodes()
		if err != nil {
			log.Fatalf("Get nodes failed: %v", err)
		}

		fmt.Println("Cluster nodes:")
		for nodeID, address := range nodes {
			fmt.Printf("  %s: %s\n", nodeID, address)
		}

	case "metadata":
		metadata, err := client.GetMetadata()
		if err != nil {
			log.Fatalf("Get metadata failed: %v", err)
		}

		fmt.Printf("Cluster metadata (version %d):\n", metadata.Version)
		for shardID, info := range metadata.Shards {
			fmt.Printf("  Shard %d: %d nodes\n", shardID, len(info.Nodes))
			for _, node := range info.Nodes {
				fmt.Printf("    %s\n", node)
			}
		}

	case "shards":
		shards, err := client.GetShards()
		if err != nil {
			log.Fatalf("Get shards failed: %v", err)
		}

		fmt.Println("Shards:")
		for _, shard := range shards {
			fmt.Printf("  Shard %v:\n", shard["id"])
			fmt.Printf("    Nodes: %v\n", shard["nodes"])
			fmt.Printf("    Leader: %v\n", shard["leader"])
			fmt.Printf("    Active: %v\n", shard["is_active"])
			fmt.Printf("    Size: %v\n", shard["size"])
		}

	case "health":
		health, err := client.CheckHealth()
		if err != nil {
			log.Fatalf("Health check failed: %v", err)
		}

		fmt.Println("Server health:")
		for key, value := range health {
			fmt.Printf("  %s: %v\n", key, value)
		}

	default:
		log.Fatalf("Unknown command: %s", *command)
	}
}
