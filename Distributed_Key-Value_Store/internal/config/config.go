package config

import (
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"distributed-kvstore/pkg/api"
)

// Config 应用配置
type Config struct {
	// 节点配置
	Node NodeConfig `json:"node"`

	// 集群配置
	Cluster ClusterConfig `json:"cluster"`

	// Raft 配置
	Raft RaftConfig `json:"raft"`

	// Gossip 配置
	Gossip GossipConfig `json:"gossip"`

	// 存储配置
	Storage StorageConfig `json:"storage"`

	// 日志配置
	Logging LoggingConfig `json:"logging"`

	// HTTP 服务器配置
	HTTP HTTPConfig `json:"http"`
}

// NodeConfig 节点配置
type NodeConfig struct {
	ID      api.NodeID `json:"id"`
	Address string     `json:"address"`
	DataDir string     `json:"data_dir"`
}

// ClusterConfig 集群配置
type ClusterConfig struct {
	InitialPeers      []string `json:"initial_peers"`
	ReplicationFactor int      `json:"replication_factor"`
	ShardCount        int      `json:"shard_count"`
}

// RaftConfig Raft 配置
type RaftConfig struct {
	ElectionTimeoutMin time.Duration `json:"election_timeout_min"`
	ElectionTimeoutMax time.Duration `json:"election_timeout_max"`
	HeartbeatInterval  time.Duration `json:"heartbeat_interval"`
	SnapshotThreshold  int           `json:"snapshot_threshold"`
	LogRetentionCount  int           `json:"log_retention_count"`
}

// GossipConfig Gossip 配置
type GossipConfig struct {
	Interval            time.Duration `json:"interval"`
	FanoutFactor        int           `json:"fanout_factor"`
	MaxMessageAge       time.Duration `json:"max_message_age"`
	SeedNodes           []string      `json:"seed_nodes"`
	HealthCheckInterval time.Duration `json:"health_check_interval"`
}

// StorageConfig 存储配置
type StorageConfig struct {
	Engine             string        `json:"engine"` // "memory" or "disk"
	SyncWrites         bool          `json:"sync_writes"`
	CompactionInterval time.Duration `json:"compaction_interval"`
	MaxMemoryUsage     int64         `json:"max_memory_usage"` // bytes
}

// LoggingConfig 日志配置
type LoggingConfig struct {
	Level      string `json:"level"`    // debug, info, warn, error
	Format     string `json:"format"`   // text, json
	Output     string `json:"output"`   // stdout, stderr, file
	File       string `json:"file"`     // log file path
	MaxSize    int    `json:"max_size"` // MB
	MaxBackups int    `json:"max_backups"`
	MaxAge     int    `json:"max_age"` // days
}

// HTTPConfig HTTP 服务器配置
type HTTPConfig struct {
	Address         string        `json:"address"`
	ReadTimeout     time.Duration `json:"read_timeout"`
	WriteTimeout    time.Duration `json:"write_timeout"`
	IdleTimeout     time.Duration `json:"idle_timeout"`
	MaxHeaderBytes  int           `json:"max_header_bytes"`
	EnableProfiling bool          `json:"enable_profiling"`
}

// DefaultConfig 返回默认配置
func DefaultConfig() *Config {
	return &Config{
		Node: NodeConfig{
			ID:      "node-1",
			Address: "localhost:8080",
			DataDir: "./data",
		},
		Cluster: ClusterConfig{
			InitialPeers:      []string{},
			ReplicationFactor: 3,
			ShardCount:        16,
		},
		Raft: RaftConfig{
			ElectionTimeoutMin: 150 * time.Millisecond,
			ElectionTimeoutMax: 300 * time.Millisecond,
			HeartbeatInterval:  50 * time.Millisecond,
			SnapshotThreshold:  1000,
			LogRetentionCount:  10000,
		},
		Gossip: GossipConfig{
			Interval:            1 * time.Second,
			FanoutFactor:        3,
			MaxMessageAge:       30 * time.Second,
			SeedNodes:           []string{},
			HealthCheckInterval: 5 * time.Second,
		},
		Storage: StorageConfig{
			Engine:             "memory",
			SyncWrites:         false,
			CompactionInterval: 10 * time.Minute,
			MaxMemoryUsage:     1024 * 1024 * 1024, // 1GB
		},
		Logging: LoggingConfig{
			Level:      "info",
			Format:     "text",
			Output:     "stdout",
			File:       "",
			MaxSize:    100,
			MaxBackups: 3,
			MaxAge:     28,
		},
		HTTP: HTTPConfig{
			Address:         ":8080",
			ReadTimeout:     10 * time.Second,
			WriteTimeout:    10 * time.Second,
			IdleTimeout:     60 * time.Second,
			MaxHeaderBytes:  1 << 20, // 1MB
			EnableProfiling: false,
		},
	}
}

// LoadFromFile 从文件加载配置
func LoadFromFile(filename string) (*Config, error) {
	config := DefaultConfig()

	data, err := os.ReadFile(filename)
	if err != nil {
		if os.IsNotExist(err) {
			return config, nil // 使用默认配置
		}
		return nil, fmt.Errorf("failed to read config file: %w", err)
	}

	if err := json.Unmarshal(data, config); err != nil {
		return nil, fmt.Errorf("failed to parse config file: %w", err)
	}

	return config, nil
}

// LoadFromEnv 从环境变量加载配置
func LoadFromEnv() *Config {
	config := DefaultConfig()

	// 节点配置
	if nodeID := os.Getenv("KVSTORE_NODE_ID"); nodeID != "" {
		config.Node.ID = api.NodeID(nodeID)
	}
	if address := os.Getenv("KVSTORE_NODE_ADDRESS"); address != "" {
		config.Node.Address = address
	}
	if dataDir := os.Getenv("KVSTORE_DATA_DIR"); dataDir != "" {
		config.Node.DataDir = dataDir
	}

	// 集群配置
	if peers := os.Getenv("KVSTORE_INITIAL_PEERS"); peers != "" {
		config.Cluster.InitialPeers = strings.Split(peers, ",")
	}
	if rf := os.Getenv("KVSTORE_REPLICATION_FACTOR"); rf != "" {
		if factor, err := strconv.Atoi(rf); err == nil {
			config.Cluster.ReplicationFactor = factor
		}
	}
	if sc := os.Getenv("KVSTORE_SHARD_COUNT"); sc != "" {
		if count, err := strconv.Atoi(sc); err == nil {
			config.Cluster.ShardCount = count
		}
	}

	// Raft 配置
	if etMin := os.Getenv("KVSTORE_ELECTION_TIMEOUT_MIN"); etMin != "" {
		if duration, err := time.ParseDuration(etMin); err == nil {
			config.Raft.ElectionTimeoutMin = duration
		}
	}
	if etMax := os.Getenv("KVSTORE_ELECTION_TIMEOUT_MAX"); etMax != "" {
		if duration, err := time.ParseDuration(etMax); err == nil {
			config.Raft.ElectionTimeoutMax = duration
		}
	}
	if hbi := os.Getenv("KVSTORE_HEARTBEAT_INTERVAL"); hbi != "" {
		if duration, err := time.ParseDuration(hbi); err == nil {
			config.Raft.HeartbeatInterval = duration
		}
	}

	// Gossip 配置
	if gi := os.Getenv("KVSTORE_GOSSIP_INTERVAL"); gi != "" {
		if duration, err := time.ParseDuration(gi); err == nil {
			config.Gossip.Interval = duration
		}
	}
	if ff := os.Getenv("KVSTORE_GOSSIP_FANOUT"); ff != "" {
		if factor, err := strconv.Atoi(ff); err == nil {
			config.Gossip.FanoutFactor = factor
		}
	}
	if seeds := os.Getenv("KVSTORE_GOSSIP_SEEDS"); seeds != "" {
		config.Gossip.SeedNodes = strings.Split(seeds, ",")
	}

	// 存储配置
	if engine := os.Getenv("KVSTORE_STORAGE_ENGINE"); engine != "" {
		config.Storage.Engine = engine
	}
	if sw := os.Getenv("KVSTORE_SYNC_WRITES"); sw != "" {
		if sync, err := strconv.ParseBool(sw); err == nil {
			config.Storage.SyncWrites = sync
		}
	}

	// 日志配置
	if level := os.Getenv("KVSTORE_LOG_LEVEL"); level != "" {
		config.Logging.Level = level
	}
	if format := os.Getenv("KVSTORE_LOG_FORMAT"); format != "" {
		config.Logging.Format = format
	}
	if output := os.Getenv("KVSTORE_LOG_OUTPUT"); output != "" {
		config.Logging.Output = output
	}
	if file := os.Getenv("KVSTORE_LOG_FILE"); file != "" {
		config.Logging.File = file
	}

	// HTTP 配置
	if httpAddr := os.Getenv("KVSTORE_HTTP_ADDRESS"); httpAddr != "" {
		config.HTTP.Address = httpAddr
	}
	if profiling := os.Getenv("KVSTORE_ENABLE_PROFILING"); profiling != "" {
		if enable, err := strconv.ParseBool(profiling); err == nil {
			config.HTTP.EnableProfiling = enable
		}
	}

	return config
}

// Load 加载配置（优先级：环境变量 > 配置文件 > 默认值）
func Load(filename string) (*Config, error) {
	// 首先从文件加载
	config, err := LoadFromFile(filename)
	if err != nil {
		return nil, err
	}

	// 然后用环境变量覆盖
	envConfig := LoadFromEnv()

	// 合并配置
	if envConfig.Node.ID != "node-1" {
		config.Node.ID = envConfig.Node.ID
	}
	if envConfig.Node.Address != "localhost:8080" {
		config.Node.Address = envConfig.Node.Address
	}
	if envConfig.Node.DataDir != "./data" {
		config.Node.DataDir = envConfig.Node.DataDir
	}

	if len(envConfig.Cluster.InitialPeers) > 0 {
		config.Cluster.InitialPeers = envConfig.Cluster.InitialPeers
	}
	if envConfig.Cluster.ReplicationFactor != 3 {
		config.Cluster.ReplicationFactor = envConfig.Cluster.ReplicationFactor
	}
	if envConfig.Cluster.ShardCount != 16 {
		config.Cluster.ShardCount = envConfig.Cluster.ShardCount
	}

	if len(envConfig.Gossip.SeedNodes) > 0 {
		config.Gossip.SeedNodes = envConfig.Gossip.SeedNodes
	}

	if envConfig.Storage.Engine != "memory" {
		config.Storage.Engine = envConfig.Storage.Engine
	}

	if envConfig.Logging.Level != "info" {
		config.Logging.Level = envConfig.Logging.Level
	}
	if envConfig.Logging.Format != "text" {
		config.Logging.Format = envConfig.Logging.Format
	}
	if envConfig.Logging.Output != "stdout" {
		config.Logging.Output = envConfig.Logging.Output
	}
	if envConfig.Logging.File != "" {
		config.Logging.File = envConfig.Logging.File
	}

	if envConfig.HTTP.Address != ":8080" {
		config.HTTP.Address = envConfig.HTTP.Address
	}

	return config, nil
}

// SaveToFile 保存配置到文件
func (c *Config) SaveToFile(filename string) error {
	data, err := json.MarshalIndent(c, "", "  ")
	if err != nil {
		return fmt.Errorf("failed to marshal config: %w", err)
	}

	if err := os.WriteFile(filename, data, 0644); err != nil {
		return fmt.Errorf("failed to write config file: %w", err)
	}

	return nil
}

// Validate 验证配置
func (c *Config) Validate() error {
	if c.Node.ID == "" {
		return fmt.Errorf("node ID cannot be empty")
	}

	if c.Node.Address == "" {
		return fmt.Errorf("node address cannot be empty")
	}

	if c.Cluster.ReplicationFactor < 1 {
		return fmt.Errorf("replication factor must be at least 1")
	}

	if c.Cluster.ShardCount < 1 {
		return fmt.Errorf("shard count must be at least 1")
	}

	if c.Raft.ElectionTimeoutMin <= 0 {
		return fmt.Errorf("election timeout min must be positive")
	}

	if c.Raft.ElectionTimeoutMax <= c.Raft.ElectionTimeoutMin {
		return fmt.Errorf("election timeout max must be greater than min")
	}

	if c.Raft.HeartbeatInterval <= 0 {
		return fmt.Errorf("heartbeat interval must be positive")
	}

	if c.Gossip.Interval <= 0 {
		return fmt.Errorf("gossip interval must be positive")
	}

	if c.Gossip.FanoutFactor < 1 {
		return fmt.Errorf("gossip fanout factor must be at least 1")
	}

	if c.Storage.Engine != "memory" && c.Storage.Engine != "disk" {
		return fmt.Errorf("storage engine must be 'memory' or 'disk'")
	}

	if c.Logging.Level != "debug" && c.Logging.Level != "info" &&
		c.Logging.Level != "warn" && c.Logging.Level != "error" {
		return fmt.Errorf("log level must be one of: debug, info, warn, error")
	}

	if c.Logging.Format != "text" && c.Logging.Format != "json" {
		return fmt.Errorf("log format must be 'text' or 'json'")
	}

	if c.HTTP.Address == "" {
		return fmt.Errorf("HTTP address cannot be empty")
	}

	return nil
}

// String 返回配置的字符串表示
func (c *Config) String() string {
	data, _ := json.MarshalIndent(c, "", "  ")
	return string(data)
}
