package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/gorilla/mux"
	"github.com/sirupsen/logrus"

	"distributed-kvstore/internal/gossip"
	"distributed-kvstore/internal/raft"
	"distributed-kvstore/internal/shard"
	"distributed-kvstore/pkg/api"
)

// Server 分布式键值存储服务器
type Server struct {
	nodeID  api.NodeID
	address string
	dataDir string

	shardManager *shard.ShardManager
	gossip       *gossip.GossipProtocol

	httpServer *http.Server
	logger     *logrus.Logger
}

// Config 服务器配置
type Config struct {
	NodeID   string
	Address  string
	DataDir  string
	Peers    []string
	LogLevel string
}

func main() {
	// 解析命令行参数
	config := parseFlags()

	// 创建服务器
	server, err := NewServer(config)
	if err != nil {
		log.Fatalf("Failed to create server: %v", err)
	}

	// 启动服务器
	if err := server.Start(); err != nil {
		log.Fatalf("Failed to start server: %v", err)
	}

	// 等待信号
	waitForSignal()

	// 停止服务器
	server.Stop()
}

// parseFlags 解析命令行参数
func parseFlags() *Config {
	var (
		nodeID   = flag.String("id", "", "Node ID")
		address  = flag.String("addr", ":8080", "Server address")
		dataDir  = flag.String("data", "./data", "Data directory")
		peers    = flag.String("peers", "", "Comma-separated list of peer addresses")
		logLevel = flag.String("log", "info", "Log level (debug, info, warn, error)")
	)
	flag.Parse()

	if *nodeID == "" {
		log.Fatal("Node ID is required")
	}

	var peerList []string
	if *peers != "" {
		peerList = strings.Split(*peers, ",")
	}

	return &Config{
		NodeID:   *nodeID,
		Address:  *address,
		DataDir:  *dataDir,
		Peers:    peerList,
		LogLevel: *logLevel,
	}
}

// NewServer 创建新的服务器实例
func NewServer(config *Config) (*Server, error) {
	// 创建日志器
	logger := logrus.New()
	level, err := logrus.ParseLevel(config.LogLevel)
	if err != nil {
		level = logrus.InfoLevel
	}
	logger.SetLevel(level)

	// 创建分片管理器
	shardManager := shard.NewShardManager(api.NodeID(config.NodeID), config.Address, 3)

	// 创建 Gossip 协议
	gossipProtocol := gossip.NewGossipProtocol(api.NodeID(config.NodeID), config.Address)

	// 设置 Gossip 回调
	gossipProtocol.SetCallbacks(
		func(nodeID api.NodeID, address string) {
			logger.Infof("Node joined: %s at %s", nodeID, address)
			shardManager.AddNode(nodeID, address)
		},
		func(nodeID api.NodeID) {
			logger.Infof("Node left: %s", nodeID)
			shardManager.RemoveNode(nodeID)
		},
		func(metadata *api.ClusterMetadata) {
			logger.Infof("Metadata updated: version %d", metadata.Version)
			shardManager.UpdateMetadata(metadata)
		},
	)

	// 添加种子节点
	for _, peer := range config.Peers {
		// 简单的节点ID生成（实际应该更复杂）
		peerID := api.NodeID(fmt.Sprintf("node-%s", peer))
		gossipProtocol.AddSeedNode(peerID, peer)
	}

	server := &Server{
		nodeID:       api.NodeID(config.NodeID),
		address:      config.Address,
		dataDir:      config.DataDir,
		shardManager: shardManager,
		gossip:       gossipProtocol,
		logger:       logger,
	}

	// 设置 HTTP 服务器
	server.setupHTTPServer()

	return server, nil
}

// Start 启动服务器
func (s *Server) Start() error {
	s.logger.Infof("Starting server %s on %s", s.nodeID, s.address)

	// 启动 Gossip 协议
	s.gossip.Start()

	// 宣布节点加入
	s.gossip.AnnounceJoin()

	// 启动 HTTP 服务器
	go func() {
		if err := s.httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			s.logger.Fatalf("HTTP server failed: %v", err)
		}
	}()

	s.logger.Infof("Server started successfully")
	return nil
}

// Stop 停止服务器
func (s *Server) Stop() {
	s.logger.Info("Stopping server...")

	// 宣布节点离开
	s.gossip.AnnounceLeave()

	// 停止 HTTP 服务器
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := s.httpServer.Shutdown(ctx); err != nil {
		s.logger.Errorf("HTTP server shutdown failed: %v", err)
	}

	// 停止 Gossip 协议
	s.gossip.Stop()

	// 停止分片管理器
	s.shardManager.Stop()

	s.logger.Info("Server stopped")
}

// setupHTTPServer 设置 HTTP 服务器
func (s *Server) setupHTTPServer() {
	router := mux.NewRouter()

	// API 路由
	api := router.PathPrefix("/api/v1").Subrouter()
	api.HandleFunc("/kv/{key}", s.handleGet).Methods("GET")
	api.HandleFunc("/kv/{key}", s.handlePut).Methods("PUT")
	api.HandleFunc("/kv/{key}", s.handleDelete).Methods("DELETE")

	// 集群管理路由
	cluster := router.PathPrefix("/cluster").Subrouter()
	cluster.HandleFunc("/nodes", s.handleGetNodes).Methods("GET")
	cluster.HandleFunc("/metadata", s.handleGetMetadata).Methods("GET")
	cluster.HandleFunc("/shards", s.handleGetShards).Methods("GET")

	// Raft 路由（用于节点间通信）
	raftRouter := router.PathPrefix("/raft").Subrouter()
	raftRouter.HandleFunc("/vote", s.handleRequestVote).Methods("POST")
	raftRouter.HandleFunc("/append", s.handleAppendEntries).Methods("POST")

	// Gossip 路由
	gossipRouter := router.PathPrefix("/gossip").Subrouter()
	gossipRouter.HandleFunc("/message", s.handleGossipMessage).Methods("POST")

	// 健康检查
	router.HandleFunc("/health", s.handleHealth).Methods("GET")

	s.httpServer = &http.Server{
		Addr:    s.address,
		Handler: router,
	}
}

// handleGet 处理 GET 请求
func (s *Server) handleGet(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	key := vars["key"]

	req := api.KVRequest{
		Type:      api.GET,
		Key:       key,
		Timestamp: time.Now(),
	}

	resp, err := s.shardManager.ProcessRequest(req)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(resp)
}

// handlePut 处理 PUT 请求
func (s *Server) handlePut(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	key := vars["key"]

	var body struct {
		Value string `json:"value"`
	}

	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		http.Error(w, "Invalid JSON", http.StatusBadRequest)
		return
	}

	req := api.KVRequest{
		Type:      api.PUT,
		Key:       key,
		Value:     body.Value,
		Timestamp: time.Now(),
	}

	resp, err := s.shardManager.ProcessRequest(req)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(resp)
}

// handleDelete 处理 DELETE 请求
func (s *Server) handleDelete(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	key := vars["key"]

	req := api.KVRequest{
		Type:      api.DELETE,
		Key:       key,
		Timestamp: time.Now(),
	}

	resp, err := s.shardManager.ProcessRequest(req)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(resp)
}

// handleGetNodes 处理获取节点列表请求
func (s *Server) handleGetNodes(w http.ResponseWriter, r *http.Request) {
	nodes := s.gossip.GetNodes()

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(nodes)
}

// handleGetMetadata 处理获取元数据请求
func (s *Server) handleGetMetadata(w http.ResponseWriter, r *http.Request) {
	metadata := s.shardManager.GetMetadata()

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(metadata)
}

// handleGetShards 处理获取分片信息请求
func (s *Server) handleGetShards(w http.ResponseWriter, r *http.Request) {
	shards := s.shardManager.GetAllShards()

	shardInfos := make([]map[string]interface{}, len(shards))
	for i, shard := range shards {
		shardInfos[i] = map[string]interface{}{
			"id":        shard.ID,
			"nodes":     shard.Nodes,
			"leader":    shard.Leader,
			"is_active": shard.IsActive,
			"size":      shard.Store.Size(),
		}
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(shardInfos)
}

// handleRequestVote 处理 Raft 投票请求
func (s *Server) handleRequestVote(w http.ResponseWriter, r *http.Request) {
	var req raft.RequestVoteRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "Invalid JSON", http.StatusBadRequest)
		return
	}

	// 这里需要根据分片ID找到对应的 Raft 实例
	// 为了简化，这里返回一个默认响应
	resp := &raft.RequestVoteResponse{
		Term:        0,
		VoteGranted: false,
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(resp)
}

// handleAppendEntries 处理 Raft 日志追加请求
func (s *Server) handleAppendEntries(w http.ResponseWriter, r *http.Request) {
	var req raft.AppendEntriesRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "Invalid JSON", http.StatusBadRequest)
		return
	}

	// 这里需要根据分片ID找到对应的 Raft 实例
	// 为了简化，这里返回一个默认响应
	resp := &raft.AppendEntriesResponse{
		Term:    0,
		Success: false,
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(resp)
}

// handleGossipMessage 处理 Gossip 消息
func (s *Server) handleGossipMessage(w http.ResponseWriter, r *http.Request) {
	var msg gossip.GossipMessage
	if err := json.NewDecoder(r.Body).Decode(&msg); err != nil {
		http.Error(w, "Invalid JSON", http.StatusBadRequest)
		return
	}

	s.gossip.HandleMessage(&msg)

	w.WriteHeader(http.StatusOK)
}

// handleHealth 处理健康检查请求
func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	health := map[string]interface{}{
		"status":    "healthy",
		"node_id":   s.nodeID,
		"address":   s.address,
		"timestamp": time.Now(),
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(health)
}

// waitForSignal 等待系统信号
func waitForSignal() {
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
	<-sigChan
}
