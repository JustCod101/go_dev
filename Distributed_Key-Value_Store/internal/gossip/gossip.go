package gossip

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"net/http"
	"sync"
	"time"

	"distributed-kvstore/pkg/api"
)

const (
	// GossipInterval Gossip 传播间隔
	GossipInterval = 1 * time.Second

	// FanoutFactor 每次 Gossip 的扇出因子
	FanoutFactor = 3

	// MaxGossipAge 最大 Gossip 消息年龄
	MaxGossipAge = 30 * time.Second
)

// GossipMessage Gossip 消息
type GossipMessage struct {
	Type      MessageType            `json:"type"`
	SenderID  api.NodeID             `json:"sender_id"`
	Timestamp time.Time              `json:"timestamp"`
	Data      map[string]interface{} `json:"data"`
	Version   uint64                 `json:"version"`
}

// MessageType 消息类型
type MessageType int

const (
	NodeJoin MessageType = iota
	NodeLeave
	MetadataUpdate
	HealthCheck
)

// GossipProtocol Gossip 协议实现
type GossipProtocol struct {
	mu sync.RWMutex

	// 节点信息
	nodeID  api.NodeID
	address string

	// 已知节点列表
	nodes map[api.NodeID]*NodeInfo

	// 消息历史（用于去重）
	messageHistory map[string]time.Time

	// 元数据
	metadata *api.ClusterMetadata

	// 回调函数
	onNodeJoin       func(api.NodeID, string)
	onNodeLeave      func(api.NodeID)
	onMetadataUpdate func(*api.ClusterMetadata)

	// HTTP 客户端
	httpClient *http.Client

	// 上下文控制
	ctx    context.Context
	cancel context.CancelFunc
}

// NodeInfo 节点信息
type NodeInfo struct {
	ID       api.NodeID `json:"id"`
	Address  string     `json:"address"`
	LastSeen time.Time  `json:"last_seen"`
	IsActive bool       `json:"is_active"`
	Version  uint64     `json:"version"`
}

// NewGossipProtocol 创建 Gossip 协议实例
func NewGossipProtocol(nodeID api.NodeID, address string) *GossipProtocol {
	ctx, cancel := context.WithCancel(context.Background())

	return &GossipProtocol{
		nodeID:         nodeID,
		address:        address,
		nodes:          make(map[api.NodeID]*NodeInfo),
		messageHistory: make(map[string]time.Time),
		httpClient: &http.Client{
			Timeout: 5 * time.Second,
		},
		ctx:    ctx,
		cancel: cancel,
		metadata: &api.ClusterMetadata{
			Nodes:     make([]api.Node, 0),
			Shards:    make([]api.ShardInfo, 0),
			Version:   0,
			Timestamp: time.Now(),
		},
	}
}

// Start 启动 Gossip 协议
func (gp *GossipProtocol) Start() {
	// 启动定期 Gossip
	go gp.gossipLoop()

	// 启动清理过期消息的协程
	go gp.cleanupLoop()
}

// Stop 停止 Gossip 协议
func (gp *GossipProtocol) Stop() {
	gp.cancel()
}

// SetCallbacks 设置回调函数
func (gp *GossipProtocol) SetCallbacks(
	onNodeJoin func(api.NodeID, string),
	onNodeLeave func(api.NodeID),
	onMetadataUpdate func(*api.ClusterMetadata),
) {
	gp.mu.Lock()
	defer gp.mu.Unlock()

	gp.onNodeJoin = onNodeJoin
	gp.onNodeLeave = onNodeLeave
	gp.onMetadataUpdate = onMetadataUpdate
}

// AddSeedNode 添加种子节点
func (gp *GossipProtocol) AddSeedNode(nodeID api.NodeID, address string) {
	gp.mu.Lock()
	defer gp.mu.Unlock()

	gp.nodes[nodeID] = &NodeInfo{
		ID:       nodeID,
		Address:  address,
		LastSeen: time.Now(),
		IsActive: true,
		Version:  0,
	}
}

// AnnounceJoin 宣布节点加入
func (gp *GossipProtocol) AnnounceJoin() {
	msg := &GossipMessage{
		Type:      NodeJoin,
		SenderID:  gp.nodeID,
		Timestamp: time.Now(),
		Data: map[string]interface{}{
			"address": gp.address,
		},
		Version: 1,
	}

	gp.broadcastMessage(msg)
}

// AnnounceLeave 宣布节点离开
func (gp *GossipProtocol) AnnounceLeave() {
	msg := &GossipMessage{
		Type:      NodeLeave,
		SenderID:  gp.nodeID,
		Timestamp: time.Now(),
		Data:      make(map[string]interface{}),
		Version:   1,
	}

	gp.broadcastMessage(msg)
}

// UpdateMetadata 更新并传播元数据
func (gp *GossipProtocol) UpdateMetadata(metadata *api.ClusterMetadata) {
	gp.mu.Lock()
	defer gp.mu.Unlock()

	if metadata.Version > gp.metadata.Version {
		gp.metadata = metadata

		// 创建元数据更新消息
		data, _ := json.Marshal(metadata)
		msg := &GossipMessage{
			Type:      MetadataUpdate,
			SenderID:  gp.nodeID,
			Timestamp: time.Now(),
			Data: map[string]interface{}{
				"metadata": string(data),
			},
			Version: metadata.Version,
		}

		go gp.broadcastMessage(msg)
	}
}

// GetNodes 获取已知节点列表
func (gp *GossipProtocol) GetNodes() []api.Node {
	gp.mu.RLock()
	defer gp.mu.RUnlock()

	nodes := make([]api.Node, 0, len(gp.nodes))
	for _, nodeInfo := range gp.nodes {
		if nodeInfo.IsActive {
			nodes = append(nodes, api.Node{
				ID:       nodeInfo.ID,
				Address:  nodeInfo.Address,
				IsActive: nodeInfo.IsActive,
			})
		}
	}

	return nodes
}

// GetMetadata 获取当前元数据
func (gp *GossipProtocol) GetMetadata() *api.ClusterMetadata {
	gp.mu.RLock()
	defer gp.mu.RUnlock()

	// 深拷贝元数据
	metadata := &api.ClusterMetadata{
		Version:   gp.metadata.Version,
		Timestamp: gp.metadata.Timestamp,
		Nodes:     make([]api.Node, len(gp.metadata.Nodes)),
		Shards:    make([]api.ShardInfo, len(gp.metadata.Shards)),
	}

	copy(metadata.Nodes, gp.metadata.Nodes)
	copy(metadata.Shards, gp.metadata.Shards)

	return metadata
}

// HandleMessage 处理接收到的 Gossip 消息
func (gp *GossipProtocol) HandleMessage(msg *GossipMessage) {
	// 检查消息是否过期
	if time.Since(msg.Timestamp) > MaxGossipAge {
		return
	}

	// 检查消息是否已经处理过
	msgID := fmt.Sprintf("%s-%d-%s", msg.SenderID, msg.Version, msg.Timestamp.Format(time.RFC3339Nano))

	gp.mu.Lock()
	if _, exists := gp.messageHistory[msgID]; exists {
		gp.mu.Unlock()
		return
	}
	gp.messageHistory[msgID] = time.Now()
	gp.mu.Unlock()

	// 处理不同类型的消息
	switch msg.Type {
	case NodeJoin:
		gp.handleNodeJoin(msg)
	case NodeLeave:
		gp.handleNodeLeave(msg)
	case MetadataUpdate:
		gp.handleMetadataUpdate(msg)
	case HealthCheck:
		gp.handleHealthCheck(msg)
	}

	// 继续传播消息（减少 TTL）
	go gp.forwardMessage(msg)
}

// gossipLoop 定期 Gossip 循环
func (gp *GossipProtocol) gossipLoop() {
	ticker := time.NewTicker(GossipInterval)
	defer ticker.Stop()

	for {
		select {
		case <-gp.ctx.Done():
			return
		case <-ticker.C:
			gp.performGossip()
		}
	}
}

// performGossip 执行一轮 Gossip
func (gp *GossipProtocol) performGossip() {
	// 发送健康检查消息
	msg := &GossipMessage{
		Type:      HealthCheck,
		SenderID:  gp.nodeID,
		Timestamp: time.Now(),
		Data: map[string]interface{}{
			"address": gp.address,
		},
		Version: 1,
	}

	gp.sendToRandomNodes(msg, FanoutFactor)
}

// broadcastMessage 广播消息到所有已知节点
func (gp *GossipProtocol) broadcastMessage(msg *GossipMessage) {
	gp.mu.RLock()
	nodes := make([]*NodeInfo, 0, len(gp.nodes))
	for _, node := range gp.nodes {
		if node.IsActive && node.ID != gp.nodeID {
			nodes = append(nodes, node)
		}
	}
	gp.mu.RUnlock()

	for _, node := range nodes {
		go gp.sendMessage(node.Address, msg)
	}
}

// sendToRandomNodes 发送消息到随机选择的节点
func (gp *GossipProtocol) sendToRandomNodes(msg *GossipMessage, count int) {
	gp.mu.RLock()
	nodes := make([]*NodeInfo, 0, len(gp.nodes))
	for _, node := range gp.nodes {
		if node.IsActive && node.ID != gp.nodeID {
			nodes = append(nodes, node)
		}
	}
	gp.mu.RUnlock()

	if len(nodes) == 0 {
		return
	}

	// 随机选择节点
	selected := make(map[int]bool)
	for i := 0; i < count && i < len(nodes); i++ {
		for {
			idx := rand.Intn(len(nodes))
			if !selected[idx] {
				selected[idx] = true
				go gp.sendMessage(nodes[idx].Address, msg)
				break
			}
		}
	}
}

// forwardMessage 转发消息
func (gp *GossipProtocol) forwardMessage(msg *GossipMessage) {
	// 简单的转发策略：发送给少数随机节点
	gp.sendToRandomNodes(msg, 2)
}

// sendMessage 发送消息到指定地址
func (gp *GossipProtocol) sendMessage(address string, msg *GossipMessage) {
	// 这里应该实现实际的网络发送逻辑
	// 为了简化，这里只是一个占位符
	fmt.Printf("Sending gossip message to %s: %+v\n", address, msg)
}

// handleNodeJoin 处理节点加入消息
func (gp *GossipProtocol) handleNodeJoin(msg *GossipMessage) {
	address, ok := msg.Data["address"].(string)
	if !ok {
		return
	}

	gp.mu.Lock()
	gp.nodes[msg.SenderID] = &NodeInfo{
		ID:       msg.SenderID,
		Address:  address,
		LastSeen: time.Now(),
		IsActive: true,
		Version:  msg.Version,
	}
	gp.mu.Unlock()

	if gp.onNodeJoin != nil {
		gp.onNodeJoin(msg.SenderID, address)
	}
}

// handleNodeLeave 处理节点离开消息
func (gp *GossipProtocol) handleNodeLeave(msg *GossipMessage) {
	gp.mu.Lock()
	if node, exists := gp.nodes[msg.SenderID]; exists {
		node.IsActive = false
		node.LastSeen = time.Now()
	}
	gp.mu.Unlock()

	if gp.onNodeLeave != nil {
		gp.onNodeLeave(msg.SenderID)
	}
}

// handleMetadataUpdate 处理元数据更新消息
func (gp *GossipProtocol) handleMetadataUpdate(msg *GossipMessage) {
	metadataStr, ok := msg.Data["metadata"].(string)
	if !ok {
		return
	}

	var metadata api.ClusterMetadata
	if err := json.Unmarshal([]byte(metadataStr), &metadata); err != nil {
		return
	}

	gp.mu.Lock()
	if metadata.Version > gp.metadata.Version {
		gp.metadata = &metadata
		gp.mu.Unlock()

		if gp.onMetadataUpdate != nil {
			gp.onMetadataUpdate(&metadata)
		}
	} else {
		gp.mu.Unlock()
	}
}

// handleHealthCheck 处理健康检查消息
func (gp *GossipProtocol) handleHealthCheck(msg *GossipMessage) {
	address, ok := msg.Data["address"].(string)
	if !ok {
		return
	}

	gp.mu.Lock()
	if node, exists := gp.nodes[msg.SenderID]; exists {
		node.LastSeen = time.Now()
		node.Address = address
		node.IsActive = true
	} else {
		gp.nodes[msg.SenderID] = &NodeInfo{
			ID:       msg.SenderID,
			Address:  address,
			LastSeen: time.Now(),
			IsActive: true,
			Version:  msg.Version,
		}
	}
	gp.mu.Unlock()
}

// cleanupLoop 清理过期消息和失效节点
func (gp *GossipProtocol) cleanupLoop() {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-gp.ctx.Done():
			return
		case <-ticker.C:
			gp.cleanup()
		}
	}
}

// cleanup 清理过期数据
func (gp *GossipProtocol) cleanup() {
	now := time.Now()

	gp.mu.Lock()
	defer gp.mu.Unlock()

	// 清理过期消息
	for msgID, timestamp := range gp.messageHistory {
		if now.Sub(timestamp) > MaxGossipAge {
			delete(gp.messageHistory, msgID)
		}
	}

	// 标记长时间未见的节点为非活跃
	for _, node := range gp.nodes {
		if now.Sub(node.LastSeen) > 3*GossipInterval {
			if node.IsActive {
				node.IsActive = false
				if gp.onNodeLeave != nil {
					go gp.onNodeLeave(node.ID)
				}
			}
		}
	}
}
