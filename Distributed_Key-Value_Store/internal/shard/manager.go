package shard

import (
	"context"
	"fmt"
	"sync"
	"time"

	"distributed-kvstore/internal/consistent"
	"distributed-kvstore/internal/kvstore"
	"distributed-kvstore/internal/raft"
	"distributed-kvstore/pkg/api"
)

// ShardManager 分片管理器
type ShardManager struct {
	mu sync.RWMutex

	// 节点信息
	nodeID  api.NodeID
	address string

	// 分片信息
	shards   map[api.ShardID]*Shard
	hashRing *consistent.ConsistentHash

	// 集群元数据
	metadata *api.ClusterMetadata

	// 配置
	replicationFactor int

	// 上下文控制
	ctx    context.Context
	cancel context.CancelFunc
}

// Shard 表示一个分片
type Shard struct {
	ID       api.ShardID
	Store    *kvstore.KVStore
	Raft     *raft.Raft
	Nodes    []api.NodeID
	Leader   api.NodeID
	IsActive bool
}

// NewShardManager 创建分片管理器
func NewShardManager(nodeID api.NodeID, address string, replicationFactor int) *ShardManager {
	ctx, cancel := context.WithCancel(context.Background())

	sm := &ShardManager{
		nodeID:            nodeID,
		address:           address,
		shards:            make(map[api.ShardID]*Shard),
		hashRing:          consistent.New(150),
		replicationFactor: replicationFactor,
		ctx:               ctx,
		cancel:            cancel,
		metadata: &api.ClusterMetadata{
			Shards:    make([]api.ShardInfo, 0),
			Nodes:     make([]api.Node, 0),
			Version:   0,
			Timestamp: time.Now(),
		},
	}

	// 添加当前节点到集群
	sm.AddNode(nodeID, address)

	return sm
}

// AddNode 添加节点到集群
func (sm *ShardManager) AddNode(nodeID api.NodeID, address string) error {
	sm.mu.Lock()
	defer sm.mu.Unlock()

	// 添加到一致性哈希环
	sm.hashRing.AddNode(nodeID)

	// 更新元数据
	node := api.Node{
		ID:       nodeID,
		Address:  address,
		IsActive: true,
	}

	// 检查节点是否已存在
	found := false
	for i, existingNode := range sm.metadata.Nodes {
		if existingNode.ID == nodeID {
			sm.metadata.Nodes[i] = node
			found = true
			break
		}
	}

	if !found {
		sm.metadata.Nodes = append(sm.metadata.Nodes, node)
	}

	sm.metadata.Version++
	sm.metadata.Timestamp = time.Now()

	// 重新平衡分片
	return sm.rebalanceShards()
}

// RemoveNode 从集群中移除节点
func (sm *ShardManager) RemoveNode(nodeID api.NodeID) error {
	sm.mu.Lock()
	defer sm.mu.Unlock()

	// 从一致性哈希环中移除
	sm.hashRing.RemoveNode(nodeID)

	// 更新元数据
	for i, node := range sm.metadata.Nodes {
		if node.ID == nodeID {
			sm.metadata.Nodes[i].IsActive = false
			break
		}
	}

	sm.metadata.Version++
	sm.metadata.Timestamp = time.Now()

	// 重新平衡分片
	return sm.rebalanceShards()
}

// GetShard 根据键获取对应的分片
func (sm *ShardManager) GetShard(key string) (*Shard, error) {
	sm.mu.Lock()
	defer sm.mu.Unlock()

	// 使用一致性哈希找到负责的节点
	nodeID := sm.hashRing.GetNode(key)
	if nodeID == "" {
		return nil, fmt.Errorf("no available nodes")
	}

	// 为简化实现，如果没有分片，创建一个默认分片
	if len(sm.shards) == 0 {
		defaultShardID := api.ShardID(0)
		shard := &Shard{
			ID:       defaultShardID,
			Store:    kvstore.NewKVStore(),
			Raft:     nil, // 暂时不初始化Raft，用于测试
			Nodes:    []api.NodeID{sm.nodeID},
			Leader:   sm.nodeID,
			IsActive: true,
		}
		sm.shards[defaultShardID] = shard

		// 更新元数据
		sm.metadata.Shards = append(sm.metadata.Shards, api.ShardInfo{
			ID:     defaultShardID,
			Nodes:  []api.NodeID{sm.nodeID},
			Leader: sm.nodeID,
		})
	}

	// 返回第一个可用的分片
	for _, shard := range sm.shards {
		if shard.IsActive {
			return shard, nil
		}
	}

	return nil, fmt.Errorf("no active shard found for key: %s", key)
}

// GetShardByID 根据分片ID获取分片
func (sm *ShardManager) GetShardByID(shardID api.ShardID) (*Shard, bool) {
	sm.mu.RLock()
	defer sm.mu.RUnlock()

	shard, exists := sm.shards[shardID]
	return shard, exists
}

// GetAllShards 获取所有分片
func (sm *ShardManager) GetAllShards() []*Shard {
	sm.mu.RLock()
	defer sm.mu.RUnlock()

	shards := make([]*Shard, 0, len(sm.shards))
	for _, shard := range sm.shards {
		shards = append(shards, shard)
	}
	return shards
}

// ProcessRequest 处理键值请求
func (sm *ShardManager) ProcessRequest(req api.KVRequest) (api.KVResponse, error) {
	// 找到负责的分片
	shard, err := sm.GetShard(req.Key)
	if err != nil {
		return api.KVResponse{
			Success:   false,
			Error:     err.Error(),
			Timestamp: time.Now(),
		}, err
	}

	// 检查是否是本地分片
	isLocal := false
	for _, nodeID := range shard.Nodes {
		if nodeID == sm.nodeID {
			isLocal = true
			break
		}
	}

	if !isLocal {
		return api.KVResponse{
			Success:   false,
			Error:     "request should be forwarded to appropriate shard",
			Timestamp: time.Now(),
		}, fmt.Errorf("not local shard")
	}

	// 对于写操作，需要通过 Raft 达成共识
	if req.Type == api.PUT || req.Type == api.DELETE {
		// 如果Raft未初始化，直接在本地存储执行操作（用于测试）
		if shard.Raft == nil {
			response := shard.Store.Apply(req)
			return response, nil
		}

		// 提交到 Raft
		index, term, isLeader := shard.Raft.Start(req)
		if !isLeader {
			return api.KVResponse{
				Success:   false,
				Error:     "not leader",
				Timestamp: time.Now(),
			}, fmt.Errorf("not leader")
		}

		// 等待命令被应用（简化实现，实际应该有超时和错误处理）
		// 这里返回成功，实际的应用会通过 applyCh 异步处理
		return api.KVResponse{
			Success:   true,
			Value:     fmt.Sprintf("committed at index %d, term %d", index, term),
			Timestamp: time.Now(),
		}, nil
	}

	// 对于读操作，直接从本地存储读取
	return shard.Store.Apply(req), nil
}

// GetMetadata 获取集群元数据
func (sm *ShardManager) GetMetadata() *api.ClusterMetadata {
	sm.mu.RLock()
	defer sm.mu.RUnlock()

	// 深拷贝元数据
	metadata := &api.ClusterMetadata{
		Version:   sm.metadata.Version,
		Timestamp: sm.metadata.Timestamp,
		Nodes:     make([]api.Node, len(sm.metadata.Nodes)),
		Shards:    make([]api.ShardInfo, len(sm.metadata.Shards)),
	}

	copy(metadata.Nodes, sm.metadata.Nodes)
	copy(metadata.Shards, sm.metadata.Shards)

	return metadata
}

// UpdateMetadata 更新集群元数据
func (sm *ShardManager) UpdateMetadata(metadata *api.ClusterMetadata) error {
	sm.mu.Lock()
	defer sm.mu.Unlock()

	// 只接受更新的版本
	if metadata.Version <= sm.metadata.Version {
		return fmt.Errorf("metadata version too old")
	}

	sm.metadata = metadata

	// 根据新的元数据重新配置分片
	return sm.reconfigureShards()
}

// Stop 停止分片管理器
func (sm *ShardManager) Stop() {
	sm.cancel()

	sm.mu.Lock()
	defer sm.mu.Unlock()

	// 停止所有 Raft 实例
	for _, shard := range sm.shards {
		if shard.Raft != nil {
			shard.Raft.Stop()
		}
	}
}

// rebalanceShards 重新平衡分片
func (sm *ShardManager) rebalanceShards() error {
	// 获取新的分片信息
	shardInfos := sm.hashRing.GetShardInfo()

	// 更新元数据中的分片信息
	sm.metadata.Shards = shardInfos

	// 重新配置分片
	return sm.reconfigureShards()
}

// reconfigureShards 重新配置分片
func (sm *ShardManager) reconfigureShards() error {
	// 这里应该实现分片的重新配置逻辑
	// 包括创建新分片、迁移数据、启动/停止 Raft 实例等
	// 为了简化，这里只是一个占位符实现

	for _, shardInfo := range sm.metadata.Shards {
		// 检查是否需要参与这个分片
		shouldParticipate := false
		for _, nodeID := range shardInfo.Nodes {
			if nodeID == sm.nodeID {
				shouldParticipate = true
				break
			}
		}

		if shouldParticipate {
			// 如果分片不存在，创建它
			if _, exists := sm.shards[shardInfo.ID]; !exists {
				shard := &Shard{
					ID:       shardInfo.ID,
					Store:    kvstore.NewKVStore(),
					Nodes:    shardInfo.Nodes,
					Leader:   shardInfo.Leader,
					IsActive: true,
				}

				// 这里应该初始化 Raft 实例
				// 为了简化，暂时不实现

				sm.shards[shardInfo.ID] = shard
			}
		} else {
			// 如果不应该参与这个分片，移除它
			if shard, exists := sm.shards[shardInfo.ID]; exists {
				if shard.Raft != nil {
					shard.Raft.Stop()
				}
				delete(sm.shards, shardInfo.ID)
			}
		}
	}

	return nil
}
