package consistent

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"sort"
	"sync"

	"distributed-kvstore/pkg/api"
)

const (
	// DefaultVirtualNodes 默认虚拟节点数量
	DefaultVirtualNodes = 150
)

// ConsistentHash 一致性哈希环
type ConsistentHash struct {
	mu           sync.RWMutex
	virtualNodes int
	hashRing     []uint64
	nodeMap      map[uint64]api.NodeID
	nodes        map[api.NodeID]bool
}

// New 创建新的一致性哈希实例
func New(virtualNodes int) *ConsistentHash {
	if virtualNodes <= 0 {
		virtualNodes = DefaultVirtualNodes
	}

	return &ConsistentHash{
		virtualNodes: virtualNodes,
		hashRing:     make([]uint64, 0),
		nodeMap:      make(map[uint64]api.NodeID),
		nodes:        make(map[api.NodeID]bool),
	}
}

// AddNode 添加节点到哈希环
func (ch *ConsistentHash) AddNode(nodeID api.NodeID) {
	ch.mu.Lock()
	defer ch.mu.Unlock()

	if ch.nodes[nodeID] {
		return // 节点已存在
	}

	ch.nodes[nodeID] = true

	// 为每个节点创建虚拟节点
	for i := 0; i < ch.virtualNodes; i++ {
		virtualKey := fmt.Sprintf("%s#%d", nodeID, i)
		hash := ch.hash(virtualKey)
		ch.hashRing = append(ch.hashRing, hash)
		ch.nodeMap[hash] = nodeID
	}

	// 保持哈希环有序
	sort.Slice(ch.hashRing, func(i, j int) bool {
		return ch.hashRing[i] < ch.hashRing[j]
	})
}

// RemoveNode 从哈希环中移除节点
func (ch *ConsistentHash) RemoveNode(nodeID api.NodeID) {
	ch.mu.Lock()
	defer ch.mu.Unlock()

	if !ch.nodes[nodeID] {
		return // 节点不存在
	}

	delete(ch.nodes, nodeID)

	// 移除所有虚拟节点
	newHashRing := make([]uint64, 0)
	for _, hash := range ch.hashRing {
		if ch.nodeMap[hash] != nodeID {
			newHashRing = append(newHashRing, hash)
		} else {
			delete(ch.nodeMap, hash)
		}
	}

	ch.hashRing = newHashRing
}

// GetNode 根据键获取对应的节点
func (ch *ConsistentHash) GetNode(key string) api.NodeID {
	ch.mu.RLock()
	defer ch.mu.RUnlock()

	if len(ch.hashRing) == 0 {
		return ""
	}

	hash := ch.hash(key)

	// 使用二分查找找到第一个大于等于 hash 的节点
	idx := sort.Search(len(ch.hashRing), func(i int) bool {
		return ch.hashRing[i] >= hash
	})

	// 如果没有找到，则使用第一个节点（环形结构）
	if idx == len(ch.hashRing) {
		idx = 0
	}

	return ch.nodeMap[ch.hashRing[idx]]
}

// GetNodes 获取键对应的 N 个节点（用于复制）
func (ch *ConsistentHash) GetNodes(key string, n int) []api.NodeID {
	ch.mu.RLock()
	defer ch.mu.RUnlock()

	if len(ch.hashRing) == 0 || n <= 0 {
		return nil
	}

	hash := ch.hash(key)
	nodes := make([]api.NodeID, 0, n)
	nodeSet := make(map[api.NodeID]bool)

	// 找到起始位置
	idx := sort.Search(len(ch.hashRing), func(i int) bool {
		return ch.hashRing[i] >= hash
	})

	// 从起始位置开始，顺时针查找 n 个不同的节点
	for len(nodes) < n && len(nodeSet) < len(ch.nodes) {
		if idx >= len(ch.hashRing) {
			idx = 0
		}

		nodeID := ch.nodeMap[ch.hashRing[idx]]
		if !nodeSet[nodeID] {
			nodes = append(nodes, nodeID)
			nodeSet[nodeID] = true
		}

		idx++
	}

	return nodes
}

// GetAllNodes 获取所有节点
func (ch *ConsistentHash) GetAllNodes() []api.NodeID {
	ch.mu.RLock()
	defer ch.mu.RUnlock()

	nodes := make([]api.NodeID, 0, len(ch.nodes))
	for nodeID := range ch.nodes {
		nodes = append(nodes, nodeID)
	}

	return nodes
}

// GetShardInfo 获取分片信息
func (ch *ConsistentHash) GetShardInfo() []api.ShardInfo {
	ch.mu.RLock()
	defer ch.mu.RUnlock()

	if len(ch.hashRing) == 0 {
		return nil
	}

	shards := make([]api.ShardInfo, 0)
	nodeShards := make(map[api.NodeID]*api.ShardInfo)

	// 为每个节点创建分片信息
	for i, hash := range ch.hashRing {
		nodeID := ch.nodeMap[hash]

		var startHash uint64
		if i == 0 {
			startHash = ch.hashRing[len(ch.hashRing)-1] + 1
		} else {
			startHash = ch.hashRing[i-1] + 1
		}

		if shard, exists := nodeShards[nodeID]; exists {
			// 扩展现有分片的范围
			if startHash < shard.StartHash {
				shard.StartHash = startHash
			}
			if hash > shard.EndHash {
				shard.EndHash = hash
			}
		} else {
			// 创建新分片
			nodeShards[nodeID] = &api.ShardInfo{
				ID:        api.ShardID(hash),
				StartHash: startHash,
				EndHash:   hash,
				Nodes:     []api.NodeID{nodeID},
				Leader:    nodeID,
			}
		}
	}

	// 转换为切片
	for _, shard := range nodeShards {
		shards = append(shards, *shard)
	}

	return shards
}

// hash 计算字符串的哈希值
func (ch *ConsistentHash) hash(key string) uint64 {
	h := sha256.Sum256([]byte(key))
	return binary.BigEndian.Uint64(h[:8])
}
