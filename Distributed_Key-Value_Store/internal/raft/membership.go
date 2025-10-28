package raft

import (
	"fmt"
	"sync"
	"time"

	"distributed-kvstore/pkg/api"
)

// ConfigChangeType 配置变更类型
type ConfigChangeType int

const (
	AddNode ConfigChangeType = iota
	RemoveNode
)

// ConfigChange 配置变更请求
type ConfigChange struct {
	Type    ConfigChangeType `json:"type"`
	NodeID  api.NodeID       `json:"node_id"`
	Address string           `json:"address,omitempty"`
}

// ConfigChangeResponse 配置变更响应
type ConfigChangeResponse struct {
	Success bool   `json:"success"`
	Error   string `json:"error,omitempty"`
}

// MembershipManager 成员变更管理器
type MembershipManager struct {
	raft             *Raft
	nodeAddresses    map[api.NodeID]string
	pendingChanges   map[string]*ConfigChange
	changeInProgress bool
	mu               sync.RWMutex

	// 配置变更超时
	changeTimeout time.Duration
}

// NewMembershipManager 创建成员变更管理器
func NewMembershipManager(raft *Raft) *MembershipManager {
	return &MembershipManager{
		raft:           raft,
		nodeAddresses:  make(map[api.NodeID]string),
		pendingChanges: make(map[string]*ConfigChange),
		changeTimeout:  30 * time.Second,
	}
}

// SetNodeAddress 设置节点地址
func (mm *MembershipManager) SetNodeAddress(nodeID api.NodeID, address string) {
	mm.mu.Lock()
	defer mm.mu.Unlock()
	mm.nodeAddresses[nodeID] = address
}

// ProposeConfigChange 提议配置变更
func (mm *MembershipManager) ProposeConfigChange(change *ConfigChange) (*ConfigChangeResponse, error) {
	mm.mu.Lock()
	defer mm.mu.Unlock()

	// 检查是否为Leader
	if mm.raft.state != api.Leader {
		return &ConfigChangeResponse{
			Success: false,
			Error:   "only leader can propose config changes",
		}, nil
	}

	// 检查是否有正在进行的配置变更
	if mm.changeInProgress {
		return &ConfigChangeResponse{
			Success: false,
			Error:   "another config change is in progress",
		}, nil
	}

	// 验证配置变更
	if err := mm.validateConfigChange(change); err != nil {
		return &ConfigChangeResponse{
			Success: false,
			Error:   err.Error(),
		}, nil
	}

	// 创建配置变更日志条目
	entry := api.RaftLogEntry{
		Term:      mm.raft.currentTerm,
		Index:     mm.raft.getLastLogIndex() + 1,
		Command:   api.KVRequest{Type: api.PUT, Key: "config_change", Value: fmt.Sprintf("%d:%s:%s", change.Type, change.NodeID, change.Address)},
		Timestamp: time.Now(),
	}

	// 添加到日志
	mm.raft.mu.Lock()
	mm.raft.log = append(mm.raft.log, entry)
	mm.raft.persist()
	mm.raft.mu.Unlock()

	// 标记配置变更正在进行
	mm.changeInProgress = true
	changeID := fmt.Sprintf("%d-%d", entry.Term, entry.Index)
	mm.pendingChanges[changeID] = change

	// 启动配置变更处理
	go mm.processConfigChange(changeID, &entry)

	return &ConfigChangeResponse{Success: true}, nil
}

// validateConfigChange 验证配置变更
func (mm *MembershipManager) validateConfigChange(change *ConfigChange) error {
	switch change.Type {
	case AddNode:
		if change.NodeID == "" {
			return fmt.Errorf("node ID cannot be empty")
		}
		if change.Address == "" {
			return fmt.Errorf("node address cannot be empty")
		}

		// 检查节点是否已存在
		mm.raft.mu.RLock()
		for _, peerID := range mm.raft.peers {
			if peerID == change.NodeID {
				mm.raft.mu.RUnlock()
				return fmt.Errorf("node %s already exists", change.NodeID)
			}
		}
		if mm.raft.id == change.NodeID {
			mm.raft.mu.RUnlock()
			return fmt.Errorf("node %s already exists", change.NodeID)
		}
		mm.raft.mu.RUnlock()

	case RemoveNode:
		if change.NodeID == "" {
			return fmt.Errorf("node ID cannot be empty")
		}

		// 检查节点是否存在
		mm.raft.mu.RLock()
		found := false
		for _, peerID := range mm.raft.peers {
			if peerID == change.NodeID {
				found = true
				break
			}
		}
		mm.raft.mu.RUnlock()

		if !found {
			return fmt.Errorf("node %s does not exist", change.NodeID)
		}

		// 不能移除自己
		if change.NodeID == mm.raft.id {
			return fmt.Errorf("cannot remove self")
		}

		// 检查是否会导致集群失去多数
		mm.raft.mu.RLock()
		nodeCount := len(mm.raft.peers) + 1 // +1 for self
		mm.raft.mu.RUnlock()

		if nodeCount <= 1 {
			return fmt.Errorf("cannot remove node from single-node cluster")
		}

		if (nodeCount-1)/2 < nodeCount/2 {
			return fmt.Errorf("removing node would lose majority")
		}

	default:
		return fmt.Errorf("unknown config change type: %d", change.Type)
	}

	return nil
}

// processConfigChange 处理配置变更
func (mm *MembershipManager) processConfigChange(changeID string, entry *api.RaftLogEntry) {
	defer func() {
		mm.mu.Lock()
		mm.changeInProgress = false
		delete(mm.pendingChanges, changeID)
		mm.mu.Unlock()
	}()

	// 等待日志条目被提交
	timeout := time.After(mm.changeTimeout)
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-timeout:
			// 配置变更超时
			return

		case <-ticker.C:
			mm.raft.mu.RLock()
			committed := mm.raft.commitIndex >= entry.Index
			mm.raft.mu.RUnlock()

			if committed {
				// 应用配置变更
				mm.applyConfigChange(entry)
				return
			}
		}
	}
}

// applyConfigChange 应用配置变更
func (mm *MembershipManager) applyConfigChange(entry *api.RaftLogEntry) {
	// 从日志条目中解析配置变更
	// 这里简化处理，实际应该有更好的序列化方式
	changeID := fmt.Sprintf("%d-%d", entry.Term, entry.Index)

	mm.mu.RLock()
	change, exists := mm.pendingChanges[changeID]
	mm.mu.RUnlock()

	if !exists {
		return
	}

	mm.raft.mu.Lock()
	defer mm.raft.mu.Unlock()

	switch change.Type {
	case AddNode:
		// 添加新节点到peers列表
		mm.raft.peers = append(mm.raft.peers, change.NodeID)

		// 设置节点地址
		mm.mu.Lock()
		mm.nodeAddresses[change.NodeID] = change.Address
		mm.mu.Unlock()

		// 更新传输层
		if transport, ok := mm.raft.transport.(*HTTPTransport); ok {
			nodeAddrs := make(map[api.NodeID]string)
			mm.mu.RLock()
			for nodeID, addr := range mm.nodeAddresses {
				nodeAddrs[nodeID] = addr
			}
			mm.mu.RUnlock()
			transport.UpdateNodeAddrs(nodeAddrs)
		}

		// 如果是Leader，初始化新节点的状态
		if mm.raft.state == api.Leader {
			if mm.raft.nextIndex == nil {
				mm.raft.nextIndex = make(map[api.NodeID]uint64)
			}
			if mm.raft.matchIndex == nil {
				mm.raft.matchIndex = make(map[api.NodeID]uint64)
			}
			mm.raft.nextIndex[change.NodeID] = mm.raft.getLastLogIndex() + 1
			mm.raft.matchIndex[change.NodeID] = 0
		}

	case RemoveNode:
		// 从peers列表中移除节点
		newPeers := make([]api.NodeID, 0, len(mm.raft.peers)-1)
		for _, peerID := range mm.raft.peers {
			if peerID != change.NodeID {
				newPeers = append(newPeers, peerID)
			}
		}
		mm.raft.peers = newPeers

		// 移除节点地址
		mm.mu.Lock()
		delete(mm.nodeAddresses, change.NodeID)
		mm.mu.Unlock()

		// 更新传输层
		if transport, ok := mm.raft.transport.(*HTTPTransport); ok {
			nodeAddrs := make(map[api.NodeID]string)
			mm.mu.RLock()
			for nodeID, addr := range mm.nodeAddresses {
				nodeAddrs[nodeID] = addr
			}
			mm.mu.RUnlock()
			transport.UpdateNodeAddrs(nodeAddrs)
		}

		// 如果是Leader，清理节点状态
		if mm.raft.state == api.Leader {
			if mm.raft.nextIndex != nil {
				delete(mm.raft.nextIndex, change.NodeID)
			}
			if mm.raft.matchIndex != nil {
				delete(mm.raft.matchIndex, change.NodeID)
			}
		}
	}

	// 持久化状态
	mm.raft.persist()
}

// GetPendingChanges 获取待处理的配置变更
func (mm *MembershipManager) GetPendingChanges() map[string]*ConfigChange {
	mm.mu.RLock()
	defer mm.mu.RUnlock()

	result := make(map[string]*ConfigChange)
	for id, change := range mm.pendingChanges {
		result[id] = change
	}
	return result
}

// IsChangeInProgress 检查是否有配置变更正在进行
func (mm *MembershipManager) IsChangeInProgress() bool {
	mm.mu.RLock()
	defer mm.mu.RUnlock()
	return mm.changeInProgress
}

// AddNode 添加节点的便捷方法
func (mm *MembershipManager) AddNode(nodeID api.NodeID, address string) (*ConfigChangeResponse, error) {
	change := &ConfigChange{
		Type:    AddNode,
		NodeID:  nodeID,
		Address: address,
	}
	return mm.ProposeConfigChange(change)
}

// RemoveNode 移除节点的便捷方法
func (mm *MembershipManager) RemoveNode(nodeID api.NodeID) (*ConfigChangeResponse, error) {
	change := &ConfigChange{
		Type:   RemoveNode,
		NodeID: nodeID,
	}
	return mm.ProposeConfigChange(change)
}

// GetClusterSize 获取集群大小
func (mm *MembershipManager) GetClusterSize() int {
	mm.raft.mu.RLock()
	defer mm.raft.mu.RUnlock()
	return len(mm.raft.peers) + 1 // +1 for self
}

// GetNodes 获取所有节点
func (mm *MembershipManager) GetNodes() []api.NodeID {
	mm.raft.mu.RLock()
	defer mm.raft.mu.RUnlock()

	nodes := make([]api.NodeID, 0, len(mm.raft.peers)+1)
	nodes = append(nodes, mm.raft.id)
	nodes = append(nodes, mm.raft.peers...)
	return nodes
}

// GetNodeAddresses 获取所有节点地址
func (mm *MembershipManager) GetNodeAddresses() map[api.NodeID]string {
	mm.mu.RLock()
	defer mm.mu.RUnlock()

	result := make(map[api.NodeID]string)
	for nodeID, addr := range mm.nodeAddresses {
		result[nodeID] = addr
	}
	return result
}

// IsNodeInCluster 检查节点是否在集群中
func (mm *MembershipManager) IsNodeInCluster(nodeID api.NodeID) bool {
	mm.raft.mu.RLock()
	defer mm.raft.mu.RUnlock()

	if mm.raft.id == nodeID {
		return true
	}

	for _, peerID := range mm.raft.peers {
		if peerID == nodeID {
			return true
		}
	}
	return false
}
