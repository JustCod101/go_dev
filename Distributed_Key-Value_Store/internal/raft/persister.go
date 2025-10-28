package raft

import (
	"encoding/json"
	"os"
	"path/filepath"
	"sync"

	"distributed-kvstore/pkg/api"
)

// FilePersister 基于文件的持久化实现
type FilePersister struct {
	mu       sync.RWMutex
	dataDir  string
	filename string
}

// PersistentState 持久化状态结构
type PersistentState struct {
	CurrentTerm uint64             `json:"current_term"`
	VotedFor    api.NodeID         `json:"voted_for"`
	Log         []api.RaftLogEntry `json:"log"`
}

// NewFilePersister 创建文件持久化器
func NewFilePersister(dataDir string, nodeID api.NodeID) *FilePersister {
	// 确保数据目录存在
	os.MkdirAll(dataDir, 0755)

	filename := filepath.Join(dataDir, string(nodeID)+".json")

	return &FilePersister{
		dataDir:  dataDir,
		filename: filename,
	}
}

// SaveState 保存状态到文件
func (fp *FilePersister) SaveState(term uint64, votedFor api.NodeID, log []api.RaftLogEntry) error {
	fp.mu.Lock()
	defer fp.mu.Unlock()

	state := PersistentState{
		CurrentTerm: term,
		VotedFor:    votedFor,
		Log:         log,
	}

	data, err := json.MarshalIndent(state, "", "  ")
	if err != nil {
		return err
	}

	// 写入临时文件，然后原子性地重命名
	tempFile := fp.filename + ".tmp"
	err = os.WriteFile(tempFile, data, 0644)
	if err != nil {
		return err
	}

	return os.Rename(tempFile, fp.filename)
}

// LoadState 从文件加载状态
func (fp *FilePersister) LoadState() (uint64, api.NodeID, []api.RaftLogEntry, error) {
	fp.mu.RLock()
	defer fp.mu.RUnlock()

	data, err := os.ReadFile(fp.filename)
	if err != nil {
		if os.IsNotExist(err) {
			// 文件不存在，返回初始状态
			return 0, "", nil, nil
		}
		return 0, "", nil, err
	}

	var state PersistentState
	err = json.Unmarshal(data, &state)
	if err != nil {
		return 0, "", nil, err
	}

	return state.CurrentTerm, state.VotedFor, state.Log, nil
}

// MemoryPersister 基于内存的持久化实现（用于测试）
type MemoryPersister struct {
	mu          sync.RWMutex
	currentTerm uint64
	votedFor    api.NodeID
	log         []api.RaftLogEntry
}

// NewMemoryPersister 创建内存持久化器
func NewMemoryPersister() *MemoryPersister {
	return &MemoryPersister{
		log: make([]api.RaftLogEntry, 0),
	}
}

// SaveState 保存状态到内存
func (mp *MemoryPersister) SaveState(term uint64, votedFor api.NodeID, log []api.RaftLogEntry) error {
	mp.mu.Lock()
	defer mp.mu.Unlock()

	mp.currentTerm = term
	mp.votedFor = votedFor

	// 深拷贝日志
	mp.log = make([]api.RaftLogEntry, len(log))
	copy(mp.log, log)

	return nil
}

// LoadState 从内存加载状态
func (mp *MemoryPersister) LoadState() (uint64, api.NodeID, []api.RaftLogEntry, error) {
	mp.mu.RLock()
	defer mp.mu.RUnlock()

	// 深拷贝日志
	log := make([]api.RaftLogEntry, len(mp.log))
	copy(log, mp.log)

	return mp.currentTerm, mp.votedFor, log, nil
}
