package storage

import (
	"io/ioutil"
	"os"
	"path/filepath"
	"sync"
)

// FilePersister 基于文件的持久化实现
type FilePersister struct {
	mu       sync.RWMutex
	dataDir  string
	filename string
}

// NewFilePersister 创建文件持久化器
func NewFilePersister(dataDir, nodeID string) *FilePersister {
	if err := os.MkdirAll(dataDir, 0755); err != nil {
		panic(err)
	}

	return &FilePersister{
		dataDir:  dataDir,
		filename: filepath.Join(dataDir, nodeID+".raft"),
	}
}

// SaveRaftState 保存Raft状态
func (fp *FilePersister) SaveRaftState(data []byte) error {
	fp.mu.Lock()
	defer fp.mu.Unlock()

	tempFile := fp.filename + ".tmp"
	if err := ioutil.WriteFile(tempFile, data, 0644); err != nil {
		return err
	}

	return os.Rename(tempFile, fp.filename)
}

// LoadRaftState 加载Raft状态
func (fp *FilePersister) LoadRaftState() ([]byte, error) {
	fp.mu.RLock()
	defer fp.mu.RUnlock()

	if _, err := os.Stat(fp.filename); os.IsNotExist(err) {
		return nil, nil
	}

	return ioutil.ReadFile(fp.filename)
}

// MemoryPersister 基于内存的持久化实现（用于测试）
type MemoryPersister struct {
	mu   sync.RWMutex
	data []byte
}

// NewMemoryPersister 创建内存持久化器
func NewMemoryPersister() *MemoryPersister {
	return &MemoryPersister{}
}

// SaveRaftState 保存Raft状态到内存
func (mp *MemoryPersister) SaveRaftState(data []byte) error {
	mp.mu.Lock()
	defer mp.mu.Unlock()

	mp.data = make([]byte, len(data))
	copy(mp.data, data)
	return nil
}

// LoadRaftState 从内存加载Raft状态
func (mp *MemoryPersister) LoadRaftState() ([]byte, error) {
	mp.mu.RLock()
	defer mp.mu.RUnlock()

	if mp.data == nil {
		return nil, nil
	}

	result := make([]byte, len(mp.data))
	copy(result, mp.data)
	return result, nil
}