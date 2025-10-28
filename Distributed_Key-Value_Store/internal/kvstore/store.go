package kvstore

import (
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"distributed-kvstore/pkg/api"
)

// KVStore 键值存储
type KVStore struct {
	mu   sync.RWMutex
	data map[string]string
}

// NewKVStore 创建新的键值存储
func NewKVStore() *KVStore {
	return &KVStore{
		data: make(map[string]string),
	}
}

// Get 获取值
func (kv *KVStore) Get(key string) (string, bool) {
	kv.mu.RLock()
	defer kv.mu.RUnlock()

	value, exists := kv.data[key]
	return value, exists
}

// Put 设置值
func (kv *KVStore) Put(key, value string) {
	kv.mu.Lock()
	defer kv.mu.Unlock()

	kv.data[key] = value
}

// Delete 删除键
func (kv *KVStore) Delete(key string) bool {
	kv.mu.Lock()
	defer kv.mu.Unlock()

	_, exists := kv.data[key]
	if exists {
		delete(kv.data, key)
	}
	return exists
}

// Keys 获取所有键
func (kv *KVStore) Keys() []string {
	kv.mu.RLock()
	defer kv.mu.RUnlock()

	keys := make([]string, 0, len(kv.data))
	for key := range kv.data {
		keys = append(keys, key)
	}
	return keys
}

// Size 获取存储大小
func (kv *KVStore) Size() int {
	kv.mu.RLock()
	defer kv.mu.RUnlock()

	return len(kv.data)
}

// Snapshot 创建快照
func (kv *KVStore) Snapshot() map[string]string {
	kv.mu.RLock()
	defer kv.mu.RUnlock()

	snapshot := make(map[string]string, len(kv.data))
	for key, value := range kv.data {
		snapshot[key] = value
	}
	return snapshot
}

// Restore 从快照恢复
func (kv *KVStore) Restore(snapshot map[string]string) {
	kv.mu.Lock()
	defer kv.mu.Unlock()

	kv.data = make(map[string]string, len(snapshot))
	for key, value := range snapshot {
		kv.data[key] = value
	}
}

// Apply 应用命令
func (kv *KVStore) Apply(command api.KVRequest) api.KVResponse {
	response := api.KVResponse{
		Timestamp: time.Now(),
	}

	switch command.Type {
	case api.GET:
		value, exists := kv.Get(command.Key)
		if exists {
			response.Success = true
			response.Value = value
		} else {
			response.Success = false
			response.Error = "key not found"
		}

	case api.PUT:
		kv.Put(command.Key, command.Value)
		response.Success = true

	case api.DELETE:
		exists := kv.Delete(command.Key)
		response.Success = exists
		if !exists {
			response.Error = "key not found"
		}

	default:
		response.Success = false
		response.Error = "unknown command type"
	}

	return response
}

// Marshal 序列化存储内容
func (kv *KVStore) Marshal() ([]byte, error) {
	kv.mu.RLock()
	defer kv.mu.RUnlock()

	return json.Marshal(kv.data)
}

// Unmarshal 反序列化存储内容
func (kv *KVStore) Unmarshal(data []byte) error {
	kv.mu.Lock()
	defer kv.mu.Unlock()

	return json.Unmarshal(data, &kv.data)
}

// GetRange 获取指定范围的键值对
func (kv *KVStore) GetRange(startKey, endKey string) map[string]string {
	kv.mu.RLock()
	defer kv.mu.RUnlock()

	result := make(map[string]string)
	for key, value := range kv.data {
		if key >= startKey && key <= endKey {
			result[key] = value
		}
	}
	return result
}

// DeleteRange 删除指定范围的键值对
func (kv *KVStore) DeleteRange(startKey, endKey string) int {
	kv.mu.Lock()
	defer kv.mu.Unlock()

	count := 0
	for key := range kv.data {
		if key >= startKey && key <= endKey {
			delete(kv.data, key)
			count++
		}
	}
	return count
}

// Stats 获取存储统计信息
func (kv *KVStore) Stats() map[string]interface{} {
	kv.mu.RLock()
	defer kv.mu.RUnlock()

	totalSize := 0
	for key, value := range kv.data {
		totalSize += len(key) + len(value)
	}

	return map[string]interface{}{
		"key_count":  len(kv.data),
		"total_size": totalSize,
	}
}

// String 返回存储的字符串表示
func (kv *KVStore) String() string {
	kv.mu.RLock()
	defer kv.mu.RUnlock()

	return fmt.Sprintf("KVStore{size: %d}", len(kv.data))
}
