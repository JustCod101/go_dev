package master

import (
	"context"
	"fmt"
	"log"
	"net"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/timestamppb"

	"mini-gfs/internal/common"
	pb "mini-gfs/proto/mini-gfs/proto/gfs"
)

// MasterConfig 配置结构
type MasterConfig struct {
	Port              int
	ReplicationFactor int
	HeartbeatInterval time.Duration
	LeaseTimeout      time.Duration
}

// Master 表示 GFS Master 节点
type Master struct {
	pb.UnimplementedMasterServiceServer
	
	config       *MasterConfig
	mu           sync.RWMutex
	files        map[string]*common.FileInfo        // 文件名 -> 文件信息
	chunks       map[common.ChunkHandle]*common.ChunkInfo // Chunk 句柄 -> Chunk 信息
	chunkservers map[common.ServerID]*common.ChunkserverInfo // 服务器 ID -> 服务器信息
	leases       map[common.ChunkHandle]*common.Lease // Chunk 句柄 -> 租约信息
	nextChunkHandle common.ChunkHandle
	nextLeaseID     common.LeaseID
	grpcServer      *grpc.Server
	listener        net.Listener
}

// NewMaster 创建新的 Master 实例
func NewMaster(config *MasterConfig) *Master {
	if config == nil {
		config = &MasterConfig{
			Port:              common.MasterPort,
			ReplicationFactor: common.DefaultReplicationFactor,
			HeartbeatInterval: common.HeartbeatInterval,
			LeaseTimeout:      common.LeaseTimeout,
		}
	}

	return &Master{
		config:          config,
		files:           make(map[string]*common.FileInfo),
		chunks:          make(map[common.ChunkHandle]*common.ChunkInfo),
		chunkservers:    make(map[common.ServerID]*common.ChunkserverInfo),
		leases:          make(map[common.ChunkHandle]*common.Lease),
		nextChunkHandle: 1,
		nextLeaseID:     1,
	}
}

// Start 启动 Master 服务
func (m *Master) Start() error {
	// 创建监听器
	lis, err := net.Listen("tcp", fmt.Sprintf(":%d", m.config.Port))
	if err != nil {
		return fmt.Errorf("failed to listen: %v", err)
	}
	m.listener = lis

	// 创建 gRPC 服务器
	m.grpcServer = grpc.NewServer()
	pb.RegisterMasterServiceServer(m.grpcServer, m)

	log.Printf("Master server starting on port %d", m.config.Port)

	// 启动后台任务
	go m.backgroundTasks()

	// 启动 gRPC 服务器
	return m.grpcServer.Serve(m.listener)
}

// Stop 停止 Master 服务
func (m *Master) Stop() {
	if m.grpcServer != nil {
		m.grpcServer.GracefulStop()
	}
	if m.listener != nil {
		m.listener.Close()
	}
}

// backgroundTasks 运行后台任务
func (m *Master) backgroundTasks() {
	ticker := time.NewTicker(common.HeartbeatInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			m.checkChunkserverHealth()
			m.cleanupExpiredLeases()
			m.checkReplication()
		}
	}
}

// GetFileInfo 获取文件信息
func (m *Master) GetFileInfo(ctx context.Context, req *pb.GetFileInfoRequest) (*pb.GetFileInfoResponse, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	fileInfo, exists := m.files[req.Filename]
	if !exists {
		return &pb.GetFileInfoResponse{
			Exists:       false,
			ErrorMessage: "File not found",
		}, nil
	}

	// 转换 ChunkHandle 切片
	chunks := make([]*pb.ChunkHandle, len(fileInfo.Chunks))
	for i, handle := range fileInfo.Chunks {
		chunks[i] = &pb.ChunkHandle{Handle: uint64(handle)}
	}

	return &pb.GetFileInfoResponse{
		Exists:    true,
		Size:      fileInfo.Size,
		Chunks:    chunks,
		CreatedAt: timestamppb.New(fileInfo.CreatedAt),
		UpdatedAt: timestamppb.New(fileInfo.UpdatedAt),
	}, nil
}

// CreateFile 创建文件
func (m *Master) CreateFile(ctx context.Context, req *pb.CreateFileRequest) (*pb.CreateFileResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	// 检查文件是否已存在
	if _, exists := m.files[req.Filename]; exists {
		return &pb.CreateFileResponse{
			Success:      false,
			ErrorMessage: "File already exists",
		}, nil
	}

	// 创建文件信息
	now := time.Now()
	fileInfo := &common.FileInfo{
		Name:      req.Filename,
		Size:      0,
		Chunks:    make([]common.ChunkHandle, 0),
		CreatedAt: now,
		UpdatedAt: now,
	}

	m.files[req.Filename] = fileInfo

	log.Printf("Created file: %s", req.Filename)

	return &pb.CreateFileResponse{
		Success: true,
	}, nil
}

// DeleteFile 删除文件
func (m *Master) DeleteFile(ctx context.Context, req *pb.DeleteFileRequest) (*pb.DeleteFileResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	fileInfo, exists := m.files[req.Filename]
	if !exists {
		return &pb.DeleteFileResponse{
			Success:      false,
			ErrorMessage: "File not found",
		}, nil
	}

	// 删除文件的所有 Chunks
	for _, chunkHandle := range fileInfo.Chunks {
		delete(m.chunks, chunkHandle)
		delete(m.leases, chunkHandle)
	}

	// 删除文件记录
	delete(m.files, req.Filename)

	log.Printf("Deleted file: %s", req.Filename)

	return &pb.DeleteFileResponse{
		Success: true,
	}, nil
}

// GetChunkLocations 获取 Chunk 位置信息
func (m *Master) GetChunkLocations(ctx context.Context, req *pb.GetChunkLocationsRequest) (*pb.GetChunkLocationsResponse, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	chunkHandle := common.ChunkHandle(req.ChunkHandle.Handle)
	chunkInfo, exists := m.chunks[chunkHandle]
	if !exists {
		return &pb.GetChunkLocationsResponse{
			ErrorMessage: "Chunk not found",
		}, nil
	}

	// 构建位置信息
	locations := make([]*pb.ServerInfo, len(chunkInfo.Locations))
	for i, serverID := range chunkInfo.Locations {
		if server, ok := m.chunkservers[serverID]; ok {
			locations[i] = &pb.ServerInfo{
				Id:      string(serverID),
				Address: server.Address,
				Port:    int32(server.Port),
			}
		}
	}

	var primary *pb.ServerInfo
	if server, ok := m.chunkservers[chunkInfo.Primary]; ok {
		primary = &pb.ServerInfo{
			Id:      string(chunkInfo.Primary),
			Address: server.Address,
			Port:    int32(server.Port),
		}
	}

	location := &pb.ChunkLocation{
		Handle:    &pb.ChunkHandle{Handle: uint64(chunkInfo.Handle)},
		Version:   &pb.ChunkVersion{Version: uint64(chunkInfo.Version)},
		Locations: locations,
		Primary:   primary,
		LeaseId:   string(chunkInfo.LeaseID),
		LeaseExpires: timestamppb.New(chunkInfo.LeaseExp),
	}

	return &pb.GetChunkLocationsResponse{
		Location: location,
	}, nil
}

// RequestLease 请求租约
func (m *Master) RequestLease(ctx context.Context, req *pb.RequestLeaseRequest) (*pb.RequestLeaseResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	handle := common.ChunkHandle(req.ChunkHandle.Handle)
	operation := common.OperationType(req.Operation)
	clientID := req.ClientId

	log.Printf("Client %s requesting %s lease for chunk %d", clientID, operation, handle)

	// 检查 Chunk 是否存在
	chunk, exists := m.chunks[handle]
	if !exists {
		return &pb.RequestLeaseResponse{
			Success:      false,
			ErrorMessage: "Chunk not found",
		}, nil
	}

	// 检查是否已有冲突的租约
	if existingLease, hasLease := m.leases[handle]; hasLease {
		if time.Now().Before(existingLease.ExpiresAt) {
			// 检查租约冲突
			if operation == common.OperationWrite && existingLease.Operation == common.OperationWrite {
				return &pb.RequestLeaseResponse{
					Success:      false,
					ErrorMessage: "Write lease already exists for this chunk",
				}, nil
			}
			if operation == common.OperationRead && existingLease.Operation == common.OperationWrite {
				return &pb.RequestLeaseResponse{
					Success:      false,
					ErrorMessage: "Write lease exists, cannot grant read lease",
				}, nil
			}
			if operation == common.OperationWrite && existingLease.Operation == common.OperationRead {
				return &pb.RequestLeaseResponse{
					Success:      false,
					ErrorMessage: "Read lease exists, cannot grant write lease",
				}, nil
			}
		} else {
			// 租约已过期，清理
			delete(m.leases, handle)
		}
	}

	// 为写操作选择主副本
	var primaryLocation *pb.ChunkLocation
	if operation == common.OperationWrite {
		// 选择第一个可用的副本作为主副本
		for _, serverID := range chunk.Locations {
			if server, exists := m.chunkservers[serverID]; exists && server.Available {
				primaryLocation = &pb.ChunkLocation{
					Locations: []*pb.ServerInfo{{
						Id:      string(serverID),
						Address: server.Address,
						Port:    int32(server.Port),
					}},
					Version: &pb.ChunkVersion{Version: uint64(chunk.Version)},
				}
				break
			}
		}

		if primaryLocation == nil {
			return &pb.RequestLeaseResponse{
				Success:      false,
				ErrorMessage: "No available servers for write operation",
			}, nil
		}
	}

	// 创建新租约
	leaseID := m.nextLeaseID
	m.nextLeaseID++

	lease := &common.Lease{
		ID:          leaseID,
		ChunkHandle: handle,
		ClientID:    clientID,
		Operation:   operation,
		ExpiresAt:   time.Now().Add(m.config.LeaseTimeout),
		Primary:     "", // 对于读操作为空
	}

	if operation == common.OperationWrite && primaryLocation != nil {
		lease.Primary = common.ServerID(primaryLocation.Locations[0].Id)
	}

	m.leases[handle] = lease

	log.Printf("Granted %s lease %d to client %s for chunk %d", operation, leaseID, clientID, handle)

	// 构建响应
	response := &pb.RequestLeaseResponse{
		Success: true,
		Lease: &pb.Lease{
			Id:          uint64(leaseID),
			ChunkHandle: req.ChunkHandle,
			ClientId:    clientID,
			Operation:   string(operation),
			ExpiresAt:   timestamppb.New(lease.ExpiresAt),
		},
	}

	// 添加位置信息
	if operation == common.OperationWrite && primaryLocation != nil {
		response.PrimaryLocation = primaryLocation
	}

	// 为读操作添加所有可用位置
	if operation == common.OperationRead {
		var locations []*pb.ServerInfo
		for _, serverID := range chunk.Locations {
			if server, exists := m.chunkservers[serverID]; exists && server.Available {
				locations = append(locations, &pb.ServerInfo{
					Id:      string(serverID),
					Address: server.Address,
					Port:    int32(server.Port),
				})
			}
		}
		response.Locations = &pb.ChunkLocation{
			Locations: locations,
			Version:   &pb.ChunkVersion{Version: uint64(chunk.Version)},
		}
	}

	return response, nil
}

// RegisterChunkserver 注册 Chunkserver
func (m *Master) RegisterChunkserver(ctx context.Context, req *pb.RegisterChunkserverRequest) (*pb.RegisterChunkserverResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	serverID := common.ServerID(req.ServerInfo.Id)
	serverInfo := &common.ChunkserverInfo{
		ID:            serverID,
		Address:       req.ServerInfo.Address,
		Port:          int(req.ServerInfo.Port),
		LastHeartbeat: time.Now(),
		Chunks:        make([]common.ChunkHandle, 0),
		Available:     true,
	}

	m.chunkservers[serverID] = serverInfo

	log.Printf("Registered chunkserver: %s at %s:%d", serverID, serverInfo.Address, serverInfo.Port)

	return &pb.RegisterChunkserverResponse{
		Success: true,
	}, nil
}

// Heartbeat 处理心跳
func (m *Master) Heartbeat(ctx context.Context, req *pb.HeartbeatRequest) (*pb.HeartbeatResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	serverID := common.ServerID(req.ServerInfo.Id)
	serverInfo, exists := m.chunkservers[serverID]
	if !exists {
		return &pb.HeartbeatResponse{
			ErrorMessage: "Chunkserver not registered",
		}, nil
	}

	// 更新心跳时间
	serverInfo.LastHeartbeat = time.Now()
	serverInfo.Available = true

	// 更新 Chunk 列表
	chunks := make([]common.ChunkHandle, len(req.Chunks))
	for i, chunk := range req.Chunks {
		chunks[i] = common.ChunkHandle(chunk.Handle)
	}
	serverInfo.Chunks = chunks

	return &pb.HeartbeatResponse{}, nil
}

// 辅助方法
func (m *Master) buildChunkLocation(chunkInfo *common.ChunkInfo) *pb.ChunkLocation {
	locations := make([]*pb.ServerInfo, len(chunkInfo.Locations))
	for i, serverID := range chunkInfo.Locations {
		if server, ok := m.chunkservers[serverID]; ok {
			locations[i] = &pb.ServerInfo{
				Id:      string(serverID),
				Address: server.Address,
				Port:    int32(server.Port),
			}
		}
	}

	var primary *pb.ServerInfo
	if server, ok := m.chunkservers[chunkInfo.Primary]; ok {
		primary = &pb.ServerInfo{
			Id:      string(chunkInfo.Primary),
			Address: server.Address,
			Port:    int32(server.Port),
		}
	}

	return &pb.ChunkLocation{
		Handle:       &pb.ChunkHandle{Handle: uint64(chunkInfo.Handle)},
		Version:      &pb.ChunkVersion{Version: uint64(chunkInfo.Version)},
		Locations:    locations,
		Primary:      primary,
		LeaseId:      string(chunkInfo.LeaseID),
		LeaseExpires: timestamppb.New(chunkInfo.LeaseExp),
	}
}

func (m *Master) checkChunkserverHealth() {
	m.mu.Lock()
	defer m.mu.Unlock()

	now := time.Now()
	for serverID, server := range m.chunkservers {
		if now.Sub(server.LastHeartbeat) > common.HeartbeatInterval*3 {
			server.Available = false
			log.Printf("Chunkserver %s marked as unavailable", serverID)
		}
	}
}

func (m *Master) cleanupExpiredLeases() {
	m.mu.Lock()
	defer m.mu.Unlock()

	now := time.Now()
	for chunkHandle, lease := range m.leases {
		if now.After(lease.ExpiresAt) {
			delete(m.leases, chunkHandle)
			if chunkInfo, ok := m.chunks[chunkHandle]; ok {
				chunkInfo.LeaseID = 0
				chunkInfo.LeaseExp = time.Time{}
			}
			log.Printf("Lease %d for chunk %d expired", lease.ID, chunkHandle)
		}
	}
}

// 检查并触发复制
func (m *Master) checkReplication() {
	m.mu.Lock()
	defer m.mu.Unlock()

	for handle, chunk := range m.chunks {
		// 统计可用副本数量
		availableReplicas := 0
		var availableServers []common.ServerID
		
		for _, serverID := range chunk.Locations {
			if server, exists := m.chunkservers[serverID]; exists && server.Available {
				availableReplicas++
				availableServers = append(availableServers, serverID)
			}
		}

		// 如果副本数量不足，触发复制
		if availableReplicas < m.config.ReplicationFactor {
			needed := m.config.ReplicationFactor - availableReplicas
			log.Printf("Chunk %d has %d replicas, need %d more", handle, availableReplicas, needed)
			
			// 选择目标服务器进行复制
			targetServers := m.selectTargetServers(needed, chunk.Locations)
			
			// 为每个目标服务器创建复制任务
			for _, targetID := range targetServers {
				if len(availableServers) > 0 {
					sourceID := availableServers[0] // 选择第一个可用的源服务器
					m.addReplicationTask(handle, chunk.Version, sourceID, targetID)
				}
			}
		}
	}
}

// 选择目标服务器
func (m *Master) selectTargetServers(needed int, existingLocations []common.ServerID) []common.ServerID {
	var targets []common.ServerID
	existingSet := make(map[common.ServerID]bool)
	
	// 创建已存在位置的集合
	for _, id := range existingLocations {
		existingSet[id] = true
	}
	
	// 选择可用且不在现有位置的服务器
	for id, server := range m.chunkservers {
		if len(targets) >= needed {
			break
		}
		if server.Available && !existingSet[id] {
			targets = append(targets, id)
		}
	}
	
	return targets
}

// 添加复制任务
func (m *Master) addReplicationTask(handle common.ChunkHandle, version common.ChunkVersion, sourceID, targetID common.ServerID) {
	sourceServer, sourceExists := m.chunkservers[sourceID]
	targetServer, targetExists := m.chunkservers[targetID]
	
	if !sourceExists || !targetExists {
		log.Printf("Cannot create replication task: source or target server not found")
		return
	}
	
	log.Printf("Creating replication task: chunk %d from server %s to server %s", handle, sourceID, targetID)
	
	// 连接到目标服务器并发送复制任务
	go func() {
		targetAddr := fmt.Sprintf("%s:%d", targetServer.Address, targetServer.Port)
		conn, err := grpc.Dial(targetAddr, grpc.WithInsecure())
		if err != nil {
			log.Printf("Failed to connect to target server %s: %v", targetID, err)
			return
		}
		defer conn.Close()
		
		client := pb.NewChunkserverServiceClient(conn)
		
		// 发送复制请求
		req := &pb.ReplicateChunkRequest{
			ChunkHandle: &pb.ChunkHandle{Handle: uint64(handle)},
			Version:     &pb.ChunkVersion{Version: uint64(version)},
			Source: &pb.ServerInfo{
				Id:      string(sourceID),
				Address: sourceServer.Address,
				Port:    int32(sourceServer.Port),
			},
		}
		
		resp, err := client.ReplicateChunk(context.Background(), req)
		if err != nil {
			log.Printf("Replication request failed: %v", err)
			return
		}
		
		if resp.Success {
			log.Printf("Replication completed successfully for chunk %d", handle)
			// 更新 chunk 位置信息
			m.mu.Lock()
			if chunk, exists := m.chunks[handle]; exists {
				chunk.Locations = append(chunk.Locations, targetID)
				m.chunks[handle] = chunk
			}
			// 更新目标服务器的 chunk 列表
			if server, exists := m.chunkservers[targetID]; exists {
				server.Chunks = append(server.Chunks, handle)
				m.chunkservers[targetID] = server
			}
			m.mu.Unlock()
		} else {
			log.Printf("Replication failed for chunk %d: %s", handle, resp.ErrorMessage)
		}
	}()
}