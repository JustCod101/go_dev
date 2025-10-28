package chunkserver

import (
	"context"
	"fmt"
	"hash/crc32"
	"io"
	"log"
	"mini-gfs/internal/common"
	pb "mini-gfs/proto/mini-gfs/proto/gfs"
	"net"
	"os"
	"path/filepath"
	"sync"
	"time"

	"google.golang.org/grpc"
)

// Chunkserver 表示 GFS Chunkserver 节点
type Chunkserver struct {
	pb.UnimplementedChunkserverServiceServer

	// 配置
	id          common.ServerID
	address     string
	port        int
	masterAddr  string
	dataDir     string

	// 状态
	mu     sync.RWMutex
	chunks map[common.ChunkHandle]*ChunkMetadata

	// gRPC 服务器和客户端
	grpcServer   *grpc.Server
	listener     net.Listener
	masterClient pb.MasterServiceClient
	masterConn   *grpc.ClientConn

	// 心跳
	heartbeatTicker *time.Ticker
	stopChan        chan struct{}
}

// ChunkMetadata 表示 Chunk 的元数据
type ChunkMetadata struct {
	Handle   common.ChunkHandle
	Version  common.ChunkVersion
	Size     int64
	Checksum uint32
	FilePath string
}

// NewChunkserver 创建新的 Chunkserver 实例
func NewChunkserver(id string, address string, port int, masterAddr string, dataDir string) *Chunkserver {
	return &Chunkserver{
		id:         common.ServerID(id),
		address:    address,
		port:       port,
		masterAddr: masterAddr,
		dataDir:    dataDir,
		chunks:     make(map[common.ChunkHandle]*ChunkMetadata),
		stopChan:   make(chan struct{}),
	}
}

// Start 启动 Chunkserver 服务
func (cs *Chunkserver) Start() error {
	// 创建数据目录
	if err := os.MkdirAll(cs.dataDir, 0755); err != nil {
		return fmt.Errorf("failed to create data directory: %v", err)
	}

	// 启动 gRPC 服务器
	lis, err := net.Listen("tcp", fmt.Sprintf(":%d", cs.port))
	if err != nil {
		return fmt.Errorf("failed to listen: %v", err)
	}
	cs.listener = lis

	cs.grpcServer = grpc.NewServer()
	pb.RegisterChunkserverServiceServer(cs.grpcServer, cs)

	// 连接到 Master
	if err := cs.connectToMaster(); err != nil {
		return fmt.Errorf("failed to connect to master: %v", err)
	}

	// 注册到 Master
	if err := cs.registerToMaster(); err != nil {
		return fmt.Errorf("failed to register to master: %v", err)
	}

	// 启动心跳
	cs.startHeartbeat()

	// 扫描现有 Chunks
	cs.scanExistingChunks()

	log.Printf("Chunkserver %s starting on port %d", cs.id, cs.port)

	return cs.grpcServer.Serve(lis)
}

// Stop 停止 Chunkserver 服务
func (cs *Chunkserver) Stop() {
	close(cs.stopChan)
	
	if cs.heartbeatTicker != nil {
		cs.heartbeatTicker.Stop()
	}
	
	if cs.grpcServer != nil {
		cs.grpcServer.GracefulStop()
	}
	
	if cs.listener != nil {
		cs.listener.Close()
	}
	
	if cs.masterConn != nil {
		cs.masterConn.Close()
	}
}

// connectToMaster 连接到 Master 节点
func (cs *Chunkserver) connectToMaster() error {
	conn, err := grpc.Dial(cs.masterAddr, grpc.WithInsecure())
	if err != nil {
		return err
	}
	
	cs.masterConn = conn
	cs.masterClient = pb.NewMasterServiceClient(conn)
	return nil
}

// registerToMaster 向 Master 注册
func (cs *Chunkserver) registerToMaster() error {
	req := &pb.RegisterChunkserverRequest{
		ServerInfo: &pb.ServerInfo{
			Id:      string(cs.id),
			Address: cs.address,
			Port:    int32(cs.port),
		},
	}

	resp, err := cs.masterClient.RegisterChunkserver(context.Background(), req)
	if err != nil {
		return err
	}

	if !resp.Success {
		return fmt.Errorf("registration failed: %s", resp.ErrorMessage)
	}

	log.Printf("Successfully registered to master")
	return nil
}

// startHeartbeat 启动心跳
func (cs *Chunkserver) startHeartbeat() {
	cs.heartbeatTicker = time.NewTicker(common.HeartbeatInterval)
	
	go func() {
		for {
			select {
			case <-cs.heartbeatTicker.C:
				cs.sendHeartbeat()
			case <-cs.stopChan:
				return
			}
		}
	}()
}

// sendHeartbeat 发送心跳
func (cs *Chunkserver) sendHeartbeat() {
	cs.mu.RLock()
	chunks := make([]*pb.ChunkHandle, 0, len(cs.chunks))
	for handle := range cs.chunks {
		chunks = append(chunks, &pb.ChunkHandle{Handle: uint64(handle)})
	}
	cs.mu.RUnlock()

	req := &pb.HeartbeatRequest{
		ServerInfo: &pb.ServerInfo{
			Id:      string(cs.id),
			Address: cs.address,
			Port:    int32(cs.port),
		},
		Chunks:         chunks,
		AvailableSpace: cs.getAvailableSpace(),
	}

	resp, err := cs.masterClient.Heartbeat(context.Background(), req)
	if err != nil {
		log.Printf("Heartbeat failed: %v", err)
		return
	}

	// 处理 Master 的响应
	cs.handleHeartbeatResponse(resp)
}

// handleHeartbeatResponse 处理心跳响应
func (cs *Chunkserver) handleHeartbeatResponse(resp *pb.HeartbeatResponse) {
	// 删除指定的 Chunks
	for _, chunkHandle := range resp.ChunksToDelete {
		handle := common.ChunkHandle(chunkHandle.Handle)
		cs.deleteChunkLocal(handle)
	}

	// 处理复制任务
	for _, task := range resp.ReplicationTasks {
		go cs.handleReplicationTask(task)
	}
}

// ReadChunk 读取 Chunk 数据
func (cs *Chunkserver) ReadChunk(ctx context.Context, req *pb.ReadChunkRequest) (*pb.ReadChunkResponse, error) {
	handle := common.ChunkHandle(req.ChunkHandle.Handle)
	
	cs.mu.RLock()
	metadata, exists := cs.chunks[handle]
	cs.mu.RUnlock()
	
	if !exists {
		return &pb.ReadChunkResponse{
			ErrorMessage: "Chunk not found",
		}, nil
	}

	// 读取文件数据
	file, err := os.Open(metadata.FilePath)
	if err != nil {
		return &pb.ReadChunkResponse{
			ErrorMessage: fmt.Sprintf("Failed to open chunk file: %v", err),
		}, nil
	}
	defer file.Close()

	// 定位到指定偏移量
	if _, err := file.Seek(req.Offset, 0); err != nil {
		return &pb.ReadChunkResponse{
			ErrorMessage: fmt.Sprintf("Failed to seek: %v", err),
		}, nil
	}

	// 读取数据
	data := make([]byte, req.Length)
	bytesRead, err := file.Read(data)
	if err != nil && err != io.EOF {
		return &pb.ReadChunkResponse{
			ErrorMessage: fmt.Sprintf("Failed to read: %v", err),
		}, nil
	}

	return &pb.ReadChunkResponse{
		Data:      data[:bytesRead],
		BytesRead: int64(bytesRead),
	}, nil
}

// WriteChunk 写入 Chunk 数据
func (cs *Chunkserver) WriteChunk(ctx context.Context, req *pb.WriteChunkRequest) (*pb.WriteChunkResponse, error) {
	handle := common.ChunkHandle(req.ChunkHandle.Handle)
	version := common.ChunkVersion(req.Version.Version)

	cs.mu.Lock()
	defer cs.mu.Unlock()

	// 检查或创建 Chunk
	metadata, exists := cs.chunks[handle]
	if !exists {
		// 创建新的 Chunk
		filePath := cs.getChunkFilePath(handle)
		metadata = &ChunkMetadata{
			Handle:   handle,
			Version:  version,
			Size:     0,
			FilePath: filePath,
		}
		cs.chunks[handle] = metadata
	}

	// 检查版本
	if metadata.Version != version {
		return &pb.WriteChunkResponse{
			Success:      false,
			ErrorMessage: "Version mismatch",
		}, nil
	}

	// 写入数据
	file, err := os.OpenFile(metadata.FilePath, os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		return &pb.WriteChunkResponse{
			Success:      false,
			ErrorMessage: fmt.Sprintf("Failed to open file: %v", err),
		}, nil
	}
	defer file.Close()

	// 定位到指定偏移量
	if _, err := file.Seek(req.Offset, 0); err != nil {
		return &pb.WriteChunkResponse{
			Success:      false,
			ErrorMessage: fmt.Sprintf("Failed to seek: %v", err),
		}, nil
	}

	// 写入数据
	bytesWritten, err := file.Write(req.Data)
	if err != nil {
		return &pb.WriteChunkResponse{
			Success:      false,
			ErrorMessage: fmt.Sprintf("Failed to write: %v", err),
		}, nil
	}

	// 更新元数据
	fileInfo, _ := file.Stat()
	metadata.Size = fileInfo.Size()
	metadata.Checksum = cs.calculateChecksum(metadata.FilePath)

	log.Printf("Wrote %d bytes to chunk %d at offset %d", bytesWritten, handle, req.Offset)

	return &pb.WriteChunkResponse{
		Success:      true,
		BytesWritten: int64(bytesWritten),
	}, nil
}

// AppendChunk 追加 Chunk 数据
func (cs *Chunkserver) AppendChunk(ctx context.Context, req *pb.AppendChunkRequest) (*pb.AppendChunkResponse, error) {
	handle := common.ChunkHandle(req.ChunkHandle.Handle)
	version := common.ChunkVersion(req.Version.Version)

	cs.mu.Lock()
	defer cs.mu.Unlock()

	metadata, exists := cs.chunks[handle]
	if !exists {
		return &pb.AppendChunkResponse{
			Success:      false,
			ErrorMessage: "Chunk not found",
		}, nil
	}

	// 检查版本
	if metadata.Version != version {
		return &pb.AppendChunkResponse{
			Success:      false,
			ErrorMessage: "Version mismatch",
		}, nil
	}

	// 追加数据
	file, err := os.OpenFile(metadata.FilePath, os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		return &pb.AppendChunkResponse{
			Success:      false,
			ErrorMessage: fmt.Sprintf("Failed to open file: %v", err),
		}, nil
	}
	defer file.Close()

	// 获取当前文件大小作为偏移量
	fileInfo, _ := file.Stat()
	offset := fileInfo.Size()

	// 写入数据
	bytesWritten, err := file.Write(req.Data)
	if err != nil {
		return &pb.AppendChunkResponse{
			Success:      false,
			ErrorMessage: fmt.Sprintf("Failed to append: %v", err),
		}, nil
	}

	// 更新元数据
	metadata.Size += int64(bytesWritten)
	metadata.Checksum = cs.calculateChecksum(metadata.FilePath)

	log.Printf("Appended %d bytes to chunk %d at offset %d", bytesWritten, handle, offset)

	return &pb.AppendChunkResponse{
		Success:      true,
		Offset:       offset,
		BytesWritten: int64(bytesWritten),
	}, nil
}

// ReplicateChunk 复制 Chunk
func (cs *Chunkserver) ReplicateChunk(ctx context.Context, req *pb.ReplicateChunkRequest) (*pb.ReplicateChunkResponse, error) {
	handle := common.ChunkHandle(req.ChunkHandle.Handle)
	version := common.ChunkVersion(req.Version.Version)
	
	log.Printf("Starting replication of chunk %d from %s", handle, req.Source.Id)

	// 连接到源服务器
	sourceAddr := fmt.Sprintf("%s:%d", req.Source.Address, req.Source.Port)
	sourceConn, err := grpc.Dial(sourceAddr, grpc.WithInsecure())
	if err != nil {
		return &pb.ReplicateChunkResponse{
			Success:      false,
			ErrorMessage: fmt.Sprintf("Failed to connect to source server: %v", err),
		}, nil
	}
	defer sourceConn.Close()

	sourceClient := pb.NewChunkserverServiceClient(sourceConn)

	// 从源服务器读取 Chunk 数据
	readReq := &pb.ReadChunkRequest{
		ChunkHandle: req.ChunkHandle,
		Offset:      0,
		Length:      common.ChunkSize,
	}

	readResp, err := sourceClient.ReadChunk(ctx, readReq)
	if err != nil {
		return &pb.ReplicateChunkResponse{
			Success:      false,
			ErrorMessage: fmt.Sprintf("Failed to read from source: %v", err),
		}, nil
	}

	if readResp.ErrorMessage != "" {
		return &pb.ReplicateChunkResponse{
			Success:      false,
			ErrorMessage: fmt.Sprintf("Source read error: %s", readResp.ErrorMessage),
		}, nil
	}

	// 写入本地
	cs.mu.Lock()
	defer cs.mu.Unlock()

	filePath := cs.getChunkFilePath(handle)
	file, err := os.Create(filePath)
	if err != nil {
		return &pb.ReplicateChunkResponse{
			Success:      false,
			ErrorMessage: fmt.Sprintf("Failed to create chunk file: %v", err),
		}, nil
	}
	defer file.Close()

	// 写入数据
	_, err = file.Write(readResp.Data)
	if err != nil {
		return &pb.ReplicateChunkResponse{
			Success:      false,
			ErrorMessage: fmt.Sprintf("Failed to write chunk data: %v", err),
		}, nil
	}

	// 创建元数据
	metadata := &ChunkMetadata{
		Handle:   handle,
		Version:  version,
		Size:     int64(len(readResp.Data)),
		FilePath: filePath,
		Checksum: cs.calculateChecksum(filePath),
	}

	cs.chunks[handle] = metadata

	log.Printf("Successfully replicated chunk %d, size: %d bytes", handle, metadata.Size)

	return &pb.ReplicateChunkResponse{
		Success: true,
	}, nil
}

// DeleteChunk 删除 Chunk
func (cs *Chunkserver) DeleteChunk(ctx context.Context, req *pb.DeleteChunkRequest) (*pb.DeleteChunkResponse, error) {
	handle := common.ChunkHandle(req.ChunkHandle.Handle)
	
	if err := cs.deleteChunkLocal(handle); err != nil {
		return &pb.DeleteChunkResponse{
			Success:      false,
			ErrorMessage: err.Error(),
		}, nil
	}

	return &pb.DeleteChunkResponse{
		Success: true,
	}, nil
}

// GetChunkChecksum 获取 Chunk 校验和
func (cs *Chunkserver) GetChunkChecksum(ctx context.Context, req *pb.GetChunkChecksumRequest) (*pb.GetChunkChecksumResponse, error) {
	handle := common.ChunkHandle(req.ChunkHandle.Handle)
	
	cs.mu.RLock()
	metadata, exists := cs.chunks[handle]
	cs.mu.RUnlock()
	
	if !exists {
		return &pb.GetChunkChecksumResponse{
			ErrorMessage: "Chunk not found",
		}, nil
	}

	return &pb.GetChunkChecksumResponse{
		Checksum: metadata.Checksum,
	}, nil
}

// 辅助方法
func (cs *Chunkserver) getChunkFilePath(handle common.ChunkHandle) string {
	return filepath.Join(cs.dataDir, fmt.Sprintf("chunk_%d.dat", handle))
}

func (cs *Chunkserver) calculateChecksum(filePath string) uint32 {
	file, err := os.Open(filePath)
	if err != nil {
		return 0
	}
	defer file.Close()

	hash := crc32.NewIEEE()
	if _, err := io.Copy(hash, file); err != nil {
		return 0
	}

	return hash.Sum32()
}

func (cs *Chunkserver) deleteChunkLocal(handle common.ChunkHandle) error {
	cs.mu.Lock()
	defer cs.mu.Unlock()

	metadata, exists := cs.chunks[handle]
	if !exists {
		return fmt.Errorf("chunk not found")
	}

	// 删除文件
	if err := os.Remove(metadata.FilePath); err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("failed to delete chunk file: %v", err)
	}

	// 删除元数据
	delete(cs.chunks, handle)

	log.Printf("Deleted chunk %d", handle)
	return nil
}

func (cs *Chunkserver) scanExistingChunks() {
	// 扫描数据目录中的现有 Chunk 文件
	files, err := filepath.Glob(filepath.Join(cs.dataDir, "chunk_*.dat"))
	if err != nil {
		log.Printf("Failed to scan chunks: %v", err)
		return
	}

	for _, filePath := range files {
		// 从文件名解析 Chunk handle
		var handle uint64
		if _, err := fmt.Sscanf(filepath.Base(filePath), "chunk_%d.dat", &handle); err != nil {
			continue
		}

		// 获取文件信息
		fileInfo, err := os.Stat(filePath)
		if err != nil {
			continue
		}

		// 创建元数据
		metadata := &ChunkMetadata{
			Handle:   common.ChunkHandle(handle),
			Version:  1, // 默认版本
			Size:     fileInfo.Size(),
			FilePath: filePath,
			Checksum: cs.calculateChecksum(filePath),
		}

		cs.mu.Lock()
		cs.chunks[metadata.Handle] = metadata
		cs.mu.Unlock()

		log.Printf("Found existing chunk %d, size: %d bytes", handle, fileInfo.Size())
	}
}

func (cs *Chunkserver) getAvailableSpace() int64 {
	// 简单实现：返回固定值
	// 实际实现应该检查磁盘可用空间
	return 1024 * 1024 * 1024 // 1GB
}

func (cs *Chunkserver) handleReplicationTask(task *pb.ReplicationTask) {
	log.Printf("Processing replication task for chunk %d", task.ChunkHandle.Handle)
	
	// 调用自己的 ReplicateChunk 方法
	resp, err := cs.ReplicateChunk(context.Background(), &pb.ReplicateChunkRequest{
		ChunkHandle: task.ChunkHandle,
		Version:     task.Version,
		Source:      task.Source,
	})
	
	if err != nil {
		log.Printf("Replication task failed: %v", err)
		return
	}
	
	if !resp.Success {
		log.Printf("Replication task failed: %s", resp.ErrorMessage)
		return
	}
	
	log.Printf("Replication task completed successfully for chunk %d", task.ChunkHandle.Handle)
}