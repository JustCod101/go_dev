package client

import (
	"context"
	"fmt"
	"log"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"mini-gfs/internal/common"
	pb "mini-gfs/proto/mini-gfs/proto/gfs"
)

// Client 表示 GFS 客户端
type Client struct {
	masterAddr   string
	masterClient pb.MasterServiceClient
	masterConn   *grpc.ClientConn
	clientID     string // 添加客户端ID

	// Chunkserver 连接缓存
	mu              sync.RWMutex
	chunkserverConns map[string]*grpc.ClientConn
	chunkserverClients map[string]pb.ChunkserverServiceClient
}

// NewClient 创建新的客户端
func NewClient(masterAddr string) *Client {
	return &Client{
		masterAddr:         masterAddr,
		clientID:          fmt.Sprintf("client-%d", time.Now().UnixNano()),
		chunkserverConns:   make(map[string]*grpc.ClientConn),
		chunkserverClients: make(map[string]pb.ChunkserverServiceClient),
	}
}

// Connect 连接到 Master 节点
func (c *Client) Connect() error {
	conn, err := grpc.Dial(c.masterAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return fmt.Errorf("failed to connect to master: %v", err)
	}

	c.masterConn = conn
	c.masterClient = pb.NewMasterServiceClient(conn)
	log.Printf("Connected to master at %s", c.masterAddr)
	return nil
}

// Close 关闭客户端连接
func (c *Client) Close() {
	if c.masterConn != nil {
		c.masterConn.Close()
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	for _, conn := range c.chunkserverConns {
		conn.Close()
	}
	c.chunkserverConns = make(map[string]*grpc.ClientConn)
	c.chunkserverClients = make(map[string]pb.ChunkserverServiceClient)
}

// CreateFile 创建新文件
func (c *Client) CreateFile(filename string) error {
	req := &pb.CreateFileRequest{
		Filename: filename,
	}

	resp, err := c.masterClient.CreateFile(context.Background(), req)
	if err != nil {
		return fmt.Errorf("failed to create file: %v", err)
	}

	if !resp.Success {
		return fmt.Errorf("create file failed: %s", resp.ErrorMessage)
	}

	log.Printf("File %s created successfully", filename)
	return nil
}

// DeleteFile 删除文件
func (c *Client) DeleteFile(filename string) error {
	req := &pb.DeleteFileRequest{
		Filename: filename,
	}

	resp, err := c.masterClient.DeleteFile(context.Background(), req)
	if err != nil {
		return fmt.Errorf("failed to delete file: %v", err)
	}

	if !resp.Success {
		return fmt.Errorf("delete file failed: %s", resp.ErrorMessage)
	}

	log.Printf("File %s deleted successfully", filename)
	return nil
}

// GetFileInfo 获取文件信息
func (c *Client) GetFileInfo(filename string) (*common.FileInfo, error) {
	req := &pb.GetFileInfoRequest{
		Filename: filename,
	}

	resp, err := c.masterClient.GetFileInfo(context.Background(), req)
	if err != nil {
		return nil, fmt.Errorf("failed to get file info: %v", err)
	}

	if resp.ErrorMessage != "" {
		return nil, fmt.Errorf("get file info failed: %s", resp.ErrorMessage)
	}

	// 转换为 common.FileInfo
	chunks := make([]common.ChunkHandle, len(resp.Chunks))
	for i, chunk := range resp.Chunks {
		chunks[i] = common.ChunkHandle(chunk.Handle)
	}

	fileInfo := &common.FileInfo{
		Name:      filename,
		Size:      resp.Size,
		Chunks:    chunks,
		CreatedAt: resp.CreatedAt.AsTime(),
		UpdatedAt: resp.UpdatedAt.AsTime(),
	}

	return fileInfo, nil
}

// ReadFile 读取文件
func (c *Client) ReadFile(filename string, offset int64, length int64) ([]byte, error) {
	// 获取文件信息
	fileInfo, err := c.GetFileInfo(filename)
	if err != nil {
		return nil, fmt.Errorf("failed to get file info: %v", err)
	}

	if len(fileInfo.Chunks) == 0 {
		return nil, fmt.Errorf("file has no chunks")
	}

	// 计算需要读取的 chunks
	chunkIndex := offset / common.ChunkSize
	if chunkIndex >= int64(len(fileInfo.Chunks)) {
		return nil, fmt.Errorf("offset beyond file size")
	}

	chunkHandle := uint64(fileInfo.Chunks[chunkIndex])
	chunkOffset := offset % common.ChunkSize

	// 读取 chunk 数据
	data, err := c.readChunk(chunkHandle, chunkOffset, length)
	if err != nil {
		return nil, fmt.Errorf("failed to read chunk: %v", err)
	}

	return data, nil
}

// WriteFile 写入文件
func (c *Client) WriteFile(filename string, offset int64, data []byte) error {
	// 获取文件信息
	fileInfo, err := c.GetFileInfo(filename)
	if err != nil {
		return fmt.Errorf("failed to get file info: %v", err)
	}

	if len(fileInfo.Chunks) == 0 {
		return fmt.Errorf("file has no chunks")
	}

	// 计算需要写入的 chunks
	chunkIndex := offset / common.ChunkSize
	if chunkIndex >= int64(len(fileInfo.Chunks)) {
		return fmt.Errorf("offset beyond file size")
	}

	chunkHandle := uint64(fileInfo.Chunks[chunkIndex])
	chunkOffset := offset % common.ChunkSize

	// 写入 chunk 数据
	err = c.writeChunk(chunkHandle, chunkOffset, data)
	if err != nil {
		return fmt.Errorf("failed to write chunk: %v", err)
	}

	return nil
}

// AppendFile 追加数据到文件
func (c *Client) AppendFile(filename string, data []byte) error {
	// 获取文件信息
	fileInfo, err := c.GetFileInfo(filename)
	if err != nil {
		return fmt.Errorf("failed to get file info: %v", err)
	}

	if len(fileInfo.Chunks) == 0 {
		return fmt.Errorf("file has no chunks")
	}

	// 计算最后一个 chunk
	lastChunkHandle := uint64(fileInfo.Chunks[len(fileInfo.Chunks)-1])

	// 追加数据到最后一个 chunk
	err = c.appendChunk(lastChunkHandle, data)
	if err != nil {
		return fmt.Errorf("failed to append to chunk: %v", err)
	}

	return nil
}

// appendChunk 追加数据到 chunk
func (c *Client) appendChunk(chunkHandle uint64, data []byte) error {
	// 获取 chunk 位置信息
	locations, err := c.getChunkLocations(common.ChunkHandle(chunkHandle))
	if err != nil {
		return fmt.Errorf("failed to get chunk locations: %v", err)
	}

	if len(locations.Locations) == 0 {
		return fmt.Errorf("no chunk locations available")
	}

	// 连接到第一个 chunkserver
	location := locations.Locations[0]
	client, err := c.getChunkserverClient(location)
	if err != nil {
		return fmt.Errorf("failed to connect to chunkserver: %v", err)
	}

	// 发送追加请求
	req := &pb.AppendChunkRequest{
		ChunkHandle: &pb.ChunkHandle{Handle: chunkHandle},
		Data:        data,
	}

	resp, err := client.AppendChunk(context.Background(), req)
	if err != nil {
		return fmt.Errorf("failed to append chunk: %v", err)
	}

	if !resp.Success {
		return fmt.Errorf("append chunk failed: %s", resp.ErrorMessage)
	}

	return nil
}

// requestLease 请求租约
func (c *Client) requestLease(chunkHandle uint64, operation string) (*pb.RequestLeaseResponse, error) {
	req := &pb.RequestLeaseRequest{
		ChunkHandle: &pb.ChunkHandle{Handle: chunkHandle},
		Operation:   operation,
		ClientId:    c.clientID,
	}

	resp, err := c.masterClient.RequestLease(context.Background(), req)
	if err != nil {
		return nil, fmt.Errorf("failed to request lease: %v", err)
	}

	return resp, nil
}

// revokeLease 撤销租约
func (c *Client) revokeLease(chunkHandle uint64, leaseID uint64) error {
	req := &pb.RevokeLeaseRequest{
		ChunkHandle: &pb.ChunkHandle{Handle: chunkHandle},
		LeaseId:     leaseID,
	}

	resp, err := c.masterClient.RevokeLease(context.Background(), req)
	if err != nil {
		return fmt.Errorf("failed to revoke lease: %v", err)
	}

	if !resp.Success {
		return fmt.Errorf("failed to revoke lease: %s", resp.ErrorMessage)
	}

	return nil
}

// extendLease 延长租约
func (c *Client) extendLease(chunkHandle uint64, leaseID uint64) error {
	req := &pb.ExtendLeaseRequest{
		ChunkHandle: &pb.ChunkHandle{Handle: chunkHandle},
		LeaseId:     leaseID,
	}

	resp, err := c.masterClient.ExtendLease(context.Background(), req)
	if err != nil {
		return fmt.Errorf("failed to extend lease: %v", err)
	}

	if !resp.Success {
		return fmt.Errorf("failed to extend lease: %s", resp.ErrorMessage)
	}

	return nil
}

// readChunk 从指定的 chunk 读取数据
func (c *Client) readChunk(chunkHandle uint64, offset int64, length int64) ([]byte, error) {
	// 请求读租约
	leaseResp, err := c.requestLease(chunkHandle, "read")
	if err != nil {
		return nil, fmt.Errorf("failed to request read lease: %v", err)
	}
	defer c.revokeLease(chunkHandle, leaseResp.Lease.Id)

	// 选择一个可用的副本位置
	var location *pb.ServerInfo
	if leaseResp.Locations != nil && len(leaseResp.Locations.Locations) > 0 {
		// 选择第一个可用的副本
		location = leaseResp.Locations.Locations[0]
	} else {
		return nil, fmt.Errorf("no available chunk locations")
	}

	// 连接到 chunkserver
	client, err := c.getChunkserverClient(location)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to chunkserver: %v", err)
	}

	// 发送读请求
	req := &pb.ReadChunkRequest{
		ChunkHandle: &pb.ChunkHandle{Handle: chunkHandle},
		Offset:      offset,
		Length:      length,
	}

	resp, err := client.ReadChunk(context.Background(), req)
	if err != nil {
		return nil, fmt.Errorf("failed to read chunk: %v", err)
	}

	if resp.ErrorMessage != "" {
		return nil, fmt.Errorf("chunkserver error: %s", resp.ErrorMessage)
	}

	return resp.Data, nil
}

// writeChunk 向指定的 chunk 写入数据
func (c *Client) writeChunk(chunkHandle uint64, offset int64, data []byte) error {
	// 请求写租约
	leaseResp, err := c.requestLease(chunkHandle, "write")
	if err != nil {
		return fmt.Errorf("failed to request write lease: %v", err)
	}

	if !leaseResp.Success {
		return fmt.Errorf("failed to get write lease: %s", leaseResp.ErrorMessage)
	}

	defer func() {
		// 撤销租约
		if leaseResp.Lease != nil {
			c.revokeLease(chunkHandle, leaseResp.Lease.Id)
		}
	}()

	// 使用主副本进行写入
	if leaseResp.PrimaryLocation == nil {
		return fmt.Errorf("no primary location available for write")
	}

	primary := leaseResp.PrimaryLocation.Primary
	if primary == nil {
		return fmt.Errorf("primary server not specified")
	}

	// 连接到主 chunkserver
	client, err := c.getChunkserverClient(primary)
	if err != nil {
		return fmt.Errorf("failed to connect to primary chunkserver: %v", err)
	}

	// 发送写请求
	req := &pb.WriteChunkRequest{
		ChunkHandle: &pb.ChunkHandle{Handle: chunkHandle},
		Version:     leaseResp.PrimaryLocation.Version,
		Offset:      offset,
		Data:        data,
	}

	resp, err := client.WriteChunk(context.Background(), req)
	if err != nil {
		return fmt.Errorf("failed to write chunk: %v", err)
	}

	if !resp.Success {
		return fmt.Errorf("write chunk failed: %s", resp.ErrorMessage)
	}

	return nil
}

// getChunkLocations 获取 Chunk 位置信息
func (c *Client) getChunkLocations(chunkHandle common.ChunkHandle) (*pb.ChunkLocation, error) {
	req := &pb.GetChunkLocationsRequest{
		ChunkHandle: &pb.ChunkHandle{Handle: uint64(chunkHandle)},
	}

	resp, err := c.masterClient.GetChunkLocations(context.Background(), req)
	if err != nil {
		return nil, fmt.Errorf("failed to get chunk locations: %v", err)
	}

	if resp.ErrorMessage != "" {
		return nil, fmt.Errorf("get chunk locations failed: %s", resp.ErrorMessage)
	}

	return resp.Location, nil
}

// getChunkserverClient 获取 Chunkserver 客户端
func (c *Client) getChunkserverClient(serverInfo *pb.ServerInfo) (pb.ChunkserverServiceClient, error) {
	c.mu.RLock()
	client, exists := c.chunkserverClients[serverInfo.Id]
	c.mu.RUnlock()

	if exists {
		return client, nil
	}

	// 创建新连接
	c.mu.Lock()
	defer c.mu.Unlock()

	// 双重检查
	if client, exists := c.chunkserverClients[serverInfo.Id]; exists {
		return client, nil
	}

	addr := fmt.Sprintf("%s:%d", serverInfo.Address, serverInfo.Port)
	conn, err := grpc.Dial(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, fmt.Errorf("failed to connect to chunkserver %s: %v", addr, err)
	}

	client = pb.NewChunkserverServiceClient(conn)
	c.chunkserverConns[serverInfo.Id] = conn
	c.chunkserverClients[serverInfo.Id] = client

	return client, nil
}