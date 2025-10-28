package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"time"

	"distributed-task-queue/pkg/task"

	_ "github.com/mattn/go-sqlite3"
)

// SQLiteStorage SQLite存储实现
type SQLiteStorage struct {
	db *sql.DB
}

// NewSQLiteStorage 创建SQLite存储
func NewSQLiteStorage(dbPath string) (*SQLiteStorage, error) {
	db, err := sql.Open("sqlite3", dbPath)
	if err != nil {
		return nil, fmt.Errorf("failed to open database: %v", err)
	}

	storage := &SQLiteStorage{db: db}
	if err := storage.initTables(); err != nil {
		db.Close()
		return nil, fmt.Errorf("failed to initialize tables: %v", err)
	}

	return storage, nil
}

// initTables 初始化数据库表
func (s *SQLiteStorage) initTables() error {
	queries := []string{
		// 任务表
		`CREATE TABLE IF NOT EXISTS tasks (
			id TEXT PRIMARY KEY,
			type TEXT NOT NULL,
			payload TEXT NOT NULL,
			status INTEGER NOT NULL,
			created_at DATETIME NOT NULL,
			started_at DATETIME,
			completed_at DATETIME,
			worker_id TEXT,
			retry_count INTEGER DEFAULT 0,
			max_retries INTEGER DEFAULT 3,
			timeout_seconds INTEGER DEFAULT 300,
			result TEXT,
			error TEXT,
			scheduled_at DATETIME
		)`,
		
		// Worker表
		`CREATE TABLE IF NOT EXISTS workers (
			id TEXT PRIMARY KEY,
			address TEXT NOT NULL,
			supported_types TEXT NOT NULL,
			status TEXT NOT NULL,
			last_heartbeat DATETIME NOT NULL,
			current_task_id TEXT,
			created_at DATETIME NOT NULL,
			updated_at DATETIME NOT NULL
		)`,
		
		// Raft日志表
		`CREATE TABLE IF NOT EXISTS raft_logs (
			log_index INTEGER PRIMARY KEY,
			term INTEGER NOT NULL,
			type TEXT NOT NULL,
			data BLOB NOT NULL,
			timestamp DATETIME NOT NULL
		)`,
		
		// 元数据表
		`CREATE TABLE IF NOT EXISTS metadata (
			key TEXT PRIMARY KEY,
			value BLOB NOT NULL,
			updated_at DATETIME NOT NULL
		)`,
		
		// 索引
		`CREATE INDEX IF NOT EXISTS idx_tasks_status ON tasks(status)`,
		`CREATE INDEX IF NOT EXISTS idx_tasks_worker_id ON tasks(worker_id)`,
		`CREATE INDEX IF NOT EXISTS idx_tasks_created_at ON tasks(created_at)`,
		`CREATE INDEX IF NOT EXISTS idx_workers_status ON workers(status)`,
		`CREATE INDEX IF NOT EXISTS idx_workers_last_heartbeat ON workers(last_heartbeat)`,
		`CREATE INDEX IF NOT EXISTS idx_raft_logs_term ON raft_logs(term)`,
	}

	for _, query := range queries {
		if _, err := s.db.Exec(query); err != nil {
			return fmt.Errorf("failed to execute query %s: %v", query, err)
		}
	}

	return nil
}

// SaveTask 保存任务
func (s *SQLiteStorage) SaveTask(ctx context.Context, t *task.Task) error {
	query := `INSERT INTO tasks (
		id, type, payload, status, created_at, started_at, completed_at,
		worker_id, retry_count, max_retries, timeout_seconds, result, error, scheduled_at
	) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`

	// 序列化Payload
	payloadJSON, err := json.Marshal(t.Payload)
	if err != nil {
		return fmt.Errorf("failed to marshal payload: %v", err)
	}

	// 序列化Result
	var resultJSON []byte
	if t.Result != nil {
		resultJSON, err = json.Marshal(t.Result)
		if err != nil {
			return fmt.Errorf("failed to marshal result: %v", err)
		}
	}

	_, err = s.db.ExecContext(ctx, query,
		t.ID, t.Type, string(payloadJSON), int(t.Status), t.CreatedAt, t.StartedAt, t.CompletedAt,
		t.WorkerID, t.RetryCount, t.MaxRetries, int64(t.Timeout.Seconds()), string(resultJSON), t.Error, t.ScheduledAt,
	)
	return err
}

// GetTask 获取任务
func (s *SQLiteStorage) GetTask(ctx context.Context, taskID string) (*task.Task, error) {
	query := `SELECT id, type, payload, status, created_at, started_at, completed_at,
		worker_id, retry_count, max_retries, timeout_seconds, result, error, scheduled_at
		FROM tasks WHERE id = ?`

	row := s.db.QueryRowContext(ctx, query, taskID)
	
	t := &task.Task{}
	var status int
	var timeoutSeconds int64
	var payloadJSON, resultJSON string
	var startedAt, completedAt, scheduledAt sql.NullTime
	var workerID, errorMsg sql.NullString

	err := row.Scan(
		&t.ID, &t.Type, &payloadJSON, &status, &t.CreatedAt, &startedAt, &completedAt,
		&workerID, &t.RetryCount, &t.MaxRetries, &timeoutSeconds, &resultJSON, &errorMsg, &scheduledAt,
	)
	if err != nil {
		if err == sql.ErrNoRows {
			return nil, fmt.Errorf("task not found: %s", taskID)
		}
		return nil, err
	}

	// 反序列化Payload
	if err := json.Unmarshal([]byte(payloadJSON), &t.Payload); err != nil {
		return nil, fmt.Errorf("failed to unmarshal payload: %v", err)
	}

	// 反序列化Result
	if resultJSON != "" {
		if err := json.Unmarshal([]byte(resultJSON), &t.Result); err != nil {
			return nil, fmt.Errorf("failed to unmarshal result: %v", err)
		}
	}

	t.Status = task.TaskStatus(status)
	t.Timeout = time.Duration(timeoutSeconds) * time.Second
	
	if startedAt.Valid {
		t.StartedAt = &startedAt.Time
	}
	if completedAt.Valid {
		t.CompletedAt = &completedAt.Time
	}
	if scheduledAt.Valid {
		t.ScheduledAt = scheduledAt.Time
	}
	if workerID.Valid {
		t.WorkerID = workerID.String
	}
	if errorMsg.Valid {
		t.Error = errorMsg.String
	}

	return t, nil
}

// UpdateTask 更新任务
func (s *SQLiteStorage) UpdateTask(ctx context.Context, t *task.Task) error {
	query := `UPDATE tasks SET 
		type = ?, payload = ?, status = ?, started_at = ?, completed_at = ?,
		worker_id = ?, retry_count = ?, max_retries = ?, timeout_seconds = ?, 
		result = ?, error = ?, scheduled_at = ?
		WHERE id = ?`

	// 序列化Payload
	payloadJSON, err := json.Marshal(t.Payload)
	if err != nil {
		return fmt.Errorf("failed to marshal payload: %v", err)
	}

	// 序列化Result
	var resultJSON []byte
	if t.Result != nil {
		resultJSON, err = json.Marshal(t.Result)
		if err != nil {
			return fmt.Errorf("failed to marshal result: %v", err)
		}
	}

	_, err = s.db.ExecContext(ctx, query,
		t.Type, string(payloadJSON), int(t.Status), t.StartedAt, t.CompletedAt,
		t.WorkerID, t.RetryCount, t.MaxRetries, int64(t.Timeout.Seconds()),
		string(resultJSON), t.Error, t.ScheduledAt, t.ID,
	)
	return err
}

// DeleteTask 删除任务
func (s *SQLiteStorage) DeleteTask(ctx context.Context, taskID string) error {
	query := `DELETE FROM tasks WHERE id = ?`
	_, err := s.db.ExecContext(ctx, query, taskID)
	return err
}

// ListTasks 列出任务
func (s *SQLiteStorage) ListTasks(ctx context.Context, status task.TaskStatus, limit int) ([]*task.Task, error) {
	query := `SELECT id, type, payload, status, created_at, started_at, completed_at,
		worker_id, retry_count, max_retries, timeout_seconds, result, error, scheduled_at
		FROM tasks WHERE status = ? ORDER BY created_at DESC LIMIT ?`

	rows, err := s.db.QueryContext(ctx, query, int(status), limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var tasks []*task.Task
	for rows.Next() {
		t := &task.Task{}
		var statusInt int
		var timeoutSeconds int64
		var payloadJSON, resultJSON string
		var startedAt, completedAt, scheduledAt sql.NullTime
		var workerID, errorMsg sql.NullString

		err := rows.Scan(
			&t.ID, &t.Type, &payloadJSON, &statusInt, &t.CreatedAt, &startedAt, &completedAt,
			&workerID, &t.RetryCount, &t.MaxRetries, &timeoutSeconds, &resultJSON, &errorMsg, &scheduledAt,
		)
		if err != nil {
			return nil, err
		}

		// 反序列化Payload
		if err := json.Unmarshal([]byte(payloadJSON), &t.Payload); err != nil {
			return nil, fmt.Errorf("failed to unmarshal payload for task %s: %v", t.ID, err)
		}

		// 反序列化Result
		if resultJSON != "" {
			if err := json.Unmarshal([]byte(resultJSON), &t.Result); err != nil {
				return nil, fmt.Errorf("failed to unmarshal result for task %s: %v", t.ID, err)
			}
		}

		t.Status = task.TaskStatus(statusInt)
		t.Timeout = time.Duration(timeoutSeconds) * time.Second
		
		if startedAt.Valid {
			t.StartedAt = &startedAt.Time
		}
		if completedAt.Valid {
			t.CompletedAt = &completedAt.Time
		}
		if scheduledAt.Valid {
			t.ScheduledAt = scheduledAt.Time
		}
		if workerID.Valid {
			t.WorkerID = workerID.String
		}
		if errorMsg.Valid {
			t.Error = errorMsg.String
		}

		tasks = append(tasks, t)
	}

	return tasks, rows.Err()
}

// SaveWorker 保存Worker信息
func (s *SQLiteStorage) SaveWorker(ctx context.Context, worker *WorkerInfo) error {
	supportedTypesJSON, err := json.Marshal(worker.SupportedTypes)
	if err != nil {
		return fmt.Errorf("failed to marshal supported types: %v", err)
	}

	query := `INSERT INTO workers (
		id, address, supported_types, status, last_heartbeat, current_task_id, created_at, updated_at
	) VALUES (?, ?, ?, ?, ?, ?, ?, ?)`

	_, err = s.db.ExecContext(ctx, query,
		worker.ID, worker.Address, string(supportedTypesJSON), worker.Status,
		worker.LastHeartbeat, worker.CurrentTaskID, worker.CreatedAt, worker.UpdatedAt,
	)
	return err
}

// GetWorker 获取Worker信息
func (s *SQLiteStorage) GetWorker(ctx context.Context, workerID string) (*WorkerInfo, error) {
	query := `SELECT id, address, supported_types, status, last_heartbeat, current_task_id, created_at, updated_at
		FROM workers WHERE id = ?`

	row := s.db.QueryRowContext(ctx, query, workerID)
	
	worker := &WorkerInfo{}
	var supportedTypesJSON string
	var currentTaskID sql.NullString

	err := row.Scan(
		&worker.ID, &worker.Address, &supportedTypesJSON, &worker.Status,
		&worker.LastHeartbeat, &currentTaskID, &worker.CreatedAt, &worker.UpdatedAt,
	)
	if err != nil {
		if err == sql.ErrNoRows {
			return nil, fmt.Errorf("worker not found: %s", workerID)
		}
		return nil, err
	}

	if err := json.Unmarshal([]byte(supportedTypesJSON), &worker.SupportedTypes); err != nil {
		return nil, fmt.Errorf("failed to unmarshal supported types: %v", err)
	}

	if currentTaskID.Valid {
		worker.CurrentTaskID = currentTaskID.String
	}

	return worker, nil
}

// UpdateWorker 更新Worker信息
func (s *SQLiteStorage) UpdateWorker(ctx context.Context, worker *WorkerInfo) error {
	supportedTypesJSON, err := json.Marshal(worker.SupportedTypes)
	if err != nil {
		return fmt.Errorf("failed to marshal supported types: %v", err)
	}

	query := `UPDATE workers SET 
		address = ?, supported_types = ?, status = ?, last_heartbeat = ?, 
		current_task_id = ?, updated_at = ?
		WHERE id = ?`

	_, err = s.db.ExecContext(ctx, query,
		worker.Address, string(supportedTypesJSON), worker.Status,
		worker.LastHeartbeat, worker.CurrentTaskID, worker.UpdatedAt, worker.ID,
	)
	return err
}

// DeleteWorker 删除Worker信息
func (s *SQLiteStorage) DeleteWorker(ctx context.Context, workerID string) error {
	query := `DELETE FROM workers WHERE id = ?`
	_, err := s.db.ExecContext(ctx, query, workerID)
	return err
}

// ListWorkers 列出所有Worker
func (s *SQLiteStorage) ListWorkers(ctx context.Context) ([]*WorkerInfo, error) {
	query := `SELECT id, address, supported_types, status, last_heartbeat, current_task_id, created_at, updated_at
		FROM workers ORDER BY created_at DESC`

	rows, err := s.db.QueryContext(ctx, query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var workers []*WorkerInfo
	for rows.Next() {
		worker := &WorkerInfo{}
		var supportedTypesJSON string
		var currentTaskID sql.NullString

		err := rows.Scan(
			&worker.ID, &worker.Address, &supportedTypesJSON, &worker.Status,
			&worker.LastHeartbeat, &currentTaskID, &worker.CreatedAt, &worker.UpdatedAt,
		)
		if err != nil {
			return nil, err
		}

		if err := json.Unmarshal([]byte(supportedTypesJSON), &worker.SupportedTypes); err != nil {
			return nil, fmt.Errorf("failed to unmarshal supported types: %v", err)
		}

		if currentTaskID.Valid {
			worker.CurrentTaskID = currentTaskID.String
		}

		workers = append(workers, worker)
	}

	return workers, rows.Err()
}

// SaveLogEntry 保存Raft日志条目
func (s *SQLiteStorage) SaveLogEntry(ctx context.Context, entry *LogEntry) error {
	query := `INSERT INTO raft_logs (log_index, term, type, data, timestamp) VALUES (?, ?, ?, ?, ?)`
	_, err := s.db.ExecContext(ctx, query, entry.Index, entry.Term, entry.Type, entry.Data, entry.Timestamp)
	return err
}

// GetLogEntry 获取Raft日志条目
func (s *SQLiteStorage) GetLogEntry(ctx context.Context, index uint64) (*LogEntry, error) {
	query := `SELECT log_index, term, type, data, timestamp FROM raft_logs WHERE log_index = ?`
	
	row := s.db.QueryRowContext(ctx, query, index)
	
	entry := &LogEntry{}
	err := row.Scan(&entry.Index, &entry.Term, &entry.Type, &entry.Data, &entry.Timestamp)
	if err != nil {
		if err == sql.ErrNoRows {
			return nil, fmt.Errorf("log entry not found: %d", index)
		}
		return nil, err
	}

	return entry, nil
}

// GetLogEntries 获取范围内的Raft日志条目
func (s *SQLiteStorage) GetLogEntries(ctx context.Context, startIndex, endIndex uint64) ([]*LogEntry, error) {
	query := `SELECT log_index, term, type, data, timestamp FROM raft_logs 
		WHERE log_index >= ? AND log_index <= ? ORDER BY log_index`

	rows, err := s.db.QueryContext(ctx, query, startIndex, endIndex)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var entries []*LogEntry
	for rows.Next() {
		entry := &LogEntry{}
		err := rows.Scan(&entry.Index, &entry.Term, &entry.Type, &entry.Data, &entry.Timestamp)
		if err != nil {
			return nil, err
		}
		entries = append(entries, entry)
	}

	return entries, rows.Err()
}

// GetLastLogIndex 获取最后一个日志索引
func (s *SQLiteStorage) GetLastLogIndex(ctx context.Context) (uint64, error) {
	query := `SELECT COALESCE(MAX(log_index), 0) FROM raft_logs`
	
	row := s.db.QueryRowContext(ctx, query)
	
	var lastIndex uint64
	err := row.Scan(&lastIndex)
	return lastIndex, err
}

// DeleteLogEntries 删除指定索引之后的日志条目
func (s *SQLiteStorage) DeleteLogEntries(ctx context.Context, fromIndex uint64) error {
	query := `DELETE FROM raft_logs WHERE log_index >= ?`
	_, err := s.db.ExecContext(ctx, query, fromIndex)
	return err
}

// SaveMetadata 保存元数据
func (s *SQLiteStorage) SaveMetadata(ctx context.Context, key string, value []byte) error {
	query := `INSERT OR REPLACE INTO metadata (key, value, updated_at) VALUES (?, ?, ?)`
	_, err := s.db.ExecContext(ctx, query, key, value, time.Now())
	return err
}

// GetMetadata 获取元数据
func (s *SQLiteStorage) GetMetadata(ctx context.Context, key string) ([]byte, error) {
	query := `SELECT value FROM metadata WHERE key = ?`
	
	row := s.db.QueryRowContext(ctx, query, key)
	
	var value []byte
	err := row.Scan(&value)
	if err != nil {
		if err == sql.ErrNoRows {
			return nil, fmt.Errorf("metadata not found: %s", key)
		}
		return nil, err
	}

	return value, nil
}

// DeleteMetadata 删除元数据
func (s *SQLiteStorage) DeleteMetadata(ctx context.Context, key string) error {
	query := `DELETE FROM metadata WHERE key = ?`
	_, err := s.db.ExecContext(ctx, query, key)
	return err
}

// BeginTransaction 开始事务
func (s *SQLiteStorage) BeginTransaction(ctx context.Context) (Transaction, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	return &SQLiteTransaction{tx: tx}, nil
}

// Close 关闭存储
func (s *SQLiteStorage) Close() error {
	return s.db.Close()
}

// SQLiteTransaction SQLite事务实现
type SQLiteTransaction struct {
	tx *sql.Tx
}

// SaveTask 在事务中保存任务
func (t *SQLiteTransaction) SaveTask(ctx context.Context, task *task.Task) error {
	query := `INSERT INTO tasks (
		id, type, payload, status, created_at, started_at, completed_at,
		worker_id, retry_count, max_retries, timeout_seconds, result, error, scheduled_at
	) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`

	_, err := t.tx.ExecContext(ctx, query,
		task.ID, task.Type, task.Payload, int(task.Status), task.CreatedAt, task.StartedAt, task.CompletedAt,
		task.WorkerID, task.RetryCount, task.MaxRetries, task.Timeout, task.Result, task.Error, task.ScheduledAt,
	)
	return err
}

// UpdateTask 在事务中更新任务
func (t *SQLiteTransaction) UpdateTask(ctx context.Context, task *task.Task) error {
	query := `UPDATE tasks SET 
		type = ?, payload = ?, status = ?, started_at = ?, completed_at = ?,
		worker_id = ?, retry_count = ?, max_retries = ?, timeout_seconds = ?, 
		result = ?, error = ?, scheduled_at = ?
		WHERE id = ?`

	_, err := t.tx.ExecContext(ctx, query,
		task.Type, task.Payload, int(task.Status), task.StartedAt, task.CompletedAt,
		task.WorkerID, task.RetryCount, task.MaxRetries, task.Timeout,
		task.Result, task.Error, task.ScheduledAt, task.ID,
	)
	return err
}

// DeleteTask 在事务中删除任务
func (t *SQLiteTransaction) DeleteTask(ctx context.Context, taskID string) error {
	query := `DELETE FROM tasks WHERE id = ?`
	_, err := t.tx.ExecContext(ctx, query, taskID)
	return err
}

// SaveLogEntry 在事务中保存日志条目
func (t *SQLiteTransaction) SaveLogEntry(ctx context.Context, entry *LogEntry) error {
	query := `INSERT INTO raft_logs (log_index, term, type, data, timestamp) VALUES (?, ?, ?, ?, ?)`
	_, err := t.tx.ExecContext(ctx, query, entry.Index, entry.Term, entry.Type, entry.Data, entry.Timestamp)
	return err
}

// Commit 提交事务
func (t *SQLiteTransaction) Commit(ctx context.Context) error {
	return t.tx.Commit()
}

// Rollback 回滚事务
func (t *SQLiteTransaction) Rollback(ctx context.Context) error {
	return t.tx.Rollback()
}