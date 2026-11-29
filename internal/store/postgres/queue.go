package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"jobplane/internal/store"

	"github.com/google/uuid"
	"github.com/lib/pq"
)

// Default retry policy
const (
	MaxRetries        = 5
	VisibilityTimeout = 5 * time.Minute
)

// Enqueue adds a job to the execution_queue.
func (s *Store) Enqueue(ctx context.Context, tx store.DBTransaction, executionID uuid.UUID, payload json.RawMessage, visibleAfter time.Time) (int64, error) {
	if visibleAfter.IsZero() {
		visibleAfter = time.Now()
	}

	query := `
		INSERT INTO execution_queue (execution_id, tenant_id, payload, priority, visible_after)
		SELECT $1, tenant_id, $2, priority, $3
		FROM executions 
		WHERE id = $1
		RETURNING id
	`

	var executor store.DBTransaction = s.db
	if tx != nil {
		executor = tx
	}

	var id int64
	err := executor.QueryRowContext(ctx, query, executionID, payload, visibleAfter).Scan(&id)
	if err != nil {
		return 0, fmt.Errorf("failed to enqueue execution %s: %w", executionID, err)
	}

	return id, nil
}

// DequeueBatch claims up to 'limit' available jobs atomically using SELECT ... FOR UPDATE SKIP LOCKED.
// Returns nil slice if no jobs are available.
func (s *Store) DequeueBatch(ctx context.Context, tenantIDs []uuid.UUID, limit int) ([]store.QueueItem, error) {
	if limit <= 0 {
		limit = 1
	}

	// Start a transaction for the batch dequeue operation
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	// Build WHERE clause and args
	args := []interface{}{limit}
	whereClause := "WHERE visible_after <= NOW()"

	if len(tenantIDs) > 0 {
		whereClause += " AND tenant_id = ANY($2)"
		args = append(args, pq.Array(tenantIDs))
	}

	selectQuery := fmt.Sprintf(`
		SELECT id, execution_id, payload
		FROM execution_queue
		%s
		ORDER BY priority DESC, created_at ASC
		FOR UPDATE SKIP LOCKED
		LIMIT $1
	`, whereClause)

	rows, err := tx.QueryContext(ctx, selectQuery, args...)
	if err != nil {
		return nil, fmt.Errorf("batch dequeue query failed: %w", err)
	}
	defer rows.Close()

	var items []store.QueueItem
	var queueIDs []int64

	for rows.Next() {
		var queueID int64
		var item store.QueueItem
		if err := rows.Scan(&queueID, &item.ExecutionID, &item.Payload); err != nil {
			return nil, fmt.Errorf("batch dequeue scan failed: %w", err)
		}
		items = append(items, item)
		queueIDs = append(queueIDs, queueID)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("batch dequeue rows error: %w", err)
	}

	// Empty queue
	if len(items) == 0 {
		return nil, nil
	}

	// Bulk update visibility timeout for all claimed jobs
	_, err = tx.ExecContext(ctx, `
		UPDATE execution_queue 
		SET attempt = attempt + 1, visible_after = NOW() + ($1 * INTERVAL '1 second')
		WHERE id = ANY($2)
	`, VisibilityTimeout.Seconds(), pq.Array(queueIDs))
	if err != nil {
		return nil, fmt.Errorf("batch visibility update failed: %w", err)
	}

	_, err = tx.ExecContext(ctx, `
		UPDATE executions e
		SET 
			status = $1, 
			started_at = COALESCE(e.started_at, NOW()), 
			attempt = eq.attempt
		FROM execution_queue eq
		WHERE eq.id = ANY($2)
		  AND e.id = eq.execution_id
	`, store.ExecutionStatusRunning, pq.Array(queueIDs))
	if err != nil {
		return nil, fmt.Errorf("batch status update failed: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return nil, err
	}

	return items, nil
}

// Complete handles a successful job execution.
//
// It persists the artifact outcome alongside the terminal status. Callers must
// only pass a VALID artifact here; an artifact that is MISSING or INVALID while
// required must be routed to FailArtifact so it is never published as success.
func (s *Store) Complete(ctx context.Context, tx store.DBTransaction, executionID uuid.UUID, exitCode int, result store.ResultRecord) error {
	executor := s.getExecutor(tx)

	var data interface{}
	if len(result.Data) > 0 {
		data = []byte(result.Data)
	}

	// Delete from Queue
	_, err := executor.ExecContext(ctx, "DELETE FROM execution_queue WHERE execution_id = $1", executionID)
	if err != nil {
		return err
	}

	// Update History
	_, err = executor.ExecContext(ctx, `
		UPDATE executions
		SET status = $1, exit_code = $2, result = $3, finished_at = NOW(),
		    result_status = $4, result_error = $5, result_hash = $6, result_bytes = $7
		WHERE id = $8
	`, store.ExecutionStatusCompleted, exitCode, data,
		nullableString(result.Status), nullableString(result.Reason),
		nullableString(result.Hash), nullableInt(result.Bytes),
		executionID)

	return err
}

// Fail handles a failed job execution with retries.
func (s *Store) Fail(ctx context.Context, tx store.DBTransaction, executionID uuid.UUID, exitCode *int, errMsg string) error {
	executor := s.getExecutor(tx)

	// Check current attempts
	var attempt int
	err := executor.QueryRowContext(ctx, "SELECT attempt FROM execution_queue WHERE execution_id = $1", executionID).Scan(&attempt)

	isFatal := false
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			// Job not found in queue -> treat as fatal/already gone
			isFatal = true
		} else {
			// Return actual DB error to avoid accidentally retrying
			return err
		}
	} else if attempt > MaxRetries {
		isFatal = true
	}

	if !isFatal {
		// RETRY: Exponential Backoff (10s * 2^attempt)
		backoff := time.Duration(10*(1<<attempt)) * time.Second
		_, err = executor.ExecContext(ctx, `
			UPDATE execution_queue 
			SET visible_after = NOW() + ($1 * INTERVAL '1 second')
			WHERE execution_id = $2
		`, backoff.Seconds(), executionID)
		return err
	}

	// move the execution to DLQ
	_, err = executor.ExecContext(ctx,
		`INSERT INTO execution_dlq (execution_id, tenant_id, payload, error_message, attempts, failed_at) 
			SELECT execution_id, tenant_id, payload, $1, attempt, NOW() 
			FROM execution_queue WHERE execution_id = $2`,
		errMsg, executionID,
	)
	if err != nil {
		return fmt.Errorf("failed to move failed job to DLQ: %w", err)
	}

	// permanent failure
	_, err = executor.ExecContext(ctx, "DELETE FROM execution_queue WHERE execution_id = $1", executionID)
	if err != nil {
		return fmt.Errorf("failed to delete failed job from queue: %w", err)
	}

	_, err = executor.ExecContext(ctx, `
		UPDATE executions 
		SET status = $1, exit_code = $2, error_message = $3, finished_at = NOW() 
		WHERE id = $4
	`, store.ExecutionStatusFailed, exitCode, errMsg, executionID)
	return err
}

// FailArtifact handles a terminal failure caused by an unacceptable result
// artifact.
//
// Unlike Fail, this never retries: the job ran to completion and produced the
// same bytes it would produce again, so a retry would loop forever without
// changing the outcome. The execution is moved straight to the DLQ for operator
// inspection and the artifact verdict is recorded.
func (s *Store) FailArtifact(ctx context.Context, tx store.DBTransaction, executionID uuid.UUID, exitCode *int, reason string, artifact store.ResultRecord) error {
	executor := s.getExecutor(tx)

	// Move to DLQ if the execution is still queued. If it is not (already gone),
	// we still record the terminal state below.
	_, err := executor.ExecContext(ctx,
		`INSERT INTO execution_dlq (execution_id, tenant_id, payload, error_message, attempts, failed_at)
		 SELECT execution_id, tenant_id, payload, $1, attempt, NOW()
		 FROM execution_queue WHERE execution_id = $2`,
		reason, executionID,
	)
	if err != nil {
		return fmt.Errorf("failed to move artifact-failed execution to DLQ: %w", err)
	}

	_, err = executor.ExecContext(ctx, "DELETE FROM execution_queue WHERE execution_id = $1", executionID)
	if err != nil {
		return fmt.Errorf("failed to delete artifact-failed execution from queue: %w", err)
	}

	_, err = executor.ExecContext(ctx, `
		UPDATE executions
		SET status = $1, exit_code = $2, error_message = $3, finished_at = NOW(),
		    result_status = $4, result_error = $5, result_hash = $6, result_bytes = $7
		WHERE id = $8
	`, store.ExecutionStatusFailed, exitCode, reason,
		nullableString(artifact.Status), nullableString(artifact.Reason),
		nullableString(artifact.Hash), nullableInt(artifact.Bytes),
		executionID)
	return err
}

// SetVisibleAfter extends the heartbeat.
func (s *Store) SetVisibleAfter(ctx context.Context, tx store.DBTransaction, executionID uuid.UUID, visibleAfter time.Time) error {
	executor := s.getExecutor(tx)
	_, err := executor.ExecContext(ctx, `
		UPDATE execution_queue 
		SET visible_after = $1 
		WHERE execution_id = $2
	`, visibleAfter, executionID)
	return err
}

func (s *Store) Count(ctx context.Context) (int64, error) {
	var count int64
	// Count everything in the queue, including invisible (scheduled/backoff) jobs
	// to see the true backlog size.
	query := "SELECT COUNT(*) FROM execution_queue"
	err := s.db.QueryRowContext(ctx, query).Scan(&count)
	if err != nil {
		return 0, fmt.Errorf("failed to count queue: %w", err)
	}
	return count, nil
}

func (s *Store) getExecutor(tx store.DBTransaction) store.DBTransaction {
	if tx != nil {
		return tx
	}
	return s.db
}

// nullableString maps an empty string to SQL NULL so unset artifact fields
// stay NULL rather than becoming empty strings.
func nullableString(v string) interface{} {
	if v == "" {
		return nil
	}
	return v
}

// nullableInt maps a zero size to SQL NULL. Zero is never a valid artifact size
// (an empty artifact is MISSING), so 0 unambiguously means "unset".
func nullableInt(v int) interface{} {
	if v == 0 {
		return nil
	}
	return v
}
