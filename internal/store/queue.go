// Package store contains the database layer for jobplane.
package store

import (
	"context"
	"encoding/json"
	"time"

	"github.com/google/uuid"
)

// Queue defines the interface for job queue operations.
// Implementations must use SELECT ... FOR UPDATE SKIP LOCKED semantics.
type Queue interface {
	// Enqueue adds a new execution to the queue.
	Enqueue(ctx context.Context, tx DBTransaction, executionID uuid.UUID, payload json.RawMessage, visibleAfter time.Time) (int64, error)

	// DequeueBatch claims up to 'limit' available executions atomically.
	// Returns nil slice if queue is empty.
	DequeueBatch(ctx context.Context, tenantIDs []uuid.UUID, limit int) ([]QueueItem, error)

	// Complete marks execution as SUCCEEDED/COMPLETED and saves the exit code
	// and the accepted result artifact.
	Complete(ctx context.Context, tx DBTransaction, executionID uuid.UUID, exitCode int, result ResultRecord) error

	// Fail marks execution as FAILED.
	// If retries are exhausted, it saves the errMsg.
	Fail(ctx context.Context, tx DBTransaction, executionID uuid.UUID, exitCode *int, errMsg string) error

	// FailArtifact marks an execution FAILED because its result artifact
	// violated the contract. This is a terminal outcome: it is not retried
	// (an identical run would produce an identical artifact) and the reason is
	// persisted for operators. The artifact status/reason/hash are recorded.
	FailArtifact(ctx context.Context, tx DBTransaction, executionID uuid.UUID, exitCode *int, reason string, artifact ResultRecord) error

	// SetVisibleAfter extends the visibility timeout (heartbeat).
	SetVisibleAfter(ctx context.Context, tx DBTransaction, executionID uuid.UUID, visibleAfter time.Time) error

	// Count tracks count of items in queue
	Count(ctx context.Context) (int64, error)

	// CountRunningExecutions returns the number of executions currently
	// running for a given tenant (status = RUNNING).
	CountRunningExecutions(ctx context.Context, tx DBTransaction, tenantID uuid.UUID) (int64, error)
}

// QueueItem represents a dequeued execution from the queue.
type QueueItem struct {
	ExecutionID uuid.UUID
	Payload     json.RawMessage
}

// ResultRecord is the artifact outcome that is persisted with an execution.
//
// Status is always one of MISSING/INVALID/VALID. Data is non-nil only for VALID.
// Hash identifies the exact artifact bytes; Reason explains MISSING/INVALID.
type ResultRecord struct {
	Status string
	Reason string
	Hash   string
	Bytes  int
	Data   json.RawMessage
}
