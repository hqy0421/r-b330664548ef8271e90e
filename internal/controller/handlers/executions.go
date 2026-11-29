package handlers

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"jobplane/internal/controller/middleware"
	"jobplane/internal/result"
	"jobplane/internal/store"
	"jobplane/pkg/api"
	"log"
	"net/http"
	"strconv"
	"time"

	"github.com/google/uuid"
)

// GetExecution handles GET /executions/{id}.
// Returns the current status and result of a job run.
func (h *Handlers) GetExecution(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	executionIDStr := r.PathValue("id")
	executionID, err := uuid.Parse(executionIDStr)
	if err != nil {
		h.httpError(w, "Invalid execution id", http.StatusBadRequest)
		return
	}

	tenantID, ok := middleware.TenantIDFromContext(ctx)
	if !ok {
		h.httpError(w, "Unauthorized", http.StatusUnauthorized)
		return
	}

	execution, err := h.store.GetExecutionByID(ctx, executionID)
	if err != nil || execution.TenantID != tenantID {
		h.httpError(w, "Execution not found", http.StatusNotFound)
		return
	}

	executionResponse := &api.ExecutionResponse{
		ID:          execution.ID.String(),
		Status:      string(execution.Status),
		Priority:    execution.Priority,
		Attempt:     execution.Attempt,
		ScheduledAt: execution.ScheduledAt,
		StartedAt:   execution.StartedAt,
		CompletedAt: execution.CompletedAt,
		ExitCode:    execution.ExitCode,
		Error:       execution.ErrorMessage,
		Result:      execution.Result,
		ResultError: execution.ResultError,
		CallbackURL: execution.CallbackURL,
	}

	if execution.ResultStatus != nil {
		executionResponse.ResultStatus = *execution.ResultStatus
	}
	if execution.ResultHash != nil {
		executionResponse.ResultHash = *execution.ResultHash
	}

	if execution.CallbackStatus != nil {
		executionResponse.CallbackStatus = *execution.CallbackStatus
	}

	h.respondJson(w, http.StatusOK, executionResponse)
}

// GetDQLExecutions handles GET /executions/dlq.
// Returns a list of executions that failed to be processed.
func (h *Handlers) GetDQLExecutions(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	tenantID, ok := middleware.TenantIDFromContext(ctx)
	if !ok {
		h.httpError(w, "Unauthorized", http.StatusUnauthorized)
		return
	}

	query := r.URL.Query()
	limit := 20 // default limit
	if l := query.Get("limit"); l != "" {
		if parsed, err := strconv.Atoi(l); err == nil && parsed > 0 && parsed <= 10000 {
			limit = parsed
		}
	}

	offset := 0
	if o := query.Get("offset"); o != "" {
		if parsed, err := strconv.Atoi(o); err == nil {
			offset = parsed
		}
	}

	executions, err := h.store.ListDLQ(ctx, tenantID, limit, offset)
	if err != nil {
		h.httpError(w, "Failed to list DLQ executions", http.StatusInternalServerError)
		return
	}

	var executionResponses []api.DLQExecutionResponse
	for _, execution := range executions {
		executionResponses = append(executionResponses, api.DLQExecutionResponse{
			ID:           execution.ID,
			ExecutionID:  execution.ExecutionID.String(),
			JobID:        execution.JobID,
			JobName:      execution.JobName,
			Priority:     execution.Priority,
			ErrorMessage: execution.ErrorMessage,
			Attempts:     execution.Attempts,
			FailedAt:     execution.FailedAt,
		})
	}

	h.respondJson(w, http.StatusOK, executionResponses)
}

// RetryDQLExecution handles POST /executions/dlq/{id}/retry.
func (h *Handlers) RetryDQLExecution(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	tenantID, ok := middleware.TenantIDFromContext(ctx)
	if !ok {
		h.httpError(w, "Unauthorized", http.StatusUnauthorized)
		return
	}

	executionIDStr := r.PathValue("id")
	executionID, err := uuid.Parse(executionIDStr)
	if err != nil {
		h.httpError(w, "Invalid execution id", http.StatusBadRequest)
		return
	}

	execution, err := h.store.GetExecutionByID(ctx, executionID)
	if err != nil || execution.TenantID != tenantID {
		h.httpError(w, "Execution not found", http.StatusNotFound)
		return
	}

	newExecutionID, err := h.store.RetryFromDLQ(ctx, executionID)
	if err != nil {
		h.httpError(w, "Failed to retry DLQ execution", http.StatusInternalServerError)
		return
	}

	h.respondJson(w, http.StatusOK, api.RetryDQLExecutionResponse{
		NewExecutionID: newExecutionID.String(),
	})
}

// ---------------------------------------------------------
// Internal Worker Endpoints
// These should NOT use the Tenant Middleware.
// ---------------------------------------------------------

// InternalDequeue handles POST /internal/executions/dequeue.
// Workers call this endpoint to claim pending jobs.
func (h *Handlers) InternalDequeue(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	var req api.DequeueRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		h.httpError(w, "Invalid request body", http.StatusBadRequest)
		return
	}

	// Sanity check the concurrency limit to prevent resource exhaustion or abuse
	if req.Limit <= 0 {
		req.Limit = 1
	}
	if req.Limit > 100 { // Max batch size
		req.Limit = 100
	}

	items, err := h.store.DequeueBatch(ctx, req.TenantIDs, req.Limit)
	if err != nil {
		// Log the actual error internally, but return a generic 500 to the worker
		log.Printf("Failed to dequeue executions: %v", err)
		h.httpError(w, "Failed to dequeue executions", http.StatusInternalServerError)
		return
	}

	resp := api.DequeueResponse{
		Executions: make([]api.DequeuedExecution, 0, len(items)),
	}

	for _, item := range items {
		resp.Executions = append(resp.Executions, api.DequeuedExecution{
			ExecutionID: item.ExecutionID,
			Payload:     item.Payload,
		})
	}

	h.respondJson(w, http.StatusOK, resp)
}

// InternalHeartbeat handles PUT /internal/executions/{id}/heartbeat.
// The worker calls this to say "I'm still working on it, don't give it to anyone else."
func (h *Handlers) InternalHeartbeat(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	executionIDStr := r.PathValue("id")
	executionID, err := uuid.Parse(executionIDStr)
	if err != nil {
		h.httpError(w, "Invalid execution id", http.StatusBadRequest)
		return
	}

	// Extend visibility by some time from now
	newVisibility := time.Now().Add(h.config.VisibilityExtension)

	if err := h.store.SetVisibleAfter(ctx, nil, executionID, newVisibility); err != nil {
		h.httpError(w, "Failed to update heartbeat", http.StatusInternalServerError)
		return
	}

	w.WriteHeader(http.StatusOK)
}

// InternalUpdateResult handles PUT /internal/executions/{id}/result.
// The worker calls this when the job finishes or crashes.
//
// This handler is the single place where a result artifact is turned into
// durable state. It:
//
//   - re-evaluates the artifact against the job's operator-supplied contract
//     (the controller, not the worker, is authoritative),
//   - fails executions whose required artifact is missing or invalid with a
//     clear, terminal reason (never retrying an identical rerun forever),
//   - preserves success semantics for jobs with optional artifacts, while still
//     recording whether the artifact was missing, invalid, or valid, and
//   - treats a repeated acknowledgement of an already-finalized execution as
//     idempotent when it carries the same artifact, and rejects it with 409 when
//     it would publish a different artifact.
func (h *Handlers) InternalUpdateResult(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	executionIDStr := r.PathValue("id")
	executionID, err := uuid.Parse(executionIDStr)
	if err != nil {
		h.httpError(w, "Invalid execution id", http.StatusBadRequest)
		return
	}

	var req api.ExecutionResultRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		h.httpError(w, "Invalid body", http.StatusBadRequest)
		return
	}

	// Load the execution: it anchors both the job's result contract and the
	// idempotency decision for acknowledgement retries.
	execution, err := h.store.GetExecutionByID(ctx, executionID)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			h.httpError(w, "Execution not found", http.StatusNotFound)
			return
		}
		log.Printf("Failed to load execution %s: %v", executionID, err)
		h.httpError(w, "Failed to load execution", http.StatusInternalServerError)
		return
	}

	contract := h.resultContract(ctx, execution)
	outcome := classifyResult(contract, req)

	// Idempotency: a retried acknowledgement must not publish a second,
	// different artifact for the same execution.
	if execution != nil && isTerminalExecution(execution.Status) {
		if terminalMatches(execution, outcome) {
			w.WriteHeader(http.StatusOK)
			return
		}
		h.respondJson(w, http.StatusConflict, api.ErrorResponse{
			Error:   "execution already finalized with a different result",
			Code:    strconv.Itoa(http.StatusConflict),
			Details: "result acknowledgements must be idempotent",
		})
		return
	}

	if outcome.failed {
		if outcome.artifactFailure {
			// Terminal: an identical rerun yields an identical artifact, so
			// retrying would loop forever. Go straight to the DLQ.
			err = h.store.FailArtifact(ctx, nil, executionID, req.ExitCode, outcome.errorMessage, outcome.record)
		} else {
			err = h.store.Fail(ctx, nil, executionID, req.ExitCode, outcome.errorMessage)
		}
		if err != nil {
			h.httpError(w, "Failed to mark failed", http.StatusInternalServerError)
			return
		}
	} else {
		if err := h.store.Complete(ctx, nil, executionID, 0, outcome.record); err != nil {
			h.httpError(w, "Failed to mark complete", http.StatusInternalServerError)
			return
		}
	}

	if h.webhook != nil {
		go func() {
			if err := h.triggerWebhook(context.Background(), executionID); err != nil {
				log.Printf("[webhook] triggerWebhook failed for %s: %v", executionID, err)
			}
		}()
	}

	w.WriteHeader(http.StatusOK)
}

// resultOutcome is the terminal state a result acknowledgement would persist.
type resultOutcome struct {
	failed          bool
	artifactFailure bool
	errorMessage    string
	status          string // terminal execution status: SUCCEEDED or FAILED
	record          store.ResultRecord
}

// classifyResult applies the required/optional artifact policy to a worker's
// acknowledgement. It is deterministic for a given request and contract, so the
// same acknowledgement always yields the same outcome (needed for idempotency).
//
// A non-zero exit code means the job itself failed and is retriable; the
// artifact contract is only meaningful when the job claims to have completed
// (exit code 0). That distinction keeps genuine runtime crashes retriable while
// making contract violations terminal.
func classifyResult(contract *result.Contract, req api.ExecutionResultRequest) resultOutcome {
	if req.ExitCode == nil || *req.ExitCode != 0 {
		msg := req.Error
		if msg == "" {
			if req.ExitCode != nil {
				msg = fmt.Sprintf("Exit code %d", *req.ExitCode)
			} else {
				msg = "no exit code reported"
			}
		}
		return resultOutcome{
			failed:       true,
			errorMessage: msg,
			status:       string(store.ExecutionStatusFailed),
		}
	}

	// The job claims to have completed. Evaluate the artifact against the
	// contract; a required artifact that is not satisfied is terminal even when
	// the worker reported it as an error (exit_code 0 + error message), because
	// rerunning would produce an identical malformed artifact.
	artifact := artifactFromRequest(contract, req)
	if contract.IsRequired() && artifact.Status != result.StatusValid {
		return resultOutcome{
			failed:          true,
			artifactFailure: true,
			errorMessage:    "required result artifact not satisfied: " + artifact.Reason,
			status:          string(store.ExecutionStatusFailed),
			record:          artifactRecord(artifact),
		}
	}

	if req.Error != "" {
		return resultOutcome{
			failed:       true,
			errorMessage: req.Error,
			status:       string(store.ExecutionStatusFailed),
		}
	}

	return resultOutcome{
		failed: false,
		status: string(store.ExecutionStatusCompleted),
		record: artifactRecord(artifact),
	}
}

// artifactFromRequest derives the artifact verdict for an acknowledgement. A
// worker-supplied verdict is honored, but a VALID verdict is re-validated
// against the contract so a worker cannot publish an out-of-contract artifact.
func artifactFromRequest(contract *result.Contract, req api.ExecutionResultRequest) result.Artifact {
	switch req.ResultStatus {
	case string(result.StatusValid):
		return result.EvaluateBytes(contract, req.Result)
	case string(result.StatusMissing):
		reason := req.ResultReason
		if reason == "" {
			reason = "result artifact missing"
		}
		return result.Artifact{Status: result.StatusMissing, Reason: reason}
	case string(result.StatusInvalid):
		reason := req.ResultReason
		if reason == "" {
			reason = "result artifact rejected by worker"
		}
		return result.Artifact{Status: result.StatusInvalid, Reason: reason}
	case "":
		// Legacy worker: derive the verdict from the payload alone. A nil
		// json.RawMessage marshals to the literal "null", so treat that as an
		// absent artifact rather than a valid null document.
		if isAbsentResult(req.Result) {
			return result.Artifact{Status: result.StatusMissing, Reason: "result artifact not provided"}
		}
		return result.EvaluateBytes(contract, req.Result)
	default:
		return result.Artifact{
			Status: result.StatusInvalid,
			Reason: fmt.Sprintf("unknown result_status %q", req.ResultStatus),
		}
	}
}

// isAbsentResult reports whether the acknowledgement omitted an artifact.
func isAbsentResult(raw json.RawMessage) bool {
	if len(raw) == 0 {
		return true
	}
	return string(bytes.TrimSpace(raw)) == "null"
}

// artifactRecord converts an evaluated artifact into its persisted form. Only a
// VALID artifact carries data, so a missing/invalid artifact is never published.
func artifactRecord(a result.Artifact) store.ResultRecord {
	rec := store.ResultRecord{
		Status: string(a.Status),
		Reason: a.Reason,
		Hash:   a.Hash,
		Bytes:  a.Bytes,
	}
	if a.Status == result.StatusValid {
		rec.Data = a.Data
	}
	return rec
}

// resultContract resolves the job's result contract. Jobs without a stored
// contract (legacy jobs) or with an unparsable one are treated as optional so a
// corrupt row cannot silently reject every artifact.
func (h *Handlers) resultContract(ctx context.Context, execution *store.Execution) *result.Contract {
	if execution == nil {
		return nil
	}
	job, err := h.store.GetJobByID(ctx, execution.JobID)
	if err != nil || job == nil {
		if err != nil {
			log.Printf("Failed to load job %s for result contract: %v", execution.JobID, err)
		}
		return nil
	}
	contract, err := result.ParseContract(job.ResultContract)
	if err != nil {
		log.Printf("Ignoring invalid stored result contract for job %s: %v", job.ID, err)
		return nil
	}
	return contract
}

func isTerminalExecution(status store.ExecutionStatus) bool {
	switch status {
	case store.ExecutionStatusCompleted, store.ExecutionStatusFailed, store.ExecutionStatusCancelled:
		return true
	default:
		return false
	}
}

// terminalMatches reports whether an already-finalized execution is identical
// to what this acknowledgement would persist.
func terminalMatches(execution *store.Execution, outcome resultOutcome) bool {
	if string(execution.Status) != outcome.status {
		return false
	}
	if outcome.failed {
		return derefString(execution.ErrorMessage) == outcome.errorMessage
	}
	if existingArtifactStatus(execution) != outcome.record.Status {
		return false
	}
	if outcome.record.Status == string(result.StatusValid) {
		return derefString(execution.ResultHash) == outcome.record.Hash
	}
	return true
}

// existingArtifactStatus reconstructs the artifact status of a finalized
// execution, tolerating rows written before result_status existed.
func existingArtifactStatus(e *store.Execution) string {
	if e.ResultStatus != nil && *e.ResultStatus != "" {
		return *e.ResultStatus
	}
	if len(e.Result) > 0 {
		return string(result.StatusValid)
	}
	return string(result.StatusMissing)
}

func derefString(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

func (h *Handlers) triggerWebhook(ctx context.Context, executionID uuid.UUID) error {
	if h.webhook == nil {
		return nil
	}

	execution, err := h.store.GetExecutionByID(ctx, executionID)
	if err != nil {
		return err
	}

	if execution.CallbackURL == nil {
		return nil
	}

	h.webhook.Deliver(ctx, execution)

	return nil
}
