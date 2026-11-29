package handlers

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"jobplane/internal/controller/middleware"
	"jobplane/internal/store"
	"jobplane/pkg/api"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestGetExecution(t *testing.T) {
	tenantID := uuid.New()
	executionID := uuid.New()
	otherTenantID := uuid.New()

	validExecution := &store.Execution{
		ID:       executionID,
		TenantID: tenantID,
		Status:   store.ExecutionStatusPending,
	}

	tests := []struct {
		name           string
		executionID    string
		mockSetup      func(*mockStore)
		expectedStatus int
	}{
		{
			name:        "Success",
			executionID: executionID.String(),
			mockSetup: func(m *mockStore) {
				m.getExecutionResp = validExecution
			},
			expectedStatus: http.StatusOK,
		},
		{
			name:           "Invalid UUID",
			executionID:    "not-a-uuid",
			mockSetup:      func(m *mockStore) {},
			expectedStatus: http.StatusBadRequest,
		},
		{
			name:        "Execution Not Found",
			executionID: executionID.String(),
			mockSetup: func(m *mockStore) {
				m.getExecutionErr = errors.New("db error or not found")
			},
			expectedStatus: http.StatusNotFound,
		},
		{
			name:        "Access Denied to Different Tenant",
			executionID: executionID.String(),
			mockSetup: func(m *mockStore) {
				m.getExecutionResp = &store.Execution{
					ID:       executionID,
					TenantID: otherTenantID, // Mismatch
				}
			},
			expectedStatus: http.StatusNotFound, // Security: Mask as 404
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Setup
			mock := &mockStore{}
			if tt.mockSetup != nil {
				tt.mockSetup(mock)
			}

			h := New(mock, HandlerConfig{})

			// Request
			mux := http.NewServeMux()
			mux.HandleFunc("GET /executions/{id}", h.GetExecution)

			req := httptest.NewRequest(http.MethodGet, "/executions/"+tt.executionID, nil)
			rr := httptest.NewRecorder()

			// Inject tenant to context
			ctx := middleware.NewContextWithTenant(req.Context(), &store.Tenant{ID: tenantID})
			req = req.WithContext(ctx)

			// Execute
			mux.ServeHTTP(rr, req)

			// Assertions
			if rr.Code != tt.expectedStatus {
				t.Errorf("handler returned wrong status code: got %d want %d", rr.Code, tt.expectedStatus)
			}
		})
	}
}

func TestInternalDequeue(t *testing.T) {
	tenantID := uuid.New()
	execID := uuid.New()
	payload := json.RawMessage(`{"job":{"id":"` + uuid.New().String() + `"}}`)

	tests := []struct {
		name           string
		reqBody        any
		mockSetup      func(*mockStore)
		expectedStatus int
		expectCount    int
	}{
		{
			name: "Success - Returns Claimed Executions",
			reqBody: api.DequeueRequest{
				Limit:     5,
				TenantIDs: []uuid.UUID{tenantID},
			},
			mockSetup: func(m *mockStore) {
				m.dequeueBatchResp = []store.QueueItem{
					{ExecutionID: execID, Payload: payload},
					{ExecutionID: execID, Payload: payload},
				}
			},
			expectedStatus: http.StatusOK,
			expectCount:    2,
		},
		{
			name: "Success - Empty Queue (Returns 200 with 0 items)",
			reqBody: api.DequeueRequest{
				Limit: 5,
			},
			mockSetup: func(m *mockStore) {
				m.dequeueBatchResp = []store.QueueItem{}
			},
			expectedStatus: http.StatusOK,
			expectCount:    0,
		},
		{
			name:    "Invalid JSON Body",
			reqBody: "this-is-not-json",
			mockSetup: func(m *mockStore) {
				// Should not reach the store
			},
			expectedStatus: http.StatusBadRequest,
		},
		{
			name: "Store Error - Returns 500",
			reqBody: api.DequeueRequest{
				Limit: 1,
			},
			mockSetup: func(m *mockStore) {
				m.dequeueBatchErr = errors.New("database connection lost")
			},
			expectedStatus: http.StatusInternalServerError,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mock := &mockStore{}
			if tt.mockSetup != nil {
				tt.mockSetup(mock)
			}

			h := New(mock, HandlerConfig{})

			var bodyBytes []byte
			if str, ok := tt.reqBody.(string); ok {
				bodyBytes = []byte(str)
			} else {
				bodyBytes, _ = json.Marshal(tt.reqBody)
			}

			req := httptest.NewRequest(http.MethodPost, "/internal/executions/dequeue", bytes.NewBuffer(bodyBytes))
			req.Header.Set("Content-Type", "application/json")
			rr := httptest.NewRecorder()

			h.InternalDequeue(rr, req)

			if rr.Code != tt.expectedStatus {
				t.Errorf("expected status %d, got %d", tt.expectedStatus, rr.Code)
			}

			// For successful responses, verify the payload structure
			if rr.Code == http.StatusOK {
				var resp api.DequeueResponse
				if err := json.NewDecoder(rr.Body).Decode(&resp); err != nil {
					t.Fatalf("failed to decode response: %v", err)
				}

				if len(resp.Executions) != tt.expectCount {
					t.Errorf("expected %d executions, got %d", tt.expectCount, len(resp.Executions))
				}

				// If we expected items, do a quick sanity check on the ID
				if tt.expectCount > 0 {
					if resp.Executions[0].ExecutionID != execID {
						t.Errorf("expected execution ID %s, got %s", execID, resp.Executions[0].ExecutionID)
					}
				}
			}
		})
	}
}

func TestInternalHeartbeat(t *testing.T) {
	executionID := uuid.New()

	tests := []struct {
		name           string
		executionID    string
		mockSetup      func(*mockStore)
		expectedStatus int
		verify         func(time.Time, int16)
	}{
		{
			name:           "Success",
			executionID:    executionID.String(),
			mockSetup:      func(m *mockStore) {},
			expectedStatus: http.StatusOK,
			verify: func(newVisibility time.Time, atLeastDiff int16) {
				diff := time.Until(newVisibility).Minutes()
				if int16(diff) < atLeastDiff-1 { // play safe because of int conversion
					t.Errorf("handler updated the visibility wrong: got %v want %v", newVisibility, newVisibility)
				}
			},
		},
		{
			name:           "Invalid UUID",
			executionID:    "invalid",
			mockSetup:      func(m *mockStore) {},
			expectedStatus: http.StatusBadRequest,
		},
		{
			name:        "Store Error",
			executionID: executionID.String(),
			mockSetup: func(m *mockStore) {
				m.setVisibleErr = errors.New("db failed")
			},
			expectedStatus: http.StatusInternalServerError,
		},
	}

	for _, tt := range tests {
		t.Run(t.Name(), func(t *testing.T) {
			mock := &mockStore{}
			if tt.mockSetup != nil {
				tt.mockSetup(mock)
			}

			h := New(mock, HandlerConfig{
				VisibilityExtension: 10 * time.Minute,
			})

			mux := http.NewServeMux()
			mux.HandleFunc("/internal/executions/{id}/heartbeat", h.InternalHeartbeat)

			req := httptest.NewRequest("PUT", "/internal/executions/"+tt.executionID+"/heartbeat", nil)
			rr := httptest.NewRecorder()

			mux.ServeHTTP(rr, req)

			if rr.Code != tt.expectedStatus {
				t.Errorf("handler returned wrong status code: got %d want %d", rr.Code, tt.expectedStatus)
			}

			if tt.verify != nil {
				tt.verify(mock.capturedVisibleAfter, 10)
			}
		})
	}
}

func TestInternalUpdateResult(t *testing.T) {
	executionID := uuid.New()
	callbackURL := "https://hooks.example.com/jobs"

	tests := []struct {
		name           string
		executionID    string
		body           string
		mockSetup      func(*mockStore)
		expectedStatus int
		expectWebhook  bool
		verify         func(*testing.T, *mockStore)
	}{
		{
			name:        "Success - Completed with callback",
			executionID: executionID.String(),
			body:        `{"exit_code": 0, "error": ""}`,
			mockSetup: func(m *mockStore) {
				m.getExecutionResp = &store.Execution{
					ID:          executionID,
					CallbackURL: &callbackURL,
					Status:      store.ExecutionStatusRunning,
				}
			},
			expectedStatus: http.StatusOK,
			expectWebhook:  true,
			verify: func(t *testing.T, m *mockStore) {
				if len(m.capturedComplete) != 1 {
					t.Fatalf("expected 1 Complete call, got %d", len(m.capturedComplete))
				}
				// Legacy payload without a result: artifact recorded as MISSING,
				// but the job still succeeds because the artifact is optional.
				if m.capturedComplete[0].Result.Status != store.ResultStatusMissing {
					t.Errorf("expected artifact status MISSING, got %q", m.capturedComplete[0].Result.Status)
				}
			},
		},
		{
			name:        "Success - Completed without callback",
			executionID: executionID.String(),
			body:        `{"exit_code": 0, "error": ""}`,
			mockSetup: func(m *mockStore) {
				m.getExecutionResp = &store.Execution{
					ID:     executionID,
					Status: store.ExecutionStatusRunning,
				}
			},
			expectedStatus: http.StatusOK,
			expectWebhook:  false,
		},
		{
			name:        "Success - Valid artifact",
			executionID: executionID.String(),
			body:        `{"exit_code": 0, "error": "", "result": {"score": 42}, "result_status": "VALID"}`,
			mockSetup: func(m *mockStore) {
				m.getExecutionResp = &store.Execution{
					ID:     executionID,
					Status: store.ExecutionStatusRunning,
				}
			},
			expectedStatus: http.StatusOK,
			verify: func(t *testing.T, m *mockStore) {
				if len(m.capturedComplete) != 1 {
					t.Fatalf("expected 1 Complete call, got %d", len(m.capturedComplete))
				}
				rec := m.capturedComplete[0].Result
				if rec.Status != store.ResultStatusValid {
					t.Errorf("expected VALID, got %q", rec.Status)
				}
				if rec.Hash == "" {
					t.Error("expected a non-empty artifact hash")
				}
				if len(rec.Data) == 0 {
					t.Error("expected artifact data for a VALID artifact")
				}
			},
		},
		{
			// A legacy acknowledgement serializes an absent result as the
			// literal JSON "null". That must be treated as MISSING, not a valid
			// null document.
			name:        "Success - legacy acknowledgement with null result",
			executionID: executionID.String(),
			body:        `{"exit_code": 0, "error": "", "result": null}`,
			mockSetup: func(m *mockStore) {
				m.getExecutionResp = &store.Execution{
					ID:     executionID,
					Status: store.ExecutionStatusRunning,
				}
			},
			expectedStatus: http.StatusOK,
			verify: func(t *testing.T, m *mockStore) {
				if len(m.capturedComplete) != 1 {
					t.Fatalf("expected 1 Complete call, got %d", len(m.capturedComplete))
				}
				if m.capturedComplete[0].Result.Status != store.ResultStatusMissing {
					t.Errorf("expected MISSING, got %q", m.capturedComplete[0].Result.Status)
				}
				if len(m.capturedComplete[0].Result.Data) != 0 {
					t.Error("null result must not be published as data")
				}
			},
		},
		{
			name:        "Success - Failed execution with callback",
			executionID: executionID.String(),
			body:        `{"exit_code": 1, "error": "process crashed"}`,
			mockSetup: func(m *mockStore) {
				m.getExecutionResp = &store.Execution{
					ID:          executionID,
					CallbackURL: &callbackURL,
					Status:      store.ExecutionStatusRunning,
				}
			},
			expectedStatus: http.StatusOK,
			expectWebhook:  true,
			verify: func(t *testing.T, m *mockStore) {
				if len(m.capturedFails) != 1 {
					t.Fatalf("expected 1 Fail call, got %d", len(m.capturedFails))
				}
				if m.capturedFails[0].ErrMsg != "process crashed" {
					t.Errorf("got error %q, want %q", m.capturedFails[0].ErrMsg, "process crashed")
				}
			},
		},
		{
			name:        "Required artifact missing - terminal artifact failure",
			executionID: executionID.String(),
			body:        `{"exit_code": 0, "error": ""}`,
			mockSetup: func(m *mockStore) {
				m.getExecutionResp = &store.Execution{
					ID:     executionID,
					JobID:  uuid.New(),
					Status: store.ExecutionStatusRunning,
				}
				m.getJobByIDResp = &store.Job{
					ID:             m.getExecutionResp.JobID,
					ResultContract: json.RawMessage(`{"required": true}`),
				}
			},
			expectedStatus: http.StatusOK,
			verify: func(t *testing.T, m *mockStore) {
				if len(m.capturedComplete) != 0 {
					t.Fatalf("required artifact missing must not Complete, got %d calls", len(m.capturedComplete))
				}
				if len(m.capturedFailArtifacts) != 1 {
					t.Fatalf("expected 1 FailArtifact call, got %d", len(m.capturedFailArtifacts))
				}
				fa := m.capturedFailArtifacts[0]
				if fa.Artifact.Status != store.ResultStatusMissing {
					t.Errorf("expected artifact status MISSING, got %q", fa.Artifact.Status)
				}
				if fa.Reason == "" {
					t.Error("expected a clear failure reason")
				}
			},
		},
		{
			name:        "Required artifact invalid JSON - terminal artifact failure",
			executionID: executionID.String(),
			body:        `{"exit_code": 0, "error": "", "result": "not-an-object", "result_status": "VALID"}`,
			mockSetup: func(m *mockStore) {
				m.getExecutionResp = &store.Execution{
					ID:     executionID,
					JobID:  uuid.New(),
					Status: store.ExecutionStatusRunning,
				}
				m.getJobByIDResp = &store.Job{
					ID:             m.getExecutionResp.JobID,
					ResultContract: json.RawMessage(`{"required": true, "schema": {"type": "object"}}`),
				}
			},
			expectedStatus: http.StatusOK,
			verify: func(t *testing.T, m *mockStore) {
				if len(m.capturedFailArtifacts) != 1 {
					t.Fatalf("expected 1 FailArtifact call, got %d", len(m.capturedFailArtifacts))
				}
				if m.capturedFailArtifacts[0].Artifact.Status != store.ResultStatusInvalid {
					t.Errorf("expected INVALID, got %q", m.capturedFailArtifacts[0].Artifact.Status)
				}
			},
		},
		{
			// The worker reports a contract failure as exit_code 0 plus an
			// error message. That must be routed to the terminal FailArtifact
			// path, not the retriable Fail path, or a malformed artifact would
			// be retried forever.
			name:        "Required artifact missing - worker-reported error stays terminal",
			executionID: executionID.String(),
			body:        `{"exit_code": 0, "error": "required result artifact not satisfied: result.json not found", "result_status": "MISSING", "result_reason": "result.json not found"}`,
			mockSetup: func(m *mockStore) {
				m.getExecutionResp = &store.Execution{
					ID:     executionID,
					JobID:  uuid.New(),
					Status: store.ExecutionStatusRunning,
				}
				m.getJobByIDResp = &store.Job{
					ID:             m.getExecutionResp.JobID,
					ResultContract: json.RawMessage(`{"required": true}`),
				}
			},
			expectedStatus: http.StatusOK,
			verify: func(t *testing.T, m *mockStore) {
				if len(m.capturedFails) != 0 {
					t.Fatalf("contract violation must not use retriable Fail, got %d calls", len(m.capturedFails))
				}
				if len(m.capturedFailArtifacts) != 1 {
					t.Fatalf("expected 1 FailArtifact call, got %d", len(m.capturedFailArtifacts))
				}
				fa := m.capturedFailArtifacts[0]
				if fa.Artifact.Status != store.ResultStatusMissing {
					t.Errorf("expected artifact status MISSING, got %q", fa.Artifact.Status)
				}
			},
		},
		{
			name:        "Idempotent repeat - already finalized with same artifact",
			executionID: executionID.String(),
			body:        `{"exit_code": 0, "error": ""}`,
			mockSetup: func(m *mockStore) {
				status := store.ResultStatusMissing
				m.getExecutionResp = &store.Execution{
					ID:           executionID,
					Status:       store.ExecutionStatusCompleted,
					ResultStatus: &status,
				}
			},
			expectedStatus: http.StatusOK,
			expectWebhook:  false,
			verify: func(t *testing.T, m *mockStore) {
				if len(m.capturedComplete) != 0 {
					t.Errorf("idempotent repeat must not re-publish, got %d Complete calls", len(m.capturedComplete))
				}
			},
		},
		{
			name:        "Conflict - already finalized with a different artifact",
			executionID: executionID.String(),
			body:        `{"exit_code": 0, "error": "", "result": {"score": 1}, "result_status": "VALID"}`,
			mockSetup: func(m *mockStore) {
				status := store.ResultStatusValid
				hash := "deadbeef"
				m.getExecutionResp = &store.Execution{
					ID:           executionID,
					Status:       store.ExecutionStatusCompleted,
					ResultStatus: &status,
					ResultHash:   &hash,
				}
			},
			expectedStatus: http.StatusConflict,
			expectWebhook:  false,
			verify: func(t *testing.T, m *mockStore) {
				if len(m.capturedComplete) != 0 {
					t.Errorf("conflicting ack must not publish, got %d Complete calls", len(m.capturedComplete))
				}
			},
		},
		{
			name:           "Invalid UUID",
			executionID:    "bad-id",
			body:           `{"exit_code": 0}`,
			mockSetup:      func(m *mockStore) {},
			expectedStatus: http.StatusBadRequest,
			expectWebhook:  false,
		},
		{
			name:           "Invalid Body",
			executionID:    executionID.String(),
			body:           `{invalid-json}`,
			mockSetup:      func(m *mockStore) {},
			expectedStatus: http.StatusBadRequest,
			expectWebhook:  false,
		},
		{
			name:        "Store Complete Error",
			executionID: executionID.String(),
			body:        `{"exit_code": 0}`,
			mockSetup: func(m *mockStore) {
				m.completeErr = errors.New("db failed")
			},
			expectedStatus: http.StatusInternalServerError,
			expectWebhook:  false,
		},
		{
			name:        "Store Fail Error",
			executionID: executionID.String(),
			body:        `{"exit_code": 1, "error": "oops"}`,
			mockSetup: func(m *mockStore) {
				m.failErr = errors.New("db failed")
			},
			expectedStatus: http.StatusInternalServerError,
			expectWebhook:  false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mock := &mockStore{}
			if tt.mockSetup != nil {
				tt.mockSetup(mock)
			}
			wd := &mockWebhookDispatcher{}
			h := New(mock, HandlerConfig{}).WithWebhook(wd)

			mux := http.NewServeMux()
			mux.HandleFunc("PUT /internal/executions/{id}/result", h.InternalUpdateResult)

			req := httptest.NewRequest(http.MethodPut, "/internal/executions/"+tt.executionID+"/result", bytes.NewBufferString(tt.body))
			rr := httptest.NewRecorder()

			mux.ServeHTTP(rr, req)

			if rr.Code != tt.expectedStatus {
				t.Errorf("handler returned wrong status code: got %v want %v body: %s",
					rr.Code, tt.expectedStatus, rr.Body.String())
			}

			// Give the goroutine a moment to fire
			time.Sleep(10 * time.Millisecond)

			if tt.expectWebhook && wd.called() == 0 {
				t.Error("expected webhook to be triggered, but it was not")
			}
			if !tt.expectWebhook && wd.called() > 0 {
				t.Error("expected no webhook trigger, but it was called")
			}

			if tt.verify != nil {
				tt.verify(t, mock)
			}
		})
	}
}

func TestGetDLQExecutions(t *testing.T) {
	tenantID := uuid.New()
	executionID := uuid.New()

	tests := []struct {
		name           string
		queryParams    string
		mockSetup      func()
		expectedStatus int
	}{
		{
			name:        "Success - Default Params",
			queryParams: "",
			mockSetup: func() {
				listDLQResp = []store.DLQEntry{
					{
						ID:          1,
						ExecutionID: executionID,
						TenantID:    tenantID,
						JobID:       uuid.New().String(),
						JobName:     "test-job",
						Priority:    50,
						Attempts:    5,
					},
				}
				listDLQErr = nil
			},
			expectedStatus: http.StatusOK,
		},
		{
			name:        "Success - Empty DLQ",
			queryParams: "",
			mockSetup: func() {
				listDLQResp = []store.DLQEntry{}
				listDLQErr = nil
			},
			expectedStatus: http.StatusOK,
		},
		{
			name:        "Store Error",
			queryParams: "",
			mockSetup: func() {
				listDLQResp = nil
				listDLQErr = errors.New("db failed")
			},
			expectedStatus: http.StatusInternalServerError,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mock := &mockStore{}
			if tt.mockSetup != nil {
				tt.mockSetup()
			}

			h := New(mock, HandlerConfig{})

			mux := http.NewServeMux()
			mux.HandleFunc("GET /executions/dlq", h.GetDQLExecutions)

			req := httptest.NewRequest(http.MethodGet, "/executions/dlq"+tt.queryParams, nil)
			rr := httptest.NewRecorder()

			ctx := middleware.NewContextWithTenant(req.Context(), &store.Tenant{ID: tenantID})
			req = req.WithContext(ctx)

			mux.ServeHTTP(rr, req)

			if rr.Code != tt.expectedStatus {
				t.Errorf("handler returned wrong status code: got %d want %d", rr.Code, tt.expectedStatus)
			}
		})
	}
}

func TestRetryDLQExecution(t *testing.T) {
	tenantID := uuid.New()
	executionID := uuid.New()
	newExecutionID := uuid.New()

	tests := []struct {
		name           string
		executionID    string
		mockSetup      func(*mockStore)
		expectedStatus int
	}{
		{
			name:        "Success",
			executionID: executionID.String(),
			mockSetup: func(m *mockStore) {
				m.getExecutionResp = &store.Execution{
					ID:       executionID,
					TenantID: tenantID,
					Status:   store.ExecutionStatusFailed,
				}
				retryFromDLQResp = newExecutionID
				retryFromDLQErr = nil
			},
			expectedStatus: http.StatusOK,
		},
		{
			name:           "Invalid UUID",
			executionID:    "not-a-uuid",
			mockSetup:      func(m *mockStore) {},
			expectedStatus: http.StatusBadRequest,
		},
		{
			name:        "Execution Not Found",
			executionID: executionID.String(),
			mockSetup: func(m *mockStore) {
				m.getExecutionErr = errors.New("not found")
			},
			expectedStatus: http.StatusNotFound,
		},
		{
			name:        "Wrong Tenant",
			executionID: executionID.String(),
			mockSetup: func(m *mockStore) {
				m.getExecutionResp = &store.Execution{
					ID:       executionID,
					TenantID: uuid.New(),
					Status:   store.ExecutionStatusFailed,
				}
			},
			expectedStatus: http.StatusNotFound,
		},
		{
			name:        "Retry Store Error",
			executionID: executionID.String(),
			mockSetup: func(m *mockStore) {
				m.getExecutionResp = &store.Execution{
					ID:       executionID,
					TenantID: tenantID,
					Status:   store.ExecutionStatusFailed,
				}
				retryFromDLQErr = errors.New("db failed")
			},
			expectedStatus: http.StatusInternalServerError,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mock := &mockStore{}
			if tt.mockSetup != nil {
				tt.mockSetup(mock)
			}

			h := New(mock, HandlerConfig{})

			mux := http.NewServeMux()
			mux.HandleFunc("POST /executions/dlq/{id}/retry", h.RetryDQLExecution)

			req := httptest.NewRequest(http.MethodPost, "/executions/dlq/"+tt.executionID+"/retry", nil)
			rr := httptest.NewRecorder()

			ctx := middleware.NewContextWithTenant(req.Context(), &store.Tenant{ID: tenantID})
			req = req.WithContext(ctx)

			mux.ServeHTTP(rr, req)

			if rr.Code != tt.expectedStatus {
				t.Errorf("handler returned wrong status code: got %d want %d, body: %s", rr.Code, tt.expectedStatus, rr.Body.String())
			}
		})
	}
}

func TestTriggerWebhook(t *testing.T) {
	executionID := uuid.New()
	callbackURL := "https://hooks.example.com/done"

	tests := []struct {
		name          string
		webhook       *mockWebhookDispatcher // nil = no dispatcher
		mockSetup     func(*mockStore)
		expectDeliver bool
		expectErr     bool
	}{
		{
			name:    "Delivers when callback URL exists",
			webhook: &mockWebhookDispatcher{},
			mockSetup: func(m *mockStore) {
				m.getExecutionResp = &store.Execution{
					ID:          executionID,
					CallbackURL: &callbackURL,
					Status:      store.ExecutionStatusCompleted,
				}
			},
			expectDeliver: true,
			expectErr:     false,
		},
		{
			name:    "Skips when callback URL is nil",
			webhook: &mockWebhookDispatcher{},
			mockSetup: func(m *mockStore) {
				m.getExecutionResp = &store.Execution{
					ID:     executionID,
					Status: store.ExecutionStatusCompleted,
				}
			},
			expectDeliver: false,
			expectErr:     false,
		},
		{
			name:          "Returns nil when webhook dispatcher is nil",
			webhook:       nil,
			mockSetup:     func(m *mockStore) {},
			expectDeliver: false,
			expectErr:     false,
		},
		{
			name:    "Returns error when store fails",
			webhook: &mockWebhookDispatcher{},
			mockSetup: func(m *mockStore) {
				m.getExecutionErr = errors.New("db connection lost")
			},
			expectDeliver: false,
			expectErr:     true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mock := &mockStore{}
			tt.mockSetup(mock)

			h := New(mock, HandlerConfig{})
			if tt.webhook != nil {
				h.WithWebhook(tt.webhook)
			}

			err := h.triggerWebhook(context.Background(), executionID)

			if tt.expectErr && err == nil {
				t.Error("expected error, got nil")
			}
			if !tt.expectErr && err != nil {
				t.Errorf("unexpected error: %v", err)
			}

			if tt.webhook != nil {
				if tt.expectDeliver && tt.webhook.called() == 0 {
					t.Error("expected Deliver to be called, but it was not")
				}
				if !tt.expectDeliver && tt.webhook.called() > 0 {
					t.Error("expected Deliver not to be called, but it was")
				}
			}
		})
	}
}
