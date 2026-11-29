package result

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestParseContract_Empty(t *testing.T) {
	for _, raw := range []string{"", "null", "   "} {
		c, err := ParseContract([]byte(raw))
		if err != nil {
			t.Fatalf("ParseContract(%q) unexpected error: %v", raw, err)
		}
		if c != nil {
			t.Errorf("ParseContract(%q) = %v, want nil", raw, c)
		}
	}
}

func TestParseContract_Defaults(t *testing.T) {
	c, err := ParseContract([]byte(`{"required": true}`))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if c == nil || !c.Required {
		t.Fatal("expected required contract")
	}
	if c.MaxArtifactBytes() != DefaultMaxBytes {
		t.Errorf("got max bytes %d, want %d", c.MaxArtifactBytes(), DefaultMaxBytes)
	}
}

func TestParseContract_NilSafeDefaults(t *testing.T) {
	var c *Contract
	if c.IsRequired() {
		t.Error("nil contract must not be required")
	}
	if c.MaxArtifactBytes() != DefaultMaxBytes {
		t.Errorf("nil contract max bytes = %d, want %d", c.MaxArtifactBytes(), DefaultMaxBytes)
	}
}

func TestParseContract_RejectsUnknownFields(t *testing.T) {
	if _, err := ParseContract([]byte(`{"required": true, "bogus": 1}`)); err == nil {
		t.Error("expected error for unknown field")
	}
}

func TestParseContract_RejectsUnsupportedSchemaType(t *testing.T) {
	if _, err := ParseContract([]byte(`{"schema": {"type": "string"}}`)); err != nil {
		t.Fatalf("string is supported: %v", err)
	}
	if _, err := ParseContract([]byte(`{"schema": {"type": "tuple"}}`)); err == nil {
		t.Error("expected error for unsupported schema type")
	}
}

func TestParseContract_SizeBounds(t *testing.T) {
	if _, err := ParseContract([]byte(`{"max_bytes": -1}`)); err == nil {
		t.Error("expected error for negative max_bytes")
	}
	if _, err := ParseContract([]byte(`{"max_bytes": 999999999}`)); err == nil {
		t.Error("expected error for max_bytes above hard limit")
	}
	if _, err := ParseContract([]byte(`{"max_bytes": 2048}`)); err != nil {
		t.Errorf("unexpected error: %v", err)
	}
}

func TestParseContract_RejectsPropertiesOnNonObject(t *testing.T) {
	raw := `{"schema": {"type": "array", "properties": {"x": {"type": "string"}}}}`
	if _, err := ParseContract([]byte(raw)); err == nil {
		t.Error("expected error for properties on non-object type")
	}
}

func TestValidate_Schema(t *testing.T) {
	c, err := ParseContract([]byte(`{
		"schema": {
			"type": "object",
			"required": ["score", "label"],
			"properties": {
				"score": {"type": "integer", "minimum": 0, "maximum": 100},
				"label": {"type": "string", "enum": ["ok", "bad"]}
			}
		}
	}`))
	if err != nil {
		t.Fatalf("parse: %v", err)
	}

	tests := []struct {
		name    string
		data    string
		wantErr bool
	}{
		{"valid", `{"score": 42, "label": "ok"}`, false},
		{"missing required", `{"score": 42}`, true},
		{"wrong type", `{"score": "42", "label": "ok"}`, true},
		{"below minimum", `{"score": -1, "label": "ok"}`, true},
		{"above maximum", `{"score": 101, "label": "ok"}`, true},
		{"enum violation", `{"score": 42, "label": "maybe"}`, true},
		{"not an object", `[1,2,3]`, true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := c.Validate([]byte(tt.data))
			if tt.wantErr && err == nil {
				t.Error("expected error, got nil")
			}
			if !tt.wantErr && err != nil {
				t.Errorf("unexpected error: %v", err)
			}
		})
	}
}

func TestValidate_NilContractOnlyRequiresValidJSON(t *testing.T) {
	var c *Contract
	if err := c.Validate([]byte(`{"anything": [1,2,3]}`)); err != nil {
		t.Errorf("unexpected error: %v", err)
	}
	if err := c.Validate([]byte(`{not json`)); err == nil {
		t.Error("expected error for invalid JSON")
	}
}

func writeArtifact(t *testing.T, dir, content string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, ResultFileName), []byte(content), 0o644); err != nil {
		t.Fatalf("write artifact: %v", err)
	}
}

func TestEvaluate_Missing(t *testing.T) {
	dir := t.TempDir()
	a := Evaluate(nil, dir)
	if a.Status != StatusMissing {
		t.Errorf("got %s, want MISSING", a.Status)
	}
	if a.Reason == "" {
		t.Error("expected a reason")
	}
	if a.Data != nil {
		t.Error("missing artifact must not carry data")
	}
}

func TestEvaluate_NoResultDir(t *testing.T) {
	a := Evaluate(nil, "")
	if a.Status != StatusMissing {
		t.Errorf("got %s, want MISSING", a.Status)
	}
	if !strings.Contains(a.Reason, "does not expose") {
		t.Errorf("unexpected reason: %q", a.Reason)
	}
}

func TestEvaluate_Valid(t *testing.T) {
	dir := t.TempDir()
	writeArtifact(t, dir, `{"score": 42}`)

	a := Evaluate(nil, dir)
	if a.Status != StatusValid {
		t.Fatalf("got %s (%s), want VALID", a.Status, a.Reason)
	}
	if a.Bytes != len(`{"score": 42}`) {
		t.Errorf("got bytes %d, want %d", a.Bytes, len(`{"score": 42}`))
	}
	if a.Hash != HashBytes([]byte(`{"score": 42}`)) {
		t.Error("hash mismatch")
	}

	var v map[string]int
	if err := json.Unmarshal(a.Data, &v); err != nil {
		t.Fatalf("data is not the artifact: %v", err)
	}
	if v["score"] != 42 {
		t.Errorf("got score %d, want 42", v["score"])
	}
}

func TestEvaluate_InvalidJSON(t *testing.T) {
	dir := t.TempDir()
	writeArtifact(t, dir, `{not json`)

	a := Evaluate(nil, dir)
	if a.Status != StatusInvalid {
		t.Fatalf("got %s, want INVALID", a.Status)
	}
	if a.Data != nil {
		t.Error("invalid artifact must not carry data")
	}
}

func TestEvaluate_EmptyFile(t *testing.T) {
	dir := t.TempDir()
	writeArtifact(t, dir, "")

	a := Evaluate(nil, dir)
	if a.Status != StatusMissing {
		t.Errorf("got %s, want MISSING for an empty artifact", a.Status)
	}
}

func TestEvaluate_TooLargeForContract(t *testing.T) {
	dir := t.TempDir()
	writeArtifact(t, dir, `{"padding": "0123456789"}`)

	c := &Contract{MaxBytes: 4}
	a := Evaluate(c, dir)
	if a.Status != StatusInvalid {
		t.Fatalf("got %s, want INVALID", a.Status)
	}
	if !strings.Contains(a.Reason, "maximum artifact size") {
		t.Errorf("unexpected reason: %q", a.Reason)
	}
}

func TestEvaluate_ContractViolation(t *testing.T) {
	dir := t.TempDir()
	writeArtifact(t, dir, `{"score": "high"}`)

	c, err := ParseContract([]byte(`{"required": true, "schema": {"type": "object", "properties": {"score": {"type": "number"}}}}`))
	if err != nil {
		t.Fatalf("parse: %v", err)
	}

	a := Evaluate(c, dir)
	if a.Status != StatusInvalid {
		t.Fatalf("got %s, want INVALID", a.Status)
	}
	if !strings.Contains(a.Reason, "score") {
		t.Errorf("reason should name the offending property: %q", a.Reason)
	}
}

func TestEvaluate_DirectoryInsteadOfFile(t *testing.T) {
	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, ResultFileName), 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}

	a := Evaluate(nil, dir)
	if a.Status != StatusInvalid {
		t.Errorf("got %s, want INVALID when result.json is a directory", a.Status)
	}
}

func TestEvaluateBytes(t *testing.T) {
	var c *Contract

	if a := EvaluateBytes(c, nil); a.Status != StatusMissing {
		t.Errorf("nil bytes: got %s, want MISSING", a.Status)
	}
	if a := EvaluateBytes(c, []byte(`{"a":1}`)); a.Status != StatusValid {
		t.Errorf("valid bytes: got %s, want VALID", a.Status)
	}
	if a := EvaluateBytes(c, []byte(`nope`)); a.Status != StatusInvalid {
		t.Errorf("invalid bytes: got %s, want INVALID", a.Status)
	}
}

func TestHashBytes_Stable(t *testing.T) {
	a := HashBytes([]byte(`{"x":1}`))
	b := HashBytes([]byte(`{"x":1}`))
	if a != b {
		t.Error("hash must be deterministic")
	}
	if HashBytes([]byte(`{"x":2}`)) == a {
		t.Error("different bytes must hash differently")
	}
	if len(a) != 64 {
		t.Errorf("sha256 hex length = %d, want 64", len(a))
	}
}
