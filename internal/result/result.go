// Package result defines the result-artifact contract used by both the control
// plane and the data plane.
//
// A job may declare an operator-supplied "result contract". The worker uses it
// to decide whether the artifact a job wrote (result.json) is missing, invalid,
// or valid. This is deliberately a small, explicit JSON-Schema subset: anything
// outside the supported subset is rejected at parse time so operators get a
// clear error instead of silently-misvalidated artifacts.
//
// This package is pure: it has no database, network, or configuration
// dependencies, which keeps the artifact rules testable in isolation.
package result

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

const (
	// ResultFileName is the well-known artifact name inside the runtime's
	// result directory.
	ResultFileName = "result.json"

	// DefaultMaxBytes is the maximum artifact size accepted when a contract
	// does not override it. It matches the pre-contract 1 MiB limit so existing
	// jobs keep their behavior.
	DefaultMaxBytes = 1 << 20 // 1 MiB

	// HardMaxBytes bounds how much is ever read from disk, regardless of the
	// contract. This protects the worker from being asked to buffer an
	// arbitrarily large file.
	HardMaxBytes = 8 << 20 // 8 MiB
)

// Status is the outcome of evaluating a result artifact.
//
// The three states are recorded separately from the execution status so
// operators, queries, and callbacks can tell "no artifact" apart from "a broken
// artifact" apart from "a usable artifact".
type Status string

const (
	// StatusMissing means no artifact was found (or the runtime cannot expose
	// one). It is a valid terminal state for jobs whose artifact is optional.
	StatusMissing Status = "MISSING"

	// StatusInvalid means an artifact was found but could not be used: it was
	// unreadable, too large, not valid JSON, or did not satisfy the contract.
	StatusInvalid Status = "INVALID"

	// StatusValid means an artifact was found, read in full, and satisfied the
	// contract. It is the only state whose data is safe to publish downstream.
	StatusValid Status = "VALID"
)

// Artifact is the evaluated result artifact for a single execution.
//
// Data and Hash are populated only when Status is StatusValid. Reason is a
// human-readable explanation for the MISSING/INVALID states and is empty for
// VALID.
type Artifact struct {
	Status Status
	Reason string
	Data   json.RawMessage
	Hash   string
	Bytes  int
}

// Contract is the operator-supplied expectation for a job's result artifact.
//
// An omitted contract (nil) means "artifact is optional and only needs to be
// syntactically valid JSON". That preserves the semantics of jobs that existed
// before contracts were introduced.
type Contract struct {
	// Required makes the artifact mandatory: an execution does not count as
	// completed unless a readable, contract-conforming artifact is confirmed.
	Required bool `json:"required,omitempty"`

	// MaxBytes overrides DefaultMaxBytes. It must be positive and no larger
	// than HardMaxBytes.
	MaxBytes int `json:"max_bytes,omitempty"`

	// Schema is the structural validation applied to the artifact. Optional.
	Schema *Schema `json:"schema,omitempty"`
}

// Schema is the supported JSON-Schema subset.
//
// Supported keywords: type, required, properties, items, enum, minimum,
// maximum. Any other keyword is rejected by ParseContract.
type Schema struct {
	Type       string             `json:"type,omitempty"`
	Required   []string           `json:"required,omitempty"`
	Properties map[string]*Schema `json:"properties,omitempty"`
	Items      *Schema            `json:"items,omitempty"`
	Enum       []json.RawMessage  `json:"enum,omitempty"`
	Minimum    *float64           `json:"minimum,omitempty"`
	Maximum    *float64           `json:"maximum,omitempty"`
}

// ParseContract parses and validates an operator-supplied contract.
//
// Empty input ("" or null) yields (nil, nil), meaning the artifact is optional.
// Unsupported schema keywords, unknown top-level fields, and out-of-range size
// limits are rejected with a descriptive error.
func ParseContract(raw []byte) (*Contract, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil, nil
	}

	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.DisallowUnknownFields()

	var c Contract
	if err := dec.Decode(&c); err != nil {
		return nil, fmt.Errorf("invalid result contract: %w", err)
	}
	// Reject trailing tokens; a contract must be a single JSON value.
	var extra json.RawMessage
	if err := dec.Decode(&extra); err != io.EOF {
		return nil, errors.New("invalid result contract: unexpected trailing data")
	}

	if err := c.Normalize(); err != nil {
		return nil, fmt.Errorf("invalid result contract: %w", err)
	}

	return &c, nil
}

// Normalize applies defaults and validates the contract in place. It is the
// exported entry point for callers that already hold a typed contract (for
// example a decoded API request).
func (c *Contract) Normalize() error {
	if c == nil {
		return nil
	}
	if c.MaxBytes == 0 {
		c.MaxBytes = DefaultMaxBytes
	}
	if c.MaxBytes < 0 || c.MaxBytes > HardMaxBytes {
		return fmt.Errorf("max_bytes must be between 1 and %d", HardMaxBytes)
	}
	if c.Schema != nil {
		if err := c.Schema.validateSchema(); err != nil {
			return err
		}
	}
	return nil
}

// IsRequired reports whether the artifact is mandatory. It is nil-safe.
func (c *Contract) IsRequired() bool {
	return c != nil && c.Required
}

// MaxArtifactBytes returns the effective artifact size limit. It is nil-safe.
func (c *Contract) MaxArtifactBytes() int {
	if c == nil || c.MaxBytes <= 0 {
		return DefaultMaxBytes
	}
	return c.MaxBytes
}

// Validate checks an already-read artifact body against the contract. A nil
// contract only requires syntactically valid JSON.
func (c *Contract) Validate(data []byte) error {
	if !json.Valid(data) {
		return errors.New("artifact is not valid JSON")
	}
	if c == nil || c.Schema == nil {
		return nil
	}

	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return fmt.Errorf("artifact is not valid JSON: %w", err)
	}
	return c.Schema.check(v)
}

// Evaluate reads and validates the result artifact for one execution.
//
// It never returns an error: every failure mode is expressed as a MISSING or
// INVALID status with a Reason, so the caller can apply the required/optional
// policy and persist the outcome uniformly.
func Evaluate(contract *Contract, dir string) Artifact {
	if dir == "" {
		return Artifact{
			Status: StatusMissing,
			Reason: "runtime does not expose a result directory",
		}
	}

	path := filepath.Join(dir, ResultFileName)

	// Stat first so an oversized file is rejected without buffering it.
	info, err := os.Stat(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return Artifact{Status: StatusMissing, Reason: ResultFileName + " not found"}
		}
		return Artifact{Status: StatusInvalid, Reason: fmt.Sprintf("cannot stat %s: %v", ResultFileName, err)}
	}
	if info.IsDir() {
		return Artifact{Status: StatusInvalid, Reason: ResultFileName + " is a directory, not a file"}
	}
	if info.Size() > HardMaxBytes {
		return Artifact{
			Status: StatusInvalid,
			Reason: fmt.Sprintf("%s exceeds the hard size limit of %d bytes (got %d)", ResultFileName, HardMaxBytes, info.Size()),
		}
	}
	if info.Size() > int64(contract.MaxArtifactBytes()) {
		return Artifact{
			Status: StatusInvalid,
			Reason: fmt.Sprintf("%s exceeds the maximum artifact size of %d bytes (got %d)", ResultFileName, contract.MaxArtifactBytes(), info.Size()),
		}
	}

	data, err := os.ReadFile(path)
	if err != nil {
		return Artifact{Status: StatusInvalid, Reason: fmt.Sprintf("cannot read %s: %v", ResultFileName, err)}
	}

	// Re-check after reading in case the file grew between stat and read.
	if len(data) > HardMaxBytes || len(data) > contract.MaxArtifactBytes() {
		return Artifact{
			Status: StatusInvalid,
			Reason: fmt.Sprintf("%s exceeds the maximum artifact size of %d bytes (got %d)", ResultFileName, contract.MaxArtifactBytes(), len(data)),
		}
	}

	return EvaluateBytes(contract, data)
}

// EvaluateBytes applies the contract to an in-memory artifact body. It is used
// by the controller when it re-validates the bytes a worker reported, so both
// planes reach the same verdict for the same bytes.
func EvaluateBytes(contract *Contract, data []byte) Artifact {
	if len(data) == 0 {
		return Artifact{Status: StatusMissing, Reason: ResultFileName + " is empty"}
	}
	if len(data) > HardMaxBytes {
		return Artifact{
			Status: StatusInvalid,
			Reason: fmt.Sprintf("%s exceeds the hard size limit of %d bytes (got %d)", ResultFileName, HardMaxBytes, len(data)),
		}
	}
	if len(data) > contract.MaxArtifactBytes() {
		return Artifact{
			Status: StatusInvalid,
			Reason: fmt.Sprintf("%s exceeds the maximum artifact size of %d bytes (got %d)", ResultFileName, contract.MaxArtifactBytes(), len(data)),
		}
	}

	if err := contract.Validate(data); err != nil {
		return Artifact{Status: StatusInvalid, Reason: fmt.Sprintf("artifact violates the result contract: %v", err)}
	}

	return Artifact{
		Status: StatusValid,
		Data:   json.RawMessage(data),
		Hash:   HashBytes(data),
		Bytes:  len(data),
	}
}

// HashBytes returns the lowercase hex SHA-256 of data. It is used for artifact
// identity so a retried acknowledgement can be recognized as the same artifact.
func HashBytes(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// validateSchema rejects malformed or unsupported schema definitions eagerly.
func (s *Schema) validateSchema() error {
	if s == nil {
		return nil
	}
	if s.Type != "" && !supportedType(s.Type) {
		return fmt.Errorf("unsupported schema type %q", s.Type)
	}
	if s.Minimum != nil && s.Maximum != nil && *s.Minimum > *s.Maximum {
		return errors.New("schema minimum is greater than maximum")
	}
	if len(s.Properties) > 0 && s.Type != "" && s.Type != "object" {
		return fmt.Errorf("properties is only valid for type object, got %q", s.Type)
	}
	for name, prop := range s.Properties {
		if err := prop.validateSchema(); err != nil {
			return fmt.Errorf("property %q: %w", name, err)
		}
	}
	if err := s.Items.validateSchema(); err != nil {
		return fmt.Errorf("items: %w", err)
	}
	return nil
}

func (s *Schema) check(v any) error {
	if s == nil {
		return nil
	}

	if s.Type != "" && !typeMatches(s.Type, v) {
		return fmt.Errorf("expected type %q, got %q", s.Type, jsonType(v))
	}

	if len(s.Enum) > 0 && !enumMatches(s.Enum, v) {
		return errors.New("value is not one of the allowed enum values")
	}

	switch tv := v.(type) {
	case map[string]any:
		for _, name := range s.Required {
			if _, ok := tv[name]; !ok {
				return fmt.Errorf("missing required property %q", name)
			}
		}
		for name, prop := range s.Properties {
			val, ok := tv[name]
			if !ok {
				continue
			}
			if err := prop.check(val); err != nil {
				return fmt.Errorf("property %q: %w", name, err)
			}
		}
	case []any:
		for i, item := range tv {
			if err := s.Items.check(item); err != nil {
				return fmt.Errorf("item %d: %w", i, err)
			}
		}
	case json.Number:
		f, err := tv.Float64()
		if err != nil {
			return fmt.Errorf("invalid number %q", tv.String())
		}
		if s.Minimum != nil && f < *s.Minimum {
			return fmt.Errorf("value %v is less than the minimum %v", f, *s.Minimum)
		}
		if s.Maximum != nil && f > *s.Maximum {
			return fmt.Errorf("value %v is greater than the maximum %v", f, *s.Maximum)
		}
	}

	return nil
}

func supportedType(t string) bool {
	switch t {
	case "object", "array", "string", "number", "integer", "boolean", "null":
		return true
	default:
		return false
	}
}

func typeMatches(t string, v any) bool {
	switch t {
	case "object":
		_, ok := v.(map[string]any)
		return ok
	case "array":
		_, ok := v.([]any)
		return ok
	case "string":
		_, ok := v.(string)
		return ok
	case "number":
		_, ok := v.(json.Number)
		return ok
	case "integer":
		n, ok := v.(json.Number)
		if !ok {
			return false
		}
		_, err := n.Int64()
		return err == nil
	case "boolean":
		_, ok := v.(bool)
		return ok
	case "null":
		return v == nil
	default:
		return false
	}
}

func jsonType(v any) string {
	switch v.(type) {
	case map[string]any:
		return "object"
	case []any:
		return "array"
	case string:
		return "string"
	case json.Number:
		return "number"
	case bool:
		return "boolean"
	case nil:
		return "null"
	default:
		return "unknown"
	}
}

func enumMatches(allowed []json.RawMessage, v any) bool {
	target, err := json.Marshal(v)
	if err != nil {
		return false
	}
	for _, raw := range allowed {
		var av any
		dec := json.NewDecoder(bytes.NewReader(raw))
		dec.UseNumber()
		if err := dec.Decode(&av); err != nil {
			continue
		}
		cand, err := json.Marshal(av)
		if err != nil {
			continue
		}
		if bytes.Equal(target, cand) {
			return true
		}
	}
	return false
}
