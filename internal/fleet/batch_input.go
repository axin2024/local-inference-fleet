package fleet

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/axin2024/local-inference-fleet/internal/warehouse"
)

// Classification jobs accept one UTF-8 JSON object per input line. Submitted
// rows keep their original line numbers, including gaps caused by rejected rows.
type ClassificationInput struct {
	Pool      string   `json:"pool"`
	Pack      string   `json:"pack"`
	Labels    []string `json:"labels"`
	MaxTokens int      `json:"max_output_tokens"`
	JSONL     string   `json:"jsonl"`
}

type BatchRow struct {
	Key       string `json:"key"`
	Input     string `json:"input"`
	Reference string `json:"reference,omitempty"`
}

type BatchInputError struct {
	Line   int    `json:"line"`
	Reason string `json:"reason"`
}

type BatchPreview struct {
	Accepted  int               `json:"accepted"`
	Errors    []BatchInputError `json:"errors"`
	Pack      string            `json:"pack"`
	Pool      string            `json:"pool"`
	Revision  uint64            `json:"pool_revision"`
	MaxFee    uint64            `json:"maximum_fee_micros"`
	MaxTokens int64             `json:"maximum_tokens"`
}

type batchInputRow struct {
	BatchRow
	line       int
	inputBound int
}

func classifyInstruction(labels []string) string {
	encoded, _ := json.Marshal(labels)
	return "Classify the user input. Return a JSON object with a single string field named label. Select exactly one of these labels: " + string(encoded)
}

func parseBatchInput(input ClassificationInput) ([]batchInputRow, []BatchInputError, error) {
	if !warehouse.ValidID(input.Pool) || !warehouse.ValidDigest(input.Pack) || len(input.Labels) < 2 || len(input.Labels) > 100 ||
		input.MaxTokens < 1 || input.MaxTokens > 8192 || len(input.JSONL) > 4<<20 || !utf8.ValidString(input.JSONL) {
		return nil, nil, ErrInvalid
	}
	if !unique(input.Labels, 100, func(label string) bool {
		return strings.TrimSpace(label) == label && label != "" && len(label) <= 96 && utf8.ValidString(label)
	}) {
		return nil, nil, ErrInvalid
	}
	lines := strings.Split(strings.TrimSuffix(input.JSONL, "\n"), "\n")
	if len(lines) > 10000 {
		return nil, nil, fmt.Errorf("%w: batch accepts at most 10000 lines", ErrInvalid)
	}
	rows := make([]batchInputRow, 0, len(lines))
	rejected := []BatchInputError{}
	keys := map[string]bool{}
	// Matches the inference gateway's conservative two-message byte bound.
	base := 32 + 2*16 + len(classifyInstruction(input.Labels))
	for n, line := range lines {
		record, reason := parseBatchLine(line, input.Labels)
		if reason == "" && keys[record.Key] {
			reason = "duplicate_key"
		}
		if reason != "" {
			rejected = append(rejected, BatchInputError{Line: n + 1, Reason: reason})
			continue
		}
		keys[record.Key] = true
		rows = append(rows, batchInputRow{BatchRow: record, line: n + 1, inputBound: base + len(record.Input)})
	}
	return rows, rejected, nil
}

func parseBatchLine(line string, labels []string) (BatchRow, string) {
	var row BatchRow
	if len(line) > 128<<10 {
		return row, "row_too_large"
	}
	decoder := json.NewDecoder(strings.NewReader(line))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&row); err != nil || !errors.Is(decoder.Decode(new(any)), io.EOF) {
		return row, "invalid_json"
	}
	if !dedupeKey.MatchString(row.Key) {
		return row, "invalid_key"
	}
	if strings.TrimSpace(row.Input) == "" {
		return row, "missing_input"
	}
	if row.Reference != "" && !slices.Contains(labels, row.Reference) {
		return row, "unknown_reference_label"
	}
	return row, ""
}
