package fleet

import (
	"fmt"
	"strings"
	"testing"
)

func TestBatchInputRetainsOriginalLineNumbers(t *testing.T) {
	input := ClassificationInput{Pool: "batch-one", Pack: strings.Repeat("a", 64), Labels: []string{"yes", "no"}, MaxTokens: 32}
	var data strings.Builder
	for n := 1; n <= 100; n++ {
		if n == 17 || n == 93 {
			fmt.Fprintf(&data, "{\"key\":\"row-%d\"}\r\n", n)
			continue
		}
		fmt.Fprintf(&data, "{\"key\":\"row-%d\",\"input\":\"message\"}\r\n", n)
	}
	input.JSONL = data.String()
	rows, rejected, err := parseBatchInput(input)
	if err != nil || len(rows) != 98 || len(rejected) != 2 || rejected[0] != (BatchInputError{17, "missing_input"}) || rejected[1] != (BatchInputError{93, "missing_input"}) ||
		rows[16].line != 18 || rows[97].line != 100 {
		t.Fatalf("accepted=%d rejected=%+v err=%v", len(rows), rejected, err)
	}
	input.JSONL = "{\"key\":\"duplicate\",\"input\":\"one\"}\n{\"key\":\"duplicate\",\"input\":\"two\"}\n{\"key\":\"third\",\"input\":\"a\",\"reference\":\"other\"}"
	rows, rejected, err = parseBatchInput(input)
	if err != nil || len(rows) != 1 || len(rejected) != 2 || rejected[0].Reason != "duplicate_key" || rejected[1].Reason != "unknown_reference_label" {
		t.Fatalf("ambiguous rows %+v %+v %v", rows, rejected, err)
	}
}
