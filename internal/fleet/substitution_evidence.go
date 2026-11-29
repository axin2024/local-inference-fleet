package fleet

import (
	"context"
	"database/sql"
	"fmt"
	"strings"

	"github.com/axin2024/local-inference-fleet/internal/warehouse"
)

type EvaluationPair struct {
	Primary   string `json:"primary_reservation"`
	Alternate string `json:"alternate_reservation"`
}

type EvaluationTotals struct {
	Prompt    uint64 `json:"prompt_tokens"`
	Generated uint64 `json:"generated_tokens"`
	Charge    uint64 `json:"charge_micros"`
}

type EvaluationComparison struct {
	Pairs     []EvaluationPair `json:"pairs"`
	TaskSet   string           `json:"task_set_sha256"`
	Primary   EvaluationTotals `json:"primary"`
	Alternate EvaluationTotals `json:"alternate"`
}

func (t *EvaluationTotals) add(u EvaluationTotals) bool {
	if t.Prompt+u.Prompt < t.Prompt || t.Generated+u.Generated < t.Generated || t.Charge+u.Charge < t.Charge {
		return false
	}
	t.Prompt, t.Generated, t.Charge = t.Prompt+u.Prompt, t.Generated+u.Generated, t.Charge+u.Charge
	return true
}

func compareEvaluation(ctx context.Context, tx *sql.Tx, tenant string, e Evaluation) (*EvaluationComparison, error) {
	pairs := e.Comparison.Pairs
	if len(pairs) != e.Samples || len(pairs) > 100 {
		return nil, fmt.Errorf("%w: enter one pair of completed reservations per sample, up to 100 pairs", ErrInvalid)
	}
	ids := make([]string, 0, len(pairs)*2)
	for _, p := range pairs {
		ids = append(ids, p.Primary, p.Alternate)
	}
	if !unique(ids, 200, instanceID.MatchString) {
		return nil, fmt.Errorf("%w: sample reservation identifiers must be unique", ErrInvalid)
	}
	marks := strings.TrimSuffix(strings.Repeat("?,", len(ids)), ",")
	args := make([]any, 0, len(ids)+2)
	args = append(args, tenant, e.Task)
	for _, id := range ids {
		args = append(args, id)
	}
	rows, err := tx.QueryContext(ctx, `SELECT r.id,q.evaluation_input_digest,u.actual_pack,u.prompt_tokens,u.generated_tokens,u.charge_micros
		FROM inference_reservations r JOIN inference_requests q ON (q.tenant,q.id)=(r.tenant,r.request_id)
		JOIN capacity_usage u ON (u.tenant,u.reservation)=(r.tenant,r.id)
		WHERE r.tenant=? AND r.task=? AND r.state='released' AND q.state='completed' AND q.evaluation_input_digest IS NOT NULL
		AND u.settled_at IS NOT NULL AND u.charge_micros IS NOT NULL AND r.id IN (`+marks+`)`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	type sample struct {
		input, pack string
		usage       EvaluationTotals
	}
	samples := make(map[string]sample, len(ids))
	for rows.Next() {
		var id string
		var s sample
		if err := rows.Scan(&id, &s.input, &s.pack, &s.usage.Prompt, &s.usage.Generated, &s.usage.Charge); err != nil {
			return nil, err
		}
		samples[id] = s
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	result := &EvaluationComparison{Pairs: pairs}
	var keys strings.Builder
	for n, p := range pairs {
		primary, alternate := samples[p.Primary], samples[p.Alternate]
		if primary.pack != e.Primary || alternate.pack != e.Alternate || primary.input != alternate.input ||
			!result.Primary.add(primary.usage) || !result.Alternate.add(alternate.usage) {
			return nil, fmt.Errorf("%w: sample pair %d must share the same input and have settled usage for both selected packs", ErrInvalid, n+1)
		}
		keys.WriteString(primary.input)
	}
	result.TaskSet = warehouse.Digest([]byte(keys.String()))
	return result, nil
}
