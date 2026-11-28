package fleet

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/axin2024/local-inference-fleet/internal/warehouse"
)

const schedulerWindow = time.Second

type FairMember struct {
	Tenant string `json:"tenant"`
	Weight int    `json:"weight"`
}

type FairGroup struct {
	ID      string       `json:"group"`
	Limit   int          `json:"dispatch_limit_per_second"`
	Members []FairMember `json:"members"`
}

// ConfigureFairGroup is a control-plane command. Tenant API credentials cannot alter the group.
func (s *Store) ConfigureFairGroup(ctx context.Context, input FairGroup) error {
	if !warehouse.ValidID(input.ID) || len(input.Members) < 2 || len(input.Members) > 32 ||
		input.Limit < len(input.Members) || input.Limit > 10000 {
		return ErrInvalid
	}
	members := append([]FairMember(nil), input.Members...)
	sort.Slice(members, func(a, b int) bool { return members[a].Tenant < members[b].Tenant })
	for n, m := range members {
		if !warehouse.ValidID(m.Tenant) || m.Weight < 1 || m.Weight > 1000 || (n > 0 && members[n-1].Tenant == m.Tenant) {
			return ErrInvalid
		}
	}
	_, err := transaction(ctx, s, func(tx *sql.Tx) (struct{}, error) {
		for _, m := range members {
			if _, _, err := lockTenant(ctx, tx, m.Tenant); err != nil {
				return struct{}{}, err
			}
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO scheduler_groups(id,dispatch_limit) VALUES(?,?) AS incoming
			ON DUPLICATE KEY UPDATE dispatch_limit=incoming.dispatch_limit,window_started=NULL`, input.ID, input.Limit); err != nil {
			return struct{}{}, err
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM scheduler_members WHERE group_id=?`, input.ID); err != nil {
			return struct{}{}, err
		}
		for _, m := range members {
			if _, err := tx.ExecContext(ctx, `INSERT INTO scheduler_members(tenant,group_id,weight) VALUES(?,?,?)`,
				m.Tenant, input.ID, m.Weight); err != nil {
				return struct{}{}, conflict(err)
			}
			actor := Identity{Tenant: m.Tenant, Actor: "fleet-control-plane"}
			if err := audit(ctx, tx, actor, "scheduler-group-set", input.ID, m); err != nil {
				return struct{}{}, err
			}
		}
		return struct{}{}, nil
	})
	return err
}

type shareCandidate struct {
	name    string
	weight  int
	grants  int
	backlog bool
}

func shareLimits(limit int, sequence uint64, members []shareCandidate) map[string]int {
	limits := make(map[string]int, len(members))
	weight := 0
	for _, m := range members {
		weight += m.weight
	}
	if weight == 0 {
		return limits
	}
	type remainder struct{ index, value, tie int }
	order := make([]remainder, len(members))
	remaining := limit
	start := int(sequence % uint64(len(members)))
	for n, m := range members {
		scale := limit * m.weight
		limits[m.name] = scale / weight
		remaining -= limits[m.name]
		order[n] = remainder{n, scale % weight, (n - start + len(members)) % len(members)}
	}
	sort.Slice(order, func(a, b int) bool {
		if order[a].value != order[b].value {
			return order[a].value > order[b].value
		}
		return order[a].tie < order[b].tie
	})
	for n := 0; n < remaining; n++ {
		limits[members[order[n].index].name]++
	}
	return limits
}

func canGrant(tenant string, limit int, sequence uint64, members []shareCandidate) bool {
	limits := shareLimits(limit, sequence, members)
	var total, protected int
	for _, m := range members {
		total += m.grants
		if m.name != tenant && m.backlog {
			protected += max(0, limits[m.name]-m.grants)
		}
	}
	return total+protected < limit
}

func takeFairGrant(ctx context.Context, tx *sql.Tx, tenant string, now time.Time) error {
	var group string
	err := tx.QueryRowContext(ctx, `SELECT group_id FROM scheduler_members WHERE tenant=?`, tenant).Scan(&group)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	var limit int
	var sequence uint64
	var started *time.Time
	if err := tx.QueryRowContext(ctx, `SELECT dispatch_limit,window_sequence,window_started FROM scheduler_groups WHERE id=? FOR UPDATE`, group).
		Scan(&limit, &sequence, &started); err != nil {
		return err
	}
	if started == nil || !now.Before(started.Add(schedulerWindow)) {
		sequence++
		if _, err := tx.ExecContext(ctx, `UPDATE scheduler_groups SET window_sequence=?,window_started=? WHERE id=?`, sequence, now, group); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO scheduler_windows(group_id,sequence,tenant,weight)
			SELECT group_id,?,tenant,weight FROM scheduler_members WHERE group_id=?`, sequence, group); err != nil {
			return err
		}
	}
	rows, err := tx.QueryContext(ctx, `SELECT w.tenant,w.weight,w.admitted, EXISTS(
		SELECT 1 FROM inference_reservations r WHERE r.tenant=w.tenant AND r.state='queued' AND r.expires_at>?)
		FROM scheduler_windows w WHERE w.group_id=? AND w.sequence=? ORDER BY w.tenant`, now, group, sequence)
	if err != nil {
		return err
	}
	var members []shareCandidate
	for rows.Next() {
		var m shareCandidate
		if err := rows.Scan(&m.name, &m.weight, &m.grants, &m.backlog); err != nil {
			rows.Close()
			return err
		}
		members = append(members, m)
	}
	if err := errors.Join(rows.Close(), rows.Err()); err != nil {
		return err
	}
	if !canGrant(tenant, limit, sequence, members) {
		return fmt.Errorf("%w: fair dispatch budget for current window", ErrCapacity)
	}
	result, err := tx.ExecContext(ctx, `UPDATE scheduler_windows SET admitted=admitted+1 WHERE group_id=? AND sequence=? AND tenant=?`,
		group, sequence, tenant)
	return oneChange(result, err)
}

type FairWindow struct {
	Group    string `json:"group"`
	Sequence uint64 `json:"window_sequence"`
	Weight   int    `json:"weight"`
	Admitted int    `json:"admitted"`
}

func (s *Store) FairWindows(ctx context.Context, i Identity) ([]FairWindow, error) {
	if !i.Can("operator") {
		return nil, ErrDenied
	}
	rows, err := s.db.QueryContext(ctx, `SELECT w.group_id,w.sequence,w.weight,w.admitted FROM scheduler_windows w
		JOIN scheduler_members m ON m.tenant=w.tenant AND m.group_id=w.group_id WHERE w.tenant=? ORDER BY w.sequence DESC LIMIT 100`, i.Tenant)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := []FairWindow{}
	for rows.Next() {
		var w FairWindow
		if err := rows.Scan(&w.Group, &w.Sequence, &w.Weight, &w.Admitted); err != nil {
			return nil, err
		}
		result = append(result, w)
	}
	return result, rows.Err()
}
