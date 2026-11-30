package fleet

import (
	"context"
	"encoding/json"
	"regexp"
	"time"
)

var objectID = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_.:-]{0,127}$`)

type Event struct {
	Sequence uint64          `json:"sequence"`
	Actor    string          `json:"actor"`
	Action   string          `json:"action"`
	Object   string          `json:"object_id"`
	Detail   json.RawMessage `json:"detail"`
	Time     time.Time       `json:"happened_at"`
}

type TimelinePage struct {
	Events []Event `json:"events"`
	Before uint64  `json:"next_before,omitempty"`
}

func (s *Store) Timeline(ctx context.Context, i Identity, object string, before uint64) (TimelinePage, error) {
	if !i.Can("operator") {
		return TimelinePage{}, ErrDenied
	}
	if !objectID.MatchString(object) {
		return TimelinePage{}, ErrInvalid
	}
	const pageSize = 50
	query := `SELECT sequence,actor,action,object_id,JSON_REMOVE(detail,'$.session'),happened_at
		FROM audit WHERE tenant=? AND object_id=?`
	args := []any{i.Tenant, object}
	if i.Role == "operator" {
		query += " AND (action NOT LIKE 'application-%' OR EXISTS (SELECT 1 FROM fleet_applications a WHERE a.tenant=audit.tenant AND a.app=audit.object_id AND a.owner=?))"
		args = append(args, i.Actor)
	}
	if before != 0 {
		query += " AND sequence<?"
		args = append(args, before)
	}
	query += " ORDER BY sequence DESC LIMIT ?"
	rows, err := s.db.QueryContext(ctx, query, append(args, pageSize+1)...)
	if err != nil {
		return TimelinePage{}, err
	}
	defer rows.Close()
	result := TimelinePage{Events: make([]Event, 0)}
	for rows.Next() {
		var event Event
		if err := rows.Scan(&event.Sequence, &event.Actor, &event.Action, &event.Object, &event.Detail, &event.Time); err != nil {
			return TimelinePage{}, err
		}
		result.Events = append(result.Events, event)
	}
	if len(result.Events) > pageSize {
		result.Events = result.Events[:pageSize]
		result.Before = result.Events[pageSize-1].Sequence
	}
	return result, rows.Err()
}
