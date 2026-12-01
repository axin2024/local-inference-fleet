package fleet

import (
	"context"
	"database/sql"
	"time"
)

type TrafficTotals struct {
	Kind              string   `json:"traffic"`
	Requests          int      `json:"requests"`
	Failed            int      `json:"failed"`
	UnmeteredFailures int      `json:"unmetered_failures"`
	Tokens            int64    `json:"charged_tokens"`
	Micros            *int64   `json:"charge_micros"`
	QueueMS           *float64 `json:"mean_queue_ms"`
	FirstMS           *float64 `json:"mean_first_token_ms"`
	TotalMS           *float64 `json:"mean_total_ms"`
}
type TrafficSecond struct {
	UTC            time.Time `json:"utc"`
	OnlineQueue    int       `json:"online_queued"`
	BatchQueue     int       `json:"batch_queued"`
	BatchRunning   int       `json:"batch_running"`
	OnlineFinished int       `json:"online_finished"`
	OnlineFailed   int       `json:"online_failed"`
	OnlineMS       *float64  `json:"online_mean_total_ms"`
}
type TrafficDevice struct {
	Node   string `json:"node"`
	Device string `json:"device"`
	Engine string `json:"engine"`
	Slots  int    `json:"slots"`
}
type TrafficReport struct {
	Totals   []TrafficTotals `json:"totals"`
	Seconds  []TrafficSecond `json:"last_minute_utc"`
	Hardware []TrafficDevice `json:"current_hardware"`
}

const trafficJoins = ` FROM fleet_app_requests b JOIN fleet_applications app ON (app.tenant,app.app)=(b.tenant,b.app)
    JOIN inference_requests q ON (q.tenant,q.id)=(b.tenant,b.request_id)
    LEFT JOIN classification_attempts a ON (a.tenant,a.request_id)=(q.tenant,q.id)
    LEFT JOIN classification_jobs j ON (j.tenant,j.id)=(a.tenant,a.job)
    LEFT JOIN inference_reservations v ON (v.tenant,v.request_id)=(q.tenant,q.id)
    LEFT JOIN capacity_usage u ON (u.tenant,u.reservation)=(v.tenant,v.id)
    WHERE b.tenant=? AND b.app=? AND (app.owner=? OR ?) AND COALESCE(v.actual_pool,j.pool,v.pool,'')=? `

func (s *Store) ClassificationTraffic(ctx context.Context, i Identity, app, pool string) (TrafficReport, error) {
	return transaction(ctx, s, func(tx *sql.Tx) (TrafficReport, error) {
		out := TrafficReport{Totals: []TrafficTotals{}, Hardware: []TrafficDevice{}, Seconds: []TrafficSecond{}}
		if !i.Can("operator") {
			return out, ErrDenied
		}
		owner, err := getApplication(ctx, tx, i.Tenant, app)
		if err != nil {
			return out, err
		}
		if !i.Can() && owner.Owner != i.Actor {
			return out, ErrMissing
		}
		args := []any{i.Tenant, app, i.Actor, i.Can(), pool}
		rows, err := tx.QueryContext(ctx, `SELECT IF(a.job IS NULL,'online','batch'),COUNT(*),SUM(q.state IN ('failed','partial','cancelled')),
            SUM(q.state IN ('failed','partial','cancelled') AND q.prompt_tokens IS NULL AND q.generated_tokens IS NULL),
            SUM(b.charged_tokens),SUM(u.charge_micros),AVG(TIMESTAMPDIFF(MICROSECOND,q.enqueued_at,q.bound_at))/1000,
            AVG(q.first_token_ms),AVG(TIMESTAMPDIFF(MICROSECOND,q.enqueued_at,q.ended_at))/1000`+trafficJoins+
			" AND b.period=DATE_FORMAT(UTC_DATE(),'%Y-%m-01') GROUP BY 1 ORDER BY 1", args...)
		if err != nil {
			return out, err
		}
		defer rows.Close()
		for rows.Next() {
			var v TrafficTotals
			if err = rows.Scan(&v.Kind, &v.Requests, &v.Failed, &v.UnmeteredFailures, &v.Tokens, &v.Micros, &v.QueueMS, &v.FirstMS, &v.TotalMS); err != nil {
				return out, err
			}
			out.Totals = append(out.Totals, v)
		}
		if err = rows.Err(); err != nil {
			return out, err
		}
		samples, err := tx.QueryContext(ctx, `WITH RECURSIVE ticks(t) AS (
            SELECT UTC_TIMESTAMP()-INTERVAL 60 SECOND UNION ALL SELECT t+INTERVAL 1 SECOND FROM ticks WHERE t<UTC_TIMESTAMP()-INTERVAL 1 SECOND
        ), recent AS (SELECT q.id,q.enqueued_at,q.bound_at,q.ended_at,q.state,a.job`+trafficJoins+`
            AND (q.ended_at IS NULL OR q.ended_at>=UTC_TIMESTAMP()-INTERVAL 60 SECOND))
        SELECT t,SUM(IF(id IS NOT NULL AND job IS NULL AND enqueued_at<=t AND COALESCE(bound_at,ended_at,UTC_TIMESTAMP(6))>t,1,0)),
            SUM(IF(job IS NOT NULL AND enqueued_at<=t AND COALESCE(bound_at,ended_at,UTC_TIMESTAMP(6))>t,1,0)),
            SUM(IF(job IS NOT NULL AND bound_at<=t AND COALESCE(ended_at,UTC_TIMESTAMP(6))>t,1,0)),
            SUM(IF(job IS NULL AND ended_at>=t AND ended_at<t+INTERVAL 1 SECOND,1,0)),
            SUM(IF(job IS NULL AND ended_at>=t AND ended_at<t+INTERVAL 1 SECOND AND state!='completed',1,0)),
            AVG(IF(job IS NULL AND ended_at>=t AND ended_at<t+INTERVAL 1 SECOND,TIMESTAMPDIFF(MICROSECOND,enqueued_at,ended_at)/1000,NULL))
            FROM ticks LEFT JOIN recent ON enqueued_at<t+INTERVAL 1 SECOND AND (ended_at IS NULL OR ended_at>=t) GROUP BY t ORDER BY t`, args...)
		if err != nil {
			return out, err
		}
		defer samples.Close()
		for samples.Next() {
			var v TrafficSecond
			if err = samples.Scan(&v.UTC, &v.OnlineQueue, &v.BatchQueue, &v.BatchRunning, &v.OnlineFinished, &v.OnlineFailed, &v.OnlineMS); err != nil {
				return out, err
			}
			out.Seconds = append(out.Seconds, v)
		}
		if err = samples.Err(); err != nil {
			return out, err
		}
		devices, err := tx.QueryContext(ctx, `SELECT n.id,n.device,n.engine,SUM(x.slots) FROM pool_instances p JOIN instances x ON (x.tenant,x.id)=(p.tenant,p.instance)
        JOIN nodes n ON (n.tenant,n.id,n.epoch)=(x.tenant,x.node,x.node_epoch) WHERE p.tenant=? AND p.pool=? AND x.state='ready'
        AND n.retired=0 AND TIMESTAMPDIFF(SECOND,n.last_heartbeat,UTC_TIMESTAMP(6))<? GROUP BY n.id,n.device,n.engine ORDER BY n.id`, i.Tenant, pool, int(HeartbeatTTL/time.Second))
		if err != nil {
			return out, err
		}
		defer devices.Close()
		for devices.Next() {
			var v TrafficDevice
			if err = devices.Scan(&v.Node, &v.Device, &v.Engine, &v.Slots); err != nil {
				return out, err
			}
			out.Hardware = append(out.Hardware, v)
		}
		return out, devices.Err()
	})
}
