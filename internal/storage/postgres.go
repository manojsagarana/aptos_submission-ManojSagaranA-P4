package storage

import (
	"context"
	"database/sql"
	"errors"
	"math"
	"time"

	"github.com/example/aptos-event-delivery/internal/breaker"
	"github.com/example/aptos-event-delivery/internal/delivery"
)

// SQLStore is the durable PostgreSQL implementation of the worker Source
// contract. It uses only database/sql so the application can choose a driver
// (pgx/stdlib in production) without coupling the domain to that driver.
type SQLStore struct {
	DB *sql.DB
}

type SQLIngestStore struct {
	Store   *SQLStore
	Context context.Context
}

func NewSQLStore(db *sql.DB) (*SQLStore, error) {
	if db == nil {
		return nil, errors.New("database handle is required")
	}
	return &SQLStore{DB: db}, nil
}

func NewSQLIngestStore(store *SQLStore, processContext context.Context) (*SQLIngestStore, error) {
	if store == nil {
		return nil, errors.New("SQL store is required")
	}
	if processContext == nil {
		processContext = context.Background()
	}
	return &SQLIngestStore{Store: store, Context: processContext}, nil
}

func (s *SQLStore) AppendWithContext(ctx context.Context, tenant, key, eventType string, payload []byte, id, idempotencyKey string) (delivery.Event, error) {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return delivery.Event{}, err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `INSERT INTO tenants (tenant_id) VALUES ($1) ON CONFLICT DO NOTHING`, tenant); err != nil {
		return delivery.Event{}, err
	}
	if idempotencyKey != "" {
		var existing delivery.Event
		err := tx.QueryRowContext(ctx, `
			SELECT event_id, tenant_id, partition_key, sequence_no, event_type, payload, accepted_at
			FROM events WHERE tenant_id=$1 AND idempotency_key=$2`, tenant, idempotencyKey).Scan(
			&existing.ID, &existing.TenantID, &existing.PartitionKey, &existing.Sequence,
			&existing.Type, &existing.Payload, &existing.AcceptedAt)
		if err == nil {
			return existing, tx.Commit()
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return delivery.Event{}, err
		}
	}
	// Serialize sequence allocation for this tenant/key without requiring a
	// separate mutable cursor row. The unique constraint remains the final guard.
	if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1 || ':' || $2, 0))`, tenant, key); err != nil {
		return delivery.Event{}, err
	}
	// A concurrent request with the same idempotency key can have been
	// waiting on the per-key sequence lock while the first request committed.
	// Recheck after acquiring that lock so it returns the original event rather
	// than failing the unique constraint or allocating a second sequence.
	if idempotencyKey != "" {
		var existing delivery.Event
		err := tx.QueryRowContext(ctx, `
			SELECT event_id, tenant_id, partition_key, sequence_no, event_type, payload, accepted_at
			FROM events WHERE tenant_id=$1 AND idempotency_key=$2`, tenant, idempotencyKey).Scan(
			&existing.ID, &existing.TenantID, &existing.PartitionKey, &existing.Sequence,
			&existing.Type, &existing.Payload, &existing.AcceptedAt)
		if err == nil {
			return existing, tx.Commit()
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return delivery.Event{}, err
		}
	}
	var sequence int64
	if err := tx.QueryRowContext(ctx, `
		SELECT COALESCE(MAX(sequence_no), 0) + 1
		FROM events WHERE tenant_id=$1 AND partition_key=$2`, tenant, key).Scan(&sequence); err != nil {
		return delivery.Event{}, err
	}
	acceptedAt := time.Now().UTC()
	var storedIdempotencyKey any
	if idempotencyKey != "" {
		storedIdempotencyKey = idempotencyKey
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO events (event_id, tenant_id, partition_key, sequence_no, event_type, payload, idempotency_key, accepted_at)
		VALUES ($1,$2,$3,$4,$5,$6::jsonb,$7,$8)`, id, tenant, key, sequence, eventType, payload, storedIdempotencyKey, acceptedAt); err != nil {
		return delivery.Event{}, err
	}
	if err := tx.Commit(); err != nil {
		return delivery.Event{}, err
	}
	return delivery.Event{ID: id, TenantID: tenant, PartitionKey: key, Sequence: sequence, Type: eventType, Payload: append([]byte(nil), payload...), AcceptedAt: acceptedAt}, nil
}

func (s *SQLStore) Count(ctx context.Context) int {
	var count int
	if err := s.DB.QueryRowContext(ctx, `SELECT COUNT(*) FROM events`).Scan(&count); err != nil {
		return 0
	}
	return count
}

func (s *SQLStore) TenantWeights(ctx context.Context) (map[string]int, error) {
	rows, err := s.DB.QueryContext(ctx, `SELECT tenant_id, weight FROM tenants`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := make(map[string]int)
	for rows.Next() {
		var tenant string
		var weight int
		if err := rows.Scan(&tenant, &weight); err != nil {
			return nil, err
		}
		result[tenant] = weight
	}
	return result, rows.Err()
}

func (s *SQLIngestStore) AppendWithIdempotency(tenant, key, eventType string, payload []byte, id, idempotencyKey string) (delivery.Event, error) {
	return s.Store.AppendWithContext(s.Context, tenant, key, eventType, payload, id, idempotencyKey)
}

func (s *SQLIngestStore) Len() int { return s.Store.Count(s.Context) }

func (s *SQLStore) UpsertEndpoint(ctx context.Context, endpoint delivery.Endpoint) error {
	rate := endpoint.RatePerSecond
	if rate <= 0 {
		rate = 100
	}
	burst := endpoint.Burst
	if burst < 1 {
		burst = 20
	}
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `INSERT INTO tenants (tenant_id) VALUES ($1) ON CONFLICT DO NOTHING`, endpoint.TenantID); err != nil {
		return err
	}
	endpointResult, err := tx.ExecContext(ctx, `
		INSERT INTO endpoints (endpoint_id, tenant_id, url, enabled, rate_per_second, burst)
		VALUES ($1,$2,$3,true,$4,$5)
		ON CONFLICT (endpoint_id) DO UPDATE SET url=EXCLUDED.url,
			enabled=true, rate_per_second=EXCLUDED.rate_per_second, burst=EXCLUDED.burst
		WHERE endpoints.tenant_id=EXCLUDED.tenant_id`, endpoint.ID, endpoint.TenantID, endpoint.URL, rate, burst)
	if err != nil {
		return err
	}
	if affected, err := endpointResult.RowsAffected(); err != nil {
		return err
	} else if affected != 1 {
		return errors.New("endpoint belongs to another tenant")
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO endpoint_rate_limits (endpoint_id, tokens, last_refill_at)
		VALUES ($1, $2, now()) ON CONFLICT (endpoint_id) DO NOTHING`, endpoint.ID, float64(burst)); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO endpoint_circuit_breakers (endpoint_id)
		VALUES ($1) ON CONFLICT (endpoint_id) DO NOTHING`, endpoint.ID); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO subscriptions (tenant_id, endpoint_id) VALUES ($1,$2)
		ON CONFLICT DO NOTHING`, endpoint.TenantID, endpoint.ID); err != nil {
		return err
	}
	return tx.Commit()
}

// AllowEndpoint atomically consumes one endpoint token in PostgreSQL. The row
// lock makes this budget shared by all worker replicas, while reserving a
// token before the HTTP call remains safe under the platform's at-least-once
// delivery contract: a crash can waste capacity, but cannot send too fast.
func (s *SQLStore) AllowEndpoint(ctx context.Context, endpointID string, now time.Time) (time.Duration, bool, error) {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return 0, false, err
	}
	defer tx.Rollback()
	var tokens float64
	var lastRefill time.Time
	var rate float64
	var burst int
	row := tx.QueryRowContext(ctx, `
		SELECT r.tokens, r.last_refill_at, e.rate_per_second, e.burst
		FROM endpoint_rate_limits r
		JOIN endpoints e ON e.endpoint_id=r.endpoint_id
		WHERE r.endpoint_id=$1 AND e.enabled FOR UPDATE`, endpointID)
	err = row.Scan(&tokens, &lastRefill, &rate, &burst)
	if errors.Is(err, sql.ErrNoRows) {
		// This also supports endpoints created before the rate-state table was
		// introduced, without requiring a manual backfill during a rollout.
		if _, err = tx.ExecContext(ctx, `
			INSERT INTO endpoint_rate_limits (endpoint_id, tokens, last_refill_at)
			SELECT endpoint_id, burst, $2 FROM endpoints
			WHERE endpoint_id=$1
			ON CONFLICT (endpoint_id) DO NOTHING`, endpointID, now); err != nil {
			return 0, false, err
		}
		err = tx.QueryRowContext(ctx, `
			SELECT r.tokens, r.last_refill_at, e.rate_per_second, e.burst
			FROM endpoint_rate_limits r
			JOIN endpoints e ON e.endpoint_id=r.endpoint_id
			WHERE r.endpoint_id=$1 AND e.enabled FOR UPDATE`, endpointID).
			Scan(&tokens, &lastRefill, &rate, &burst)
	}
	if err != nil {
		return 0, false, err
	}
	if rate <= 0 || burst < 1 {
		return 0, false, errors.New("invalid endpoint rate configuration")
	}
	if now.Before(lastRefill) {
		now = lastRefill
	}
	tokens = math.Min(float64(burst), tokens+now.Sub(lastRefill).Seconds()*rate)
	lastRefill = now
	allowed := tokens >= 1
	wait := time.Duration(0)
	if allowed {
		tokens--
	} else {
		wait = time.Duration(math.Ceil((1-tokens)/rate) * float64(time.Second))
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE endpoint_rate_limits SET tokens=$2, last_refill_at=$3 WHERE endpoint_id=$1`, endpointID, tokens, lastRefill); err != nil {
		return 0, false, err
	}
	if err := tx.Commit(); err != nil {
		return 0, false, err
	}
	return wait, allowed, nil
}

// AllowEndpointCircuit advances the shared endpoint breaker and, after the
// cooldown, reserves exactly one half-open probe for owner. Probe expiry makes
// a crashed worker recoverable without a manual breaker reset.
func (s *SQLStore) AllowEndpointCircuit(ctx context.Context, endpointID, owner string, now time.Time, config breaker.Config) (breaker.State, error) {
	if config.FailureThreshold < 1 || config.FailureWindow <= 0 || config.OpenFor <= 0 {
		return breaker.Closed, errors.New("invalid circuit breaker configuration")
	}
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return breaker.Closed, err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO endpoint_circuit_breakers (endpoint_id)
		SELECT endpoint_id FROM endpoints WHERE endpoint_id=$1 AND enabled
		ON CONFLICT (endpoint_id) DO NOTHING`, endpointID); err != nil {
		return breaker.Closed, err
	}
	var state string
	var failures int
	var windowStarted, openedAt, probeExpires sql.NullTime
	var probeOwner sql.NullString
	if err := tx.QueryRowContext(ctx, `
		SELECT state, failure_count, window_started_at, opened_at, probe_owner, probe_expires_at
		FROM endpoint_circuit_breakers WHERE endpoint_id=$1 FOR UPDATE`, endpointID).Scan(
		&state, &failures, &windowStarted, &openedAt, &probeOwner, &probeExpires); err != nil {
		return breaker.Closed, err
	}
	current := breaker.State(state)
	switch current {
	case breaker.Closed:
		if windowStarted.Valid && !now.Before(windowStarted.Time.Add(config.FailureWindow)) {
			failures = 0
			windowStarted = sql.NullTime{}
			if _, err := tx.ExecContext(ctx, `
				UPDATE endpoint_circuit_breakers SET failure_count=0, window_started_at=NULL WHERE endpoint_id=$1`, endpointID); err != nil {
				return current, err
			}
		}
	case breaker.Open:
		if openedAt.Valid && now.Before(openedAt.Time.Add(config.OpenFor)) {
			if err := tx.Commit(); err != nil {
				return current, err
			}
			return current, breaker.ErrOpen
		}
		if probeOwner.Valid && probeExpires.Valid && now.Before(probeExpires.Time) {
			if err := tx.Commit(); err != nil {
				return breaker.HalfOpen, err
			}
			return breaker.HalfOpen, breaker.ErrOpen
		}
		current = breaker.HalfOpen
		if _, err := tx.ExecContext(ctx, `
			UPDATE endpoint_circuit_breakers
			SET state='half-open', probe_owner=$2, probe_expires_at=$3
			WHERE endpoint_id=$1`, endpointID, owner, now.Add(config.OpenFor)); err != nil {
			return current, err
		}
	case breaker.HalfOpen:
		if probeOwner.Valid && probeOwner.String == owner {
			if err := tx.Commit(); err != nil {
				return current, err
			}
			return current, nil
		}
		if probeOwner.Valid && probeExpires.Valid && now.Before(probeExpires.Time) {
			if err := tx.Commit(); err != nil {
				return current, err
			}
			return current, breaker.ErrOpen
		}
		if _, err := tx.ExecContext(ctx, `
			UPDATE endpoint_circuit_breakers SET probe_owner=$2, probe_expires_at=$3 WHERE endpoint_id=$1`, endpointID, owner, now.Add(config.OpenFor)); err != nil {
			return current, err
		}
	default:
		return breaker.Closed, errors.New("unknown endpoint circuit state")
	}
	if err := tx.Commit(); err != nil {
		return current, err
	}
	return current, nil
}

func (s *SQLStore) SuccessEndpointCircuit(ctx context.Context, endpointID, owner string, now time.Time) (breaker.State, error) {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return breaker.Closed, err
	}
	defer tx.Rollback()
	var state string
	var probeOwner sql.NullString
	if err := tx.QueryRowContext(ctx, `
		SELECT state, probe_owner FROM endpoint_circuit_breakers WHERE endpoint_id=$1 FOR UPDATE`, endpointID).Scan(&state, &probeOwner); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return breaker.Closed, tx.Commit()
		}
		return breaker.Closed, err
	}
	current := breaker.State(state)
	if current == breaker.Open || (current == breaker.HalfOpen && probeOwner.Valid && probeOwner.String != owner) {
		if err := tx.Commit(); err != nil {
			return current, err
		}
		return current, nil
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE endpoint_circuit_breakers
		SET state='closed', failure_count=0, window_started_at=NULL,
		    opened_at=NULL, probe_owner=NULL, probe_expires_at=NULL
		WHERE endpoint_id=$1`, endpointID); err != nil {
		return current, err
	}
	if err := tx.Commit(); err != nil {
		return current, err
	}
	_ = now
	return breaker.Closed, nil
}

func (s *SQLStore) FailureEndpointCircuit(ctx context.Context, endpointID, owner string, now time.Time, config breaker.Config) (breaker.State, error) {
	if config.FailureThreshold < 1 || config.FailureWindow <= 0 || config.OpenFor <= 0 {
		return breaker.Closed, errors.New("invalid circuit breaker configuration")
	}
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return breaker.Closed, err
	}
	defer tx.Rollback()
	var state string
	var failures int
	var windowStarted sql.NullTime
	var probeOwner sql.NullString
	if err := tx.QueryRowContext(ctx, `
		SELECT state, failure_count, window_started_at, probe_owner
		FROM endpoint_circuit_breakers WHERE endpoint_id=$1 FOR UPDATE`, endpointID).Scan(&state, &failures, &windowStarted, &probeOwner); err != nil {
		return breaker.Closed, err
	}
	current := breaker.State(state)
	if current == breaker.Open || (current == breaker.HalfOpen && probeOwner.Valid && probeOwner.String != owner) {
		if err := tx.Commit(); err != nil {
			return current, err
		}
		return current, nil
	}
	if current == breaker.HalfOpen {
		current = breaker.Open
		if _, err := tx.ExecContext(ctx, `
			UPDATE endpoint_circuit_breakers
			SET state='open', failure_count=$2, opened_at=$3, probe_owner=NULL, probe_expires_at=NULL
			WHERE endpoint_id=$1`, endpointID, config.FailureThreshold, now); err != nil {
			return current, err
		}
	} else {
		if !windowStarted.Valid || !now.Before(windowStarted.Time.Add(config.FailureWindow)) {
			failures = 0
			windowStarted = sql.NullTime{Time: now, Valid: true}
		}
		failures++
		if failures >= config.FailureThreshold {
			current = breaker.Open
			if _, err := tx.ExecContext(ctx, `
				UPDATE endpoint_circuit_breakers
				SET state='open', failure_count=$2, window_started_at=$3, opened_at=$4,
				    probe_owner=NULL, probe_expires_at=NULL
				WHERE endpoint_id=$1`, endpointID, failures, windowStarted.Time, now); err != nil {
				return current, err
			}
		} else {
			current = breaker.Closed
			if _, err := tx.ExecContext(ctx, `
				UPDATE endpoint_circuit_breakers
				SET failure_count=$2, window_started_at=$3 WHERE endpoint_id=$1`, endpointID, failures, windowStarted.Time); err != nil {
				return current, err
			}
		}
	}
	if err := tx.Commit(); err != nil {
		return current, err
	}
	return current, nil
}

func (s *SQLStore) DisableEndpoint(ctx context.Context, tenantID, endpointID string) error {
	_, err := s.DB.ExecContext(ctx, `UPDATE endpoints SET enabled=false WHERE endpoint_id=$1 AND tenant_id=$2`, endpointID, tenantID)
	return err
}

func (s *SQLStore) ListEndpoints(ctx context.Context, tenantID string) ([]delivery.Endpoint, error) {
	rows, err := s.DB.QueryContext(ctx, `
		SELECT e.endpoint_id, e.tenant_id, e.url, e.rate_per_second, e.burst
		FROM endpoints e JOIN subscriptions s ON s.endpoint_id=e.endpoint_id AND s.tenant_id=e.tenant_id
		WHERE e.tenant_id=$1 AND e.enabled ORDER BY e.endpoint_id`, tenantID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := make([]delivery.Endpoint, 0)
	for rows.Next() {
		var endpoint delivery.Endpoint
		if err := rows.Scan(&endpoint.ID, &endpoint.TenantID, &endpoint.URL, &endpoint.RatePerSecond, &endpoint.Burst); err != nil {
			return nil, err
		}
		result = append(result, endpoint)
	}
	return result, rows.Err()
}

func (s *SQLStore) EnqueueFanout(ctx context.Context, event delivery.Event, endpoints []delivery.Endpoint) error {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO events (event_id, tenant_id, partition_key, sequence_no, event_type, payload, accepted_at)
		VALUES ($1,$2,$3,$4,$5,$6::jsonb,$7)
		ON CONFLICT (event_id) DO NOTHING`, event.ID, event.TenantID, event.PartitionKey,
		event.Sequence, event.Type, event.Payload, event.AcceptedAt); err != nil {
		return err
	}
	for _, endpoint := range endpoints {
		id := event.ID + ":" + endpoint.ID
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO deliveries (delivery_id, event_id, endpoint_id, tenant_id, partition_key, sequence_no, next_attempt_at)
			VALUES ($1,$2,$3,$4,$5,$6,$7)
			ON CONFLICT (event_id, endpoint_id) DO NOTHING`, id, event.ID, endpoint.ID,
			event.TenantID, event.PartitionKey, event.Sequence, event.AcceptedAt); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// ReconcileFanout is the durable outbox sweep. It makes acceptance and
// delivery-row materialization independently recoverable: if the API commits
// an event and the immediate fanout call fails, the next sweep creates the
// missing endpoint deliveries idempotently.
func (s *SQLStore) ReconcileFanout(ctx context.Context, limit int) (int64, error) {
	if limit < 1 {
		limit = 1000
	}
	result, err := s.DB.ExecContext(ctx, `
		WITH missing AS (
			SELECT e.event_id, e.tenant_id, e.partition_key, e.sequence_no,
			       s.endpoint_id
			FROM events e
			JOIN subscriptions s ON s.tenant_id=e.tenant_id
			JOIN endpoints ep ON ep.endpoint_id=s.endpoint_id AND ep.tenant_id=s.tenant_id AND ep.enabled
			LEFT JOIN deliveries d ON d.event_id=e.event_id AND d.endpoint_id=s.endpoint_id
			WHERE d.delivery_id IS NULL AND s.created_at <= e.accepted_at
			ORDER BY e.accepted_at, e.event_id, s.endpoint_id
			LIMIT $1
		)
		INSERT INTO deliveries (delivery_id, event_id, endpoint_id, tenant_id, partition_key, sequence_no)
		SELECT m.event_id || ':' || m.endpoint_id, m.event_id, m.endpoint_id,
		       m.tenant_id, m.partition_key, m.sequence_no
		FROM missing m
		ON CONFLICT (event_id, endpoint_id) DO NOTHING`, limit)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected()
}

func (s *SQLStore) Ready(ctx context.Context, now time.Time, limit int) ([]Candidate, error) {
	if limit < 1 {
		limit = 100
	}
	rows, err := s.DB.QueryContext(ctx, `
		WITH ready AS (
			SELECT d.delivery_id, d.event_id, d.tenant_id, d.endpoint_id,
			       d.partition_key, d.sequence_no, d.attempts, d.next_attempt_at,
			       e.event_type, e.payload, e.accepted_at, ep.url,
			       ep.rate_per_second, ep.burst
			FROM deliveries d
			JOIN events e ON e.event_id = d.event_id
			JOIN endpoints ep ON ep.endpoint_id = d.endpoint_id
			WHERE ep.enabled
			  AND (d.status = 'pending' OR (d.status = 'leased' AND d.lease_expires_at <= $1))
			  AND d.next_attempt_at <= $1
			  AND NOT EXISTS (
			      SELECT 1 FROM deliveries p
			      WHERE p.endpoint_id = d.endpoint_id
			        AND p.tenant_id = d.tenant_id
			        AND p.partition_key = d.partition_key
			        AND p.sequence_no < d.sequence_no
			        AND p.status NOT IN ('delivered', 'dlq')
			  )
		), ranked AS (
			SELECT ready.*, ROW_NUMBER() OVER (
				PARTITION BY tenant_id
				ORDER BY endpoint_id, partition_key, sequence_no
			) AS tenant_rank
			FROM ready
		)
		SELECT delivery_id, event_id, tenant_id, endpoint_id, partition_key,
		       sequence_no, attempts, next_attempt_at, event_type, payload,
		       accepted_at, url, rate_per_second, burst
		FROM ranked
		WHERE tenant_rank <= $2
		ORDER BY tenant_id, endpoint_id, partition_key, sequence_no`, now, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := make([]Candidate, 0, limit)
	for rows.Next() {
		candidate, err := scanCandidate(rows)
		if err != nil {
			return nil, err
		}
		result = append(result, candidate)
	}
	return result, rows.Err()
}

func (s *SQLStore) TenantState(ctx context.Context, now time.Time) (map[string]TenantState, error) {
	rows, err := s.DB.QueryContext(ctx, `
		WITH active AS (
			SELECT d.tenant_id, d.endpoint_id, d.partition_key, d.status,
			       d.next_attempt_at, d.lease_expires_at, e.accepted_at,
			       ROW_NUMBER() OVER (
				       PARTITION BY d.endpoint_id, d.tenant_id, d.partition_key
				       ORDER BY d.sequence_no
			       ) AS key_rank
			FROM deliveries d
			JOIN events e ON e.event_id=d.event_id
			WHERE d.status <> 'delivered'
		)
		SELECT tenant_id,
		       COUNT(*) FILTER (WHERE key_rank=1 AND (
			       (status='pending' AND next_attempt_at <= $1) OR
			       (status='leased' AND lease_expires_at <= $1)
		       )),
		       COUNT(*) FILTER (WHERE key_rank=1 AND status='dlq'),
		       EXTRACT(EPOCH FROM ($1 - COALESCE(
			       MIN(accepted_at) FILTER (WHERE status IN ('pending','leased')), $1
		       )))
		FROM active
		GROUP BY tenant_id`, now)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := make(map[string]TenantState)
	for rows.Next() {
		var tenant string
		var state TenantState
		var oldestSeconds float64
		if err := rows.Scan(&tenant, &state.Ready, &state.Blocked, &oldestSeconds); err != nil {
			return nil, err
		}
		state.OldestAge = time.Duration(oldestSeconds * float64(time.Second))
		result[tenant] = state
	}
	return result, rows.Err()
}

func (s *SQLStore) Claim(ctx context.Context, candidate Candidate, token string, now time.Time, leaseDuration time.Duration) (Lease, error) {
	expires := now.Add(leaseDuration)
	row := s.DB.QueryRowContext(ctx, `
		WITH claimed AS (
			UPDATE deliveries d
			SET status = 'leased', lease_owner = $2, lease_expires_at = $3
			WHERE d.delivery_id = $1
			  AND d.next_attempt_at <= $4
			  AND (d.status = 'pending' OR (d.status = 'leased' AND d.lease_expires_at <= $4))
			  AND NOT EXISTS (
			      SELECT 1 FROM deliveries p
			      WHERE p.endpoint_id = d.endpoint_id
			        AND p.tenant_id = d.tenant_id
			        AND p.partition_key = d.partition_key
			        AND p.sequence_no < d.sequence_no
			        AND p.status NOT IN ('delivered', 'dlq')
			  )
			RETURNING d.delivery_id, d.event_id, d.tenant_id, d.endpoint_id,
			          d.partition_key, d.sequence_no, d.attempts, d.next_attempt_at
		)
		SELECT c.delivery_id, c.event_id, c.tenant_id, c.endpoint_id,
		       c.partition_key, c.sequence_no, c.attempts, c.next_attempt_at,
		       e.event_type, e.payload, e.accepted_at, ep.url,
		       ep.rate_per_second, ep.burst
		FROM claimed c
		JOIN events e ON e.event_id = c.event_id
		JOIN endpoints ep ON ep.endpoint_id = c.endpoint_id`, candidate.Delivery.ID, token, expires, now)
	claimed, err := scanCandidate(row)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return Lease{}, ErrNotReady
		}
		return Lease{}, err
	}
	return Lease{Candidate: claimed, Token: token, ExpiresAt: expires}, nil
}

func (s *SQLStore) MarkAttempt(ctx context.Context, lease Lease) (Lease, error) {
	row := s.DB.QueryRowContext(ctx, `
		UPDATE deliveries
		SET attempts = attempts + 1
		WHERE delivery_id = $1 AND status = 'leased' AND lease_owner = $2
		RETURNING attempts`, lease.Candidate.Delivery.ID, lease.Token)
	if err := row.Scan(&lease.Candidate.Delivery.Attempt); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return Lease{}, ErrLeaseMismatch
		}
		return Lease{}, err
	}
	return lease, nil
}

func (s *SQLStore) Renew(ctx context.Context, lease Lease, now time.Time, leaseDuration time.Duration) error {
	result, err := s.DB.ExecContext(ctx, `
		UPDATE deliveries SET lease_expires_at = $3
		WHERE delivery_id = $1 AND status = 'leased' AND lease_owner = $2`, lease.Candidate.Delivery.ID, lease.Token, now.Add(leaseDuration))
	if err != nil {
		return err
	}
	return requireOne(result)
}

func (s *SQLStore) Ack(ctx context.Context, lease Lease, now time.Time) error {
	result, err := s.DB.ExecContext(ctx, `
		UPDATE deliveries
		SET status='delivered', delivered_at=$3, lease_owner=NULL, lease_expires_at=NULL
		WHERE delivery_id=$1 AND status='leased' AND lease_owner=$2`, lease.Candidate.Delivery.ID, lease.Token, now)
	if err != nil {
		return err
	}
	return requireOne(result)
}

func (s *SQLStore) Retry(ctx context.Context, lease Lease, next time.Time, reason string) error {
	result, err := s.DB.ExecContext(ctx, `
		UPDATE deliveries
		SET status='pending', next_attempt_at=$3, last_error=$4, lease_owner=NULL, lease_expires_at=NULL
		WHERE delivery_id=$1 AND status='leased' AND lease_owner=$2`, lease.Candidate.Delivery.ID, lease.Token, next, reason)
	if err != nil {
		return err
	}
	return requireOne(result)
}

func (s *SQLStore) MoveToDLQ(ctx context.Context, lease Lease, reason string, now time.Time) error {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var head int
	if err := tx.QueryRowContext(ctx, `
		SELECT 1 FROM deliveries
		WHERE delivery_id=$1 AND status='leased' AND lease_owner=$2 FOR UPDATE`, lease.Candidate.Delivery.ID, lease.Token).Scan(&head); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return ErrLeaseMismatch
		}
		return err
	}
	rows, err := tx.QueryContext(ctx, `
		SELECT delivery_id, endpoint_id, tenant_id, partition_key, sequence_no
		FROM deliveries
		WHERE endpoint_id=$1 AND tenant_id=$2 AND partition_key=$3
		  AND status NOT IN ('delivered','dlq')
		ORDER BY sequence_no FOR UPDATE`, lease.Candidate.Delivery.EndpointID, lease.Candidate.Delivery.TenantID, lease.Candidate.Delivery.PartitionKey)
	if err != nil {
		return err
	}
	// Read and close the result set before issuing updates on the same
	// transaction. database/sql drivers may reject another command while a
	// portal is still open on the connection.
	type dlqDelivery struct {
		deliveryID   string
		endpointID   string
		tenantID     string
		partitionKey string
		sequence     int64
	}
	moved := make([]dlqDelivery, 0)
	for rows.Next() {
		var deliveryID, endpointID, tenantID, partitionKey string
		var sequence int64
		if err := rows.Scan(&deliveryID, &endpointID, &tenantID, &partitionKey, &sequence); err != nil {
			_ = rows.Close()
			return err
		}
		moved = append(moved, dlqDelivery{deliveryID: deliveryID, endpointID: endpointID, tenantID: tenantID, partitionKey: partitionKey, sequence: sequence})
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return err
	}
	if err := rows.Close(); err != nil {
		return err
	}
	for _, item := range moved {
		if _, err := tx.ExecContext(ctx, `UPDATE deliveries SET status='dlq', last_error=$2, lease_owner=NULL, lease_expires_at=NULL WHERE delivery_id=$1`, item.deliveryID, reason); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO dlq_entries (delivery_id, endpoint_id, tenant_id, partition_key, sequence_no, reason, moved_at)
			VALUES ($1,$2,$3,$4,$5,$6,$7)
			ON CONFLICT (endpoint_id, tenant_id, partition_key, sequence_no) DO UPDATE SET reason=EXCLUDED.reason, replayed_at=NULL`, item.deliveryID, item.endpointID, item.tenantID, item.partitionKey, item.sequence, reason, now); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (s *SQLStore) Release(ctx context.Context, lease Lease, now time.Time) error {
	result, err := s.DB.ExecContext(ctx, `
		UPDATE deliveries
		SET status='pending', next_attempt_at=$3, lease_owner=NULL, lease_expires_at=NULL
		WHERE delivery_id=$1 AND status='leased' AND lease_owner=$2`, lease.Candidate.Delivery.ID, lease.Token, now)
	if err != nil {
		return err
	}
	return requireOne(result)
}

func (s *SQLStore) Replay(ctx context.Context, endpointID, tenantID, partitionKey string, now time.Time) (int64, error) {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	result, err := tx.ExecContext(ctx, `
		UPDATE deliveries d SET status='pending', attempts=0, next_attempt_at=$4, last_error=NULL
		FROM dlq_entries q
		WHERE q.delivery_id=d.delivery_id AND q.endpoint_id=$1 AND q.tenant_id=$2
		  AND q.partition_key=$3 AND q.replayed_at IS NULL`, endpointID, tenantID, partitionKey, now)
	if err != nil {
		return 0, err
	}
	count, err := result.RowsAffected()
	if err != nil {
		return 0, err
	}
	if count == 0 {
		return 0, ErrEmptyReplay
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE dlq_entries SET replayed_at=$4
		WHERE endpoint_id=$1 AND tenant_id=$2 AND partition_key=$3 AND replayed_at IS NULL`, endpointID, tenantID, partitionKey, now); err != nil {
		return 0, err
	}
	return count, tx.Commit()
}

type scanner interface{ Scan(dest ...any) error }

func scanCandidate(row scanner) (Candidate, error) {
	var result Candidate
	var next time.Time
	var accepted time.Time
	var ratePerSecond float64
	var burst int
	if err := row.Scan(
		&result.Delivery.ID, &result.Delivery.EventID, &result.Delivery.TenantID,
		&result.Delivery.EndpointID, &result.Delivery.PartitionKey, &result.Delivery.Sequence,
		&result.Delivery.Attempt, &next, &result.Delivery.Type, &result.Delivery.Payload,
		&accepted, &result.Endpoint.URL, &ratePerSecond, &burst,
	); err != nil {
		return Candidate{}, err
	}
	result.Endpoint.ID = result.Delivery.EndpointID
	result.Endpoint.TenantID = result.Delivery.TenantID
	result.Endpoint.RatePerSecond = ratePerSecond
	result.Endpoint.Burst = burst
	result.AvailableAt = next
	result.Delivery.CreatedAt = accepted
	return result, nil
}

func requireOne(result sql.Result) error {
	count, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if count != 1 {
		return ErrLeaseMismatch
	}
	return nil
}

var _ SourceWithContext = (*SQLStore)(nil)

// SourceWithContext documents the SQL variant without forcing the in-memory
// reference store to carry context parameters into its deterministic tests.
type SourceWithContext interface {
	EnqueueFanout(context.Context, delivery.Event, []delivery.Endpoint) error
	Ready(context.Context, time.Time, int) ([]Candidate, error)
	Claim(context.Context, Candidate, string, time.Time, time.Duration) (Lease, error)
}

// SQLAdapter exposes the durable store to the worker's small, context-free
// Source interface. Production wiring should construct it with a process
// context that is cancelled during hard shutdown; individual SQL statements
// still use that context and therefore do not outlive the process.
type SQLAdapter struct {
	Store   *SQLStore
	Context context.Context
	Limit   int
}

func NewSQLAdapter(store *SQLStore, processContext context.Context) (*SQLAdapter, error) {
	if store == nil {
		return nil, errors.New("SQL store is required")
	}
	if processContext == nil {
		processContext = context.Background()
	}
	return &SQLAdapter{Store: store, Context: processContext, Limit: 100}, nil
}

func (a *SQLAdapter) Ready(now time.Time) ([]Candidate, error) {
	return a.Store.Ready(a.Context, now, a.Limit)
}

func (a *SQLAdapter) TenantState(now time.Time) map[string]TenantState {
	result, _ := a.Store.TenantState(a.Context, now)
	return result
}

func (a *SQLAdapter) Claim(candidate Candidate, token string, now time.Time, leaseDuration time.Duration) (Lease, error) {
	return a.Store.Claim(a.Context, candidate, token, now, leaseDuration)
}

func (a *SQLAdapter) MarkAttempt(lease Lease) (Lease, error) {
	return a.Store.MarkAttempt(a.Context, lease)
}

func (a *SQLAdapter) Renew(lease Lease, now time.Time, leaseDuration time.Duration) error {
	return a.Store.Renew(a.Context, lease, now, leaseDuration)
}

func (a *SQLAdapter) Ack(lease Lease) error {
	return a.Store.Ack(a.Context, lease, time.Now().UTC())
}

func (a *SQLAdapter) Retry(lease Lease, next time.Time, reason string) error {
	return a.Store.Retry(a.Context, lease, next, reason)
}

func (a *SQLAdapter) MoveToDLQ(lease Lease, reason string) error {
	return a.Store.MoveToDLQ(a.Context, lease, reason, time.Now().UTC())
}

func (a *SQLAdapter) Release(lease Lease, now time.Time) error {
	return a.Store.Release(a.Context, lease, now)
}

func (a *SQLAdapter) AllowEndpoint(endpointID string, now time.Time) (time.Duration, bool, error) {
	return a.Store.AllowEndpoint(a.Context, endpointID, now)
}

func (a *SQLAdapter) AllowEndpointCircuit(endpointID, owner string, now time.Time, config breaker.Config) (breaker.State, error) {
	return a.Store.AllowEndpointCircuit(a.Context, endpointID, owner, now, config)
}

func (a *SQLAdapter) SuccessEndpointCircuit(endpointID, owner string, now time.Time) (breaker.State, error) {
	return a.Store.SuccessEndpointCircuit(a.Context, endpointID, owner, now)
}

func (a *SQLAdapter) FailureEndpointCircuit(endpointID, owner string, now time.Time, config breaker.Config) (breaker.State, error) {
	return a.Store.FailureEndpointCircuit(a.Context, endpointID, owner, now, config)
}

var _ interface {
	Ready(time.Time) ([]Candidate, error)
	Claim(Candidate, string, time.Time, time.Duration) (Lease, error)
	MarkAttempt(Lease) (Lease, error)
	Renew(Lease, time.Time, time.Duration) error
	Ack(Lease) error
	Retry(Lease, time.Time, string) error
	MoveToDLQ(Lease, string) error
	Release(Lease, time.Time) error
} = (*SQLAdapter)(nil)
