package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"
	"time"
)

func (s *Store) QueueExport(ctx context.Context, record ExportRecord, peerIDs []string) (ExportRecord, []Envelope, error) {
	if err := s.ensureOpen(); err != nil {
		return ExportRecord{}, nil, err
	}
	if record.SourceCluster == "" {
		record.SourceCluster = s.clusterID
	}
	if record.SourceCluster != s.clusterID {
		return ExportRecord{}, nil, fmt.Errorf("export source %q does not match local cluster %q", record.SourceCluster, s.clusterID)
	}
	if len(peerIDs) == 0 {
		return ExportRecord{}, nil, fmt.Errorf("at least one peer is required")
	}
	peerIDs = uniqueSorted(peerIDs)
	now := time.Now().UTC()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return ExportRecord{}, nil, fmt.Errorf("begin export transaction: %w", err)
	}
	defer tx.Rollback()
	var currentEpoch int64
	err = tx.QueryRowContext(ctx, `SELECT epoch FROM export_heads WHERE service_uid=?`, record.ServiceUID).Scan(&currentEpoch)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return ExportRecord{}, nil, fmt.Errorf("read export head: %w", err)
	}
	record.Epoch = currentEpoch + 1
	record.ID = fmt.Sprintf("%s:%s:%d", record.SourceCluster, record.ServiceUID, record.Epoch)
	record.CreatedAt = now
	record.Ports = CanonicalPorts(record.Ports)
	digest, err := record.CalculateDigest()
	if err != nil {
		return ExportRecord{}, nil, err
	}
	record.Digest = digest
	if err := record.Validate(); err != nil {
		return ExportRecord{}, nil, err
	}
	recordJSON, err := marshalJSON(record)
	if err != nil {
		return ExportRecord{}, nil, fmt.Errorf("marshal export record: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO export_heads(service_uid,epoch,last_record_json,updated_at) VALUES(?,?,?,?)
		ON CONFLICT(service_uid) DO UPDATE SET epoch=excluded.epoch,last_record_json=excluded.last_record_json,updated_at=excluded.updated_at`,
		record.ServiceUID, record.Epoch, recordJSON, dbTime(now)); err != nil {
		return ExportRecord{}, nil, fmt.Errorf("write export head: %w", err)
	}
	envelopes := make([]Envelope, 0, len(peerIDs))
	for _, peerID := range peerIDs {
		var nextSequence int64
		if err := tx.QueryRowContext(ctx, `SELECT next_outbound FROM peer_sequences WHERE peer_id=?`, peerID).Scan(&nextSequence); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return ExportRecord{}, nil, fmt.Errorf("peer %q: %w", peerID, ErrNotFound)
			}
			return ExportRecord{}, nil, fmt.Errorf("read sequence for peer %q: %w", peerID, err)
		}
		envelope := Envelope{PeerID: peerID, Sequence: nextSequence, Record: record, QueuedAt: now}
		if _, err := tx.ExecContext(ctx, `INSERT INTO outbox(peer_id,sequence,record_id,record_json,digest,snapshot_id,queued_at) VALUES(?,?,?,?,?,'',?)`,
			peerID, nextSequence, record.ID, recordJSON, record.Digest, dbTime(now)); err != nil {
			return ExportRecord{}, nil, fmt.Errorf("queue export for peer %q: %w", peerID, err)
		}
		if _, err := tx.ExecContext(ctx, `UPDATE peer_sequences SET next_outbound=?,updated_at=? WHERE peer_id=?`,
			nextSequence+1, dbTime(now), peerID); err != nil {
			return ExportRecord{}, nil, fmt.Errorf("advance sequence for peer %q: %w", peerID, err)
		}
		envelopes = append(envelopes, envelope)
	}
	if err := tx.Commit(); err != nil {
		return ExportRecord{}, nil, fmt.Errorf("commit export: %w", err)
	}
	return record, envelopes, nil
}

// BootstrapPeer enqueues a full snapshot of the producer's exported services
// for one peer, so a consumer that was added after services already existed
// receives them all, including services that have not changed for a long time.
// The snapshot is appended behind anything already queued and occupies one
// contiguous sequence block; later updates and withdrawals therefore follow it
// in sequence order. Each service appears once with its latest export epoch.
// Services whose latest export is a withdrawal are omitted: they are not active
// at the snapshot point. Records already queued or delivered to this peer are
// skipped, so a service that was exported before the peer existed still gets
// its current epoch while nothing is duplicated.
//
// Calling again while a bootstrap is pending returns that same snapshot so an
// interrupted sync resumes rather than starting over. Calling after it
// completed is a no-op.
func (s *Store) BootstrapPeer(ctx context.Context, peerID string) (Envelope, int, bool, error) {
	if err := s.ensureOpen(); err != nil {
		return Envelope{}, 0, false, err
	}
	now := time.Now().UTC()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return Envelope{}, 0, false, fmt.Errorf("begin bootstrap transaction: %w", err)
	}
	defer tx.Rollback()
	var existingID string
	var existingFirst, existingLast int64
	var existingCount int
	var completedText sql.NullString
	err = tx.QueryRowContext(ctx, `SELECT snapshot_id,first_sequence,last_sequence,record_count,completed_at FROM peer_bootstraps WHERE peer_id=?`,
		peerID).Scan(&existingID, &existingFirst, &existingLast, &existingCount, &completedText)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return Envelope{}, 0, false, fmt.Errorf("read existing bootstrap: %w", err)
	}
	if err == nil {
		// One bootstrap per peer: return the existing snapshot so an
		// interrupted sync resumes the same one. Rebuilding would skip
		// services already acknowledged and silently lose them.
		return Envelope{PeerID: peerID, Sequence: existingFirst, SnapshotID: existingID, SnapshotFirst: existingFirst,
			SnapshotLast: existingLast, SnapshotCount: existingCount, QueuedAt: now}, existingCount, completedText.Valid, nil
	}
	var nextSequence int64
	if err := tx.QueryRowContext(ctx, `SELECT next_outbound FROM peer_sequences WHERE peer_id=?`, peerID).Scan(&nextSequence); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return Envelope{}, 0, false, fmt.Errorf("peer %q: %w", peerID, ErrNotFound)
		}
		return Envelope{}, 0, false, fmt.Errorf("read sequence for peer %q: %w", peerID, err)
	}
	rows, err := tx.QueryContext(ctx, `SELECT service_uid,epoch,last_record_json FROM export_heads ORDER BY service_uid`)
	if err != nil {
		return Envelope{}, 0, false, fmt.Errorf("read export heads: %w", err)
	}
	type head struct {
		record ExportRecord
	}
	var heads []head
	for rows.Next() {
		var uid, encoded string
		var epoch int64
		if err := rows.Scan(&uid, &epoch, &encoded); err != nil {
			rows.Close()
			return Envelope{}, 0, false, err
		}
		var record ExportRecord
		if err := unmarshalJSON(encoded, &record); err != nil {
			rows.Close()
			return Envelope{}, 0, false, err
		}
		heads = append(heads, head{record: record})
	}
	if err := rows.Close(); err != nil {
		return Envelope{}, 0, false, err
	}
	if err := rows.Err(); err != nil {
		return Envelope{}, 0, false, fmt.Errorf("iterate export heads: %w", err)
	}
	// A record already in this peer's outbox was delivered before the snapshot
	// (and is either applied or pending). It must not appear twice in the
	// stream, so its head is skipped; a service that was never exported to
	// this peer has no such row and is therefore captured.
	queued := make(map[string]struct{})
	outboxRows, err := tx.QueryContext(ctx, `SELECT record_id FROM outbox WHERE peer_id=?`, peerID)
	if err != nil {
		return Envelope{}, 0, false, fmt.Errorf("read peer outbox: %w", err)
	}
	for outboxRows.Next() {
		var recordID string
		if err := outboxRows.Scan(&recordID); err != nil {
			outboxRows.Close()
			return Envelope{}, 0, false, err
		}
		queued[recordID] = struct{}{}
	}
	if err := outboxRows.Close(); err != nil {
		return Envelope{}, 0, false, err
	}
	if err := outboxRows.Err(); err != nil {
		return Envelope{}, 0, false, fmt.Errorf("iterate peer outbox: %w", err)
	}
	snapshotID := fmt.Sprintf("%s:%d", peerID, nextSequence)
	first := nextSequence
	sequence := nextSequence
	included := 0
	for _, item := range heads {
		if item.record.Withdrawn {
			continue
		}
		if _, exists := queued[item.record.ID]; exists {
			continue
		}
		recordJSON, err := marshalJSON(item.record)
		if err != nil {
			return Envelope{}, 0, false, fmt.Errorf("marshal bootstrap record: %w", err)
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO outbox(peer_id,sequence,record_id,record_json,digest,snapshot_id,queued_at)
			VALUES(?,?,?,?,?,?,?)`, peerID, sequence, item.record.ID, recordJSON, item.record.Digest, snapshotID, dbTime(now)); err != nil {
			return Envelope{}, 0, false, fmt.Errorf("queue bootstrap record: %w", err)
		}
		sequence++
		included++
	}
	last := sequence - 1
	if _, err := tx.ExecContext(ctx, `INSERT INTO peer_bootstraps(peer_id,snapshot_id,first_sequence,last_sequence,record_count,created_at)
		VALUES(?,?,?,?,?,?)`, peerID, snapshotID, first, last, included, dbTime(now)); err != nil {
		return Envelope{}, 0, false, fmt.Errorf("record bootstrap manifest: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE peer_sequences SET next_outbound=?,updated_at=? WHERE peer_id=?`,
		sequence, dbTime(now), peerID); err != nil {
		return Envelope{}, 0, false, fmt.Errorf("advance sequence for bootstrap: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return Envelope{}, 0, false, fmt.Errorf("commit bootstrap: %w", err)
	}
	return Envelope{PeerID: peerID, Sequence: first, SnapshotID: snapshotID, SnapshotFirst: first, SnapshotLast: last,
		SnapshotCount: included, QueuedAt: now}, included, false, nil
}

func (s *Store) LastExport(ctx context.Context, serviceUID string) (ExportRecord, error) {
	var encoded string
	err := s.db.QueryRowContext(ctx, `SELECT last_record_json FROM export_heads WHERE service_uid=?`, serviceUID).Scan(&encoded)
	if errors.Is(err, sql.ErrNoRows) {
		return ExportRecord{}, ErrNotFound
	}
	if err != nil {
		return ExportRecord{}, fmt.Errorf("read export head: %w", err)
	}
	var record ExportRecord
	if err := unmarshalJSON(encoded, &record); err != nil {
		return ExportRecord{}, err
	}
	return record, nil
}

// PendingOutbox returns unacknowledged envelopes in sequence order. If the
// earliest pending envelope belongs to a bootstrap snapshot, the entire
// snapshot block is returned (regardless of limit) so the consumer can stage
// and confirm it in one pass; up to limit further updates follow. Repeating the
// call after a partial delivery resends from the same unacknowledged start, so
// an interrupted sync continues the same snapshot instead of skipping it.
func (s *Store) PendingOutbox(ctx context.Context, peerID string, limit int) ([]Envelope, error) {
	if limit < 1 || limit > 1000 {
		limit = 100
	}
	var headSequence int64
	var headSnapshot string
	err := s.db.QueryRowContext(ctx, `SELECT sequence,snapshot_id FROM outbox
		WHERE peer_id=? AND acked_at IS NULL ORDER BY sequence LIMIT 1`, peerID).Scan(&headSequence, &headSnapshot)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("read outbox head for %q: %w", peerID, err)
	}
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}

	const selectColumns = `SELECT o.sequence,o.record_json,o.snapshot_id,o.queued_at,
		COALESCE(b.first_sequence,0),COALESCE(b.last_sequence,0),COALESCE(b.record_count,0)
		FROM outbox o LEFT JOIN peer_bootstraps b ON b.peer_id=o.peer_id AND b.snapshot_id=o.snapshot_id`

	var envelopes []Envelope
	collect := func(rows *sql.Rows) error {
		defer rows.Close()
		for rows.Next() {
			var envelope Envelope
			var recordJSON, queuedText string
			if err := rows.Scan(&envelope.Sequence, &recordJSON, &envelope.SnapshotID, &queuedText,
				&envelope.SnapshotFirst, &envelope.SnapshotLast, &envelope.SnapshotCount); err != nil {
				return fmt.Errorf("scan outbox: %w", err)
			}
			envelope.PeerID = peerID
			if err := unmarshalJSON(recordJSON, &envelope.Record); err != nil {
				return err
			}
			queuedAt, err := parseDBTime(queuedText)
			if err != nil {
				return err
			}
			envelope.QueuedAt = queuedAt
			envelopes = append(envelopes, envelope)
		}
		return rows.Err()
	}

	if headSnapshot == "" {
		rows, err := s.db.QueryContext(ctx, selectColumns+`
			WHERE o.peer_id=? AND o.acked_at IS NULL ORDER BY o.sequence LIMIT ?`, peerID, limit)
		if err != nil {
			return nil, fmt.Errorf("read outbox for %q: %w", peerID, err)
		}
		if err := collect(rows); err != nil {
			return nil, fmt.Errorf("iterate outbox: %w", err)
		}
		return envelopes, nil
	}

	// The snapshot occupies one contiguous block. Deliver it whole, without a
	// row limit, so an interrupted sync resumes from the same block and
	// eventually completes; then append up to limit later updates/withdrawals.
	rows, err := s.db.QueryContext(ctx, selectColumns+`
		WHERE o.peer_id=? AND o.acked_at IS NULL AND o.snapshot_id=? ORDER BY o.sequence`, peerID, headSnapshot)
	if err != nil {
		return nil, fmt.Errorf("read outbox snapshot for %q: %w", peerID, err)
	}
	if err := collect(rows); err != nil {
		return nil, fmt.Errorf("iterate outbox snapshot: %w", err)
	}
	lastSnapshot := int64(0)
	if len(envelopes) > 0 {
		lastSnapshot = envelopes[len(envelopes)-1].SnapshotLast
	}
	if lastSnapshot == 0 {
		return envelopes, nil
	}
	tailRows, err := s.db.QueryContext(ctx, selectColumns+`
		WHERE o.peer_id=? AND o.acked_at IS NULL AND o.snapshot_id='' AND o.sequence>? ORDER BY o.sequence LIMIT ?`,
		peerID, lastSnapshot, limit)
	if err != nil {
		return nil, fmt.Errorf("read outbox tail for %q: %w", peerID, err)
	}
	if err := collect(tailRows); err != nil {
		return nil, fmt.Errorf("iterate outbox tail: %w", err)
	}
	return envelopes, nil
}

func (s *Store) RecordSyncAttempt(ctx context.Context, peerID string, sequences []int64, syncErr error) error {
	if len(sequences) == 0 {
		return nil
	}
	message := ""
	if syncErr != nil {
		message = syncErr.Error()
		if len(message) > 1000 {
			message = message[:1000]
		}
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin sync-attempt transaction: %w", err)
	}
	defer tx.Rollback()
	for _, sequence := range sequences {
		if _, err := tx.ExecContext(ctx, `UPDATE outbox SET attempt_count=attempt_count+1,last_error=? WHERE peer_id=? AND sequence=? AND acked_at IS NULL`,
			message, peerID, sequence); err != nil {
			return fmt.Errorf("record outbox attempt: %w", err)
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit sync attempts: %w", err)
	}
	return nil
}

func (s *Store) AcknowledgeOutbox(ctx context.Context, peerID string, ackSequence int64) error {
	if ackSequence < 0 {
		return fmt.Errorf("ack sequence cannot be negative")
	}
	now := time.Now().UTC()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin outbox ack: %w", err)
	}
	defer tx.Rollback()
	var currentAck, nextOutbound int64
	if err := tx.QueryRowContext(ctx, `SELECT outbound_ack,next_outbound FROM peer_sequences WHERE peer_id=?`, peerID).
		Scan(&currentAck, &nextOutbound); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return ErrNotFound
		}
		return fmt.Errorf("read outbound ack: %w", err)
	}
	if ackSequence < currentAck {
		return nil
	}
	if ackSequence >= nextOutbound {
		return fmt.Errorf("ack %d exceeds highest allocated sequence %d", ackSequence, nextOutbound-1)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE outbox SET acked_at=COALESCE(acked_at,?),last_error='' WHERE peer_id=? AND sequence<=?`,
		dbTime(now), peerID, ackSequence); err != nil {
		return fmt.Errorf("mark outbox acknowledged: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE peer_sequences SET outbound_ack=?,updated_at=? WHERE peer_id=?`,
		ackSequence, dbTime(now), peerID); err != nil {
		return fmt.Errorf("advance outbound ack: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE peer_bootstraps SET completed_at=? WHERE peer_id=? AND completed_at IS NULL AND last_sequence<=?`,
		dbTime(now), peerID, ackSequence); err != nil {
		return fmt.Errorf("mark bootstrap complete: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit outbound ack: %w", err)
	}
	return nil
}

func (s *Store) PeerWatermarks(ctx context.Context, peerID string) (nextOutbound, outboundAck, inboundAck int64, err error) {
	err = s.db.QueryRowContext(ctx, `SELECT next_outbound,outbound_ack,inbound_ack FROM peer_sequences WHERE peer_id=?`, peerID).
		Scan(&nextOutbound, &outboundAck, &inboundAck)
	if errors.Is(err, sql.ErrNoRows) {
		err = ErrNotFound
	} else if err != nil {
		err = fmt.Errorf("read peer watermarks: %w", err)
	}
	return
}

func uniqueSorted(values []string) []string {
	seen := make(map[string]struct{}, len(values))
	out := make([]string, 0, len(values))
	for _, value := range values {
		if value == "" {
			continue
		}
		if _, ok := seen[value]; ok {
			continue
		}
		seen[value] = struct{}{}
		out = append(out, value)
	}
	sort.Strings(out)
	return out
}
