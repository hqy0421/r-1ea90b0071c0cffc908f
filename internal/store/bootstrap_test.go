package store_test

import (
	"context"
	"errors"
	"testing"

	"servicefederator/internal/store"
)

// TestBootstrapCapturesPreExistingAndDormantServices covers the core request:
// a consumer added after services were already exported must receive them all,
// including one that has not changed for a long time, and must not receive a
// service whose latest export is a withdrawal.
func TestBootstrapCapturesPreExistingAndDormantServices(t *testing.T) {
	ctx := context.Background()
	producer := openStore(t, "producer")
	consumer := openStore(t, "consumer")
	if _, err := producer.PutPeer(ctx, store.Cluster{ID: "consumer", BaseURL: "http://consumer:8080"}); err != nil {
		t.Fatal(err)
	}
	dormant := putService(t, producer, "dormant-uid", "dormant", 1, "dormant-1")
	recent := putService(t, producer, "recent-uid", "recent", 1, "recent-1")
	retired := putService(t, producer, "retired-uid", "retired", 1, "retired-1")
	if _, _, err := producer.QueueExport(ctx, recordFrom(dormant), []string{"consumer"}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := producer.QueueExport(ctx, recordFrom(recent), []string{"consumer"}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := producer.QueueExport(ctx, recordFrom(retired), []string{"consumer"}); err != nil {
		t.Fatal(err)
	}
	withdraw := store.ExportRecord{SourceCluster: "producer", ServiceUID: "retired-uid", Namespace: "default", Name: "retired",
		Generation: 1, Withdrawn: true, Ports: retired.Ports}
	if _, _, err := producer.QueueExport(ctx, withdraw, []string{"consumer"}); err != nil {
		t.Fatal(err)
	}
	// A second consumer is registered only now, long after the first export.
	if _, err := producer.PutPeer(ctx, store.Cluster{ID: "late", BaseURL: "http://late:8080"}); err != nil {
		t.Fatal(err)
	}
	manifest, count, completed, err := producer.BootstrapPeer(ctx, "late")
	if err != nil {
		t.Fatal(err)
	}
	if completed {
		t.Fatal("fresh bootstrap reported complete")
	}
	if count != 2 {
		t.Fatalf("bootstrap captured %d services, want 2 (active only)", count)
	}
	if manifest.SnapshotFirst != 1 || manifest.SnapshotLast != 2 || manifest.SnapshotCount != 2 {
		t.Fatalf("unexpected manifest: %+v", manifest)
	}
	envelopes, err := producer.PendingOutbox(ctx, "late", 100)
	if err != nil {
		t.Fatal(err)
	}
	if len(envelopes) != 2 {
		t.Fatalf("pending bootstrap envelopes=%d want 2", len(envelopes))
	}
	for index, envelope := range envelopes {
		if envelope.SnapshotID != manifest.SnapshotID {
			t.Fatalf("envelope %d lost snapshot id: %+v", index, envelope)
		}
		if envelope.SnapshotFirst != 1 || envelope.SnapshotLast != 2 || envelope.SnapshotCount != 2 {
			t.Fatalf("envelope %d has wrong range: %+v", index, envelope)
		}
	}
	received, err := consumer.Receive(ctx, "producer", envelopes)
	if err != nil {
		t.Fatal(err)
	}
	if !received.SnapshotComplete || received.SnapshotPending {
		t.Fatalf("snapshot not completed by the full block: %+v", received)
	}
	for _, envelope := range envelopes {
		if _, _, err := consumer.ApplyInbox(ctx, "producer", envelope.Sequence); err != nil {
			t.Fatalf("apply %d: %v", envelope.Sequence, err)
		}
	}
	for _, key := range []store.ServiceKey{{Namespace: "default", Name: "dormant"}, {Namespace: "default", Name: "recent"}} {
		imported, err := consumer.Import(ctx, key)
		if err != nil {
			t.Fatalf("import %s missing: %v", key, err)
		}
		if len(imported.Endpoints) != 1 {
			t.Fatalf("import %s endpoints: %+v", key, imported.Endpoints)
		}
	}
	if _, err := consumer.Import(ctx, store.ServiceKey{Namespace: "default", Name: "retired"}); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("withdrawn service was resurrected by bootstrap: %v", err)
	}
}

// TestPartialSnapshotNeverBecomesActiveOrAdvancesAck proves that a snapshot
// which is only partly received cannot surface as an import and cannot move the
// consumer's confirmation watermark.
func TestPartialSnapshotNeverBecomesActiveOrAdvancesAck(t *testing.T) {
	ctx := context.Background()
	producer := openStore(t, "producer")
	consumer := openStore(t, "consumer")
	if _, err := producer.PutPeer(ctx, store.Cluster{ID: "consumer", BaseURL: "http://consumer:8080"}); err != nil {
		t.Fatal(err)
	}
	for index, name := range []string{"alpha", "beta", "gamma"} {
		service := putService(t, producer, name+"-uid", name, 1, name+"-1")
		if _, _, err := producer.QueueExport(ctx, recordFrom(service), []string{"consumer"}); err != nil {
			t.Fatal(err)
		}
		_ = index
	}
	if _, err := producer.PutPeer(ctx, store.Cluster{ID: "late", BaseURL: "http://late:8080"}); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := producer.BootstrapPeer(ctx, "late"); err != nil {
		t.Fatal(err)
	}
	envelopes, err := producer.PendingOutbox(ctx, "late", 100)
	if err != nil {
		t.Fatal(err)
	}
	if len(envelopes) != 3 {
		t.Fatalf("want 3 snapshot envelopes, got %d", len(envelopes))
	}
	// Deliver two of the three records.
	partial, err := consumer.Receive(ctx, "producer", envelopes[:2])
	if err != nil {
		t.Fatal(err)
	}
	if partial.SnapshotComplete {
		t.Fatalf("partial snapshot reported complete: %+v", partial)
	}
	if !partial.SnapshotPending {
		t.Fatalf("partial snapshot not reported pending: %+v", partial)
	}
	if partial.AckSequence != 0 {
		t.Fatalf("partial snapshot advanced ack to %d", partial.AckSequence)
	}
	// The first staged record is behind a still-incomplete snapshot and must
	// not apply; the second is also blocked because sequence 1 has not applied.
	if _, _, err := consumer.ApplyInbox(ctx, "producer", envelopes[0].Sequence); !errors.Is(err, store.ErrSnapshotIncomplete) {
		t.Fatalf("apply of partial snapshot sequence %d returned %v, want ErrSnapshotIncomplete", envelopes[0].Sequence, err)
	}
	if _, _, err := consumer.ApplyInbox(ctx, "producer", envelopes[1].Sequence); !errors.Is(err, store.ErrSequenceGap) {
		t.Fatalf("later row applied past an incomplete snapshot: %v", err)
	}
	if _, err := consumer.Import(ctx, store.ServiceKey{Namespace: "default", Name: "alpha"}); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("partial snapshot surfaced an import: %v", err)
	}
	_, _, ack, err := consumer.PeerWatermarks(ctx, "producer")
	if err != nil {
		t.Fatal(err)
	}
	if ack != 0 {
		t.Fatalf("inbound ack advanced on partial snapshot: %d", ack)
	}
	// Complete the snapshot; now it applies and the watermark moves.
	completed, err := consumer.Receive(ctx, "producer", envelopes)
	if err != nil {
		t.Fatal(err)
	}
	if !completed.SnapshotComplete {
		t.Fatalf("completed snapshot not marked complete: %+v", completed)
	}
	for _, envelope := range envelopes {
		if _, _, err := consumer.ApplyInbox(ctx, "producer", envelope.Sequence); err != nil {
			t.Fatalf("apply after completion %d: %v", envelope.Sequence, err)
		}
	}
	_, _, ack, err = consumer.PeerWatermarks(ctx, "producer")
	if err != nil || ack != 3 {
		t.Fatalf("ack after full snapshot=%d err=%v", ack, err)
	}
}

// TestInterruptedBootstrapResumesSameSnapshotWithoutSkipping covers restart
// recovery: re-requesting bootstrap returns the same snapshot, a partially
// delivered block is resent from the start, and the snapshot is not skipped
// just because the other consumer already acknowledged everything.
func TestInterruptedBootstrapResumesSameSnapshotWithoutSkipping(t *testing.T) {
	ctx := context.Background()
	producer := openStore(t, "producer")
	consumer := openStore(t, "consumer")
	if _, err := producer.PutPeer(ctx, store.Cluster{ID: "consumer", BaseURL: "http://consumer:8080"}); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"one", "two"} {
		service := putService(t, producer, name+"-uid", name, 1, name+"-1")
		if _, _, err := producer.QueueExport(ctx, recordFrom(service), []string{"consumer"}); err != nil {
			t.Fatal(err)
		}
	}
	// The first consumer synchronises and acknowledges everything.
	first, err := producer.PendingOutbox(ctx, "consumer", 100)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := consumer.Receive(ctx, "producer", first); err != nil {
		t.Fatal(err)
	}
	for _, envelope := range first {
		if _, _, err := consumer.ApplyInbox(ctx, "producer", envelope.Sequence); err != nil {
			t.Fatal(err)
		}
	}
	if err := producer.AcknowledgeOutbox(ctx, "consumer", 2); err != nil {
		t.Fatal(err)
	}

	// A new consumer is added and bootstrapped.
	if _, err := producer.PutPeer(ctx, store.Cluster{ID: "late", BaseURL: "http://late:8080"}); err != nil {
		t.Fatal(err)
	}
	manifest, count, _, err := producer.BootstrapPeer(ctx, "late")
	if err != nil {
		t.Fatal(err)
	}
	if count != 2 {
		t.Fatalf("bootstrap skipped records another consumer acknowledged: captured %d, want 2", count)
	}
	// Re-requesting while pending must return the identical snapshot.
	again, countAgain, _, err := producer.BootstrapPeer(ctx, "late")
	if err != nil {
		t.Fatal(err)
	}
	if again.SnapshotID != manifest.SnapshotID || countAgain != count {
		t.Fatalf("re-bootstrap started a new snapshot: %+v vs %+v", again, manifest)
	}

	// Deliver only the first record, then "restart": the resend starts at the
	// same unacknowledged sequence, not past it.
	envelopes, err := producer.PendingOutbox(ctx, "late", 100)
	if err != nil {
		t.Fatal(err)
	}
	if len(envelopes) != 2 {
		t.Fatalf("want 2 snapshot envelopes, got %d", len(envelopes))
	}
	if _, err := consumer.Receive(ctx, "producer", envelopes[:1]); err != nil {
		t.Fatal(err)
	}
	resend, err := producer.PendingOutbox(ctx, "late", 100)
	if err != nil {
		t.Fatal(err)
	}
	if len(resend) != 2 || resend[0].Sequence != envelopes[0].Sequence {
		t.Fatalf("resume did not restart the same snapshot: %+v", resend)
	}
	if resend[0].SnapshotID != manifest.SnapshotID {
		t.Fatalf("resume changed snapshot id: %s", resend[0].SnapshotID)
	}
	if _, err := consumer.Receive(ctx, "producer", resend); err != nil {
		t.Fatal(err)
	}
	for _, envelope := range resend {
		if _, _, err := consumer.ApplyInbox(ctx, "producer", envelope.Sequence); err != nil {
			t.Fatalf("apply resumed %d: %v", envelope.Sequence, err)
		}
	}
	for _, name := range []string{"one", "two"} {
		if _, err := consumer.Import(ctx, store.ServiceKey{Namespace: "default", Name: name}); err != nil {
			t.Fatalf("resumed bootstrap missing %s: %v", name, err)
		}
	}
}

// TestSnapshotThenOrderedUpdatesAndWithdrawal proves a post-snapshot change is
// applied strictly after the snapshot, and a faster update cannot overtake a
// still-staged snapshot.
func TestSnapshotThenOrderedUpdatesAndWithdrawal(t *testing.T) {
	ctx := context.Background()
	producer := openStore(t, "producer")
	consumer := openStore(t, "consumer")
	if _, err := producer.PutPeer(ctx, store.Cluster{ID: "consumer", BaseURL: "http://consumer:8080"}); err != nil {
		t.Fatal(err)
	}
	service := putService(t, producer, "catalog-uid", "catalog", 1, "catalog-1")
	if _, _, err := producer.QueueExport(ctx, recordFrom(service), []string{"consumer"}); err != nil {
		t.Fatal(err)
	}
	if _, err := producer.PutPeer(ctx, store.Cluster{ID: "late", BaseURL: "http://late:8080"}); err != nil {
		t.Fatal(err)
	}
	manifest, _, _, err := producer.BootstrapPeer(ctx, "late")
	if err != nil {
		t.Fatal(err)
	}
	// A newer contract and a withdrawal are produced after the snapshot.
	service.Generation = 2
	service.Ports[0].TargetPort = 19091
	service, err = producer.PutService(ctx, service)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := producer.QueueExport(ctx, recordFrom(service), []string{"late"}); err != nil {
		t.Fatal(err)
	}
	withdraw := store.ExportRecord{SourceCluster: "producer", ServiceUID: "catalog-uid", Namespace: "default", Name: "catalog",
		Generation: 2, Withdrawn: true, Ports: service.Ports}
	if _, _, err := producer.QueueExport(ctx, withdraw, []string{"late"}); err != nil {
		t.Fatal(err)
	}
	envelopes, err := producer.PendingOutbox(ctx, "late", 100)
	if err != nil {
		t.Fatal(err)
	}
	if len(envelopes) != 3 {
		t.Fatalf("want snapshot + update + withdraw, got %d", len(envelopes))
	}
	if envelopes[0].SnapshotID != manifest.SnapshotID {
		t.Fatalf("first envelope is not the snapshot: %+v", envelopes[0])
	}
	if envelopes[1].SnapshotID != "" || envelopes[2].SnapshotID != "" {
		t.Fatalf("post-snapshot records incorrectly carried snapshot id: %+v", envelopes[1:])
	}
	// Deliver everything but apply out of order: the update must be refused
	// until the snapshot is complete and applied first.
	if _, err := consumer.Receive(ctx, "producer", envelopes); err != nil {
		t.Fatal(err)
	}
	if _, _, err := consumer.ApplyInbox(ctx, "producer", envelopes[1].Sequence); !errors.Is(err, store.ErrSequenceGap) {
		t.Fatalf("update overtook snapshot: %v", err)
	}
	for _, envelope := range envelopes {
		if _, _, err := consumer.ApplyInbox(ctx, "producer", envelope.Sequence); err != nil {
			t.Fatalf("apply %d: %v", envelope.Sequence, err)
		}
	}
	if _, err := consumer.Import(ctx, store.ServiceKey{Namespace: "default", Name: "catalog"}); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("withdrawal after snapshot did not remove the import: %v", err)
	}
	_, _, ack, err := consumer.PeerWatermarks(ctx, "producer")
	if err != nil || ack != 3 {
		t.Fatalf("ack after ordered apply=%d err=%v", ack, err)
	}
}

func putService(t *testing.T, database *store.Store, uid, name string, generation int64, endpointUID string) store.Service {
	t.Helper()
	service := store.Service{UID: uid, ClusterID: database.ClusterID(), Namespace: "default", Name: name, Generation: generation,
		Ports:     []store.PortContract{{Name: "http", Protocol: "http", Port: 80, TargetPort: 18081}},
		Endpoints: []store.Endpoint{{UID: endpointUID, ServiceUID: uid, Host: "fixture", InstanceGeneration: generation}}}
	value, err := database.PutService(context.Background(), service)
	if err != nil {
		t.Fatal(err)
	}
	return value
}

// TestBootstrapWithNoActiveServicesIsEmptyAndHarmless proves bootstrapping a
// peer before anything is exported records an empty snapshot without wedging
// the stream; later exports flow normally.
func TestBootstrapWithNoActiveServicesIsEmptyAndHarmless(t *testing.T) {
	ctx := context.Background()
	producer := openStore(t, "producer")
	consumer := openStore(t, "consumer")
	if _, err := producer.PutPeer(ctx, store.Cluster{ID: "late", BaseURL: "http://late:8080"}); err != nil {
		t.Fatal(err)
	}
	manifest, count, completed, err := producer.BootstrapPeer(ctx, "late")
	if err != nil {
		t.Fatal(err)
	}
	if count != 0 || completed {
		t.Fatalf("empty bootstrap manifest=%+v count=%d completed=%v", manifest, count, completed)
	}
	envelopes, err := producer.PendingOutbox(ctx, "late", 100)
	if err != nil || len(envelopes) != 0 {
		t.Fatalf("empty bootstrap queued rows: %d err=%v", len(envelopes), err)
	}
	// A service exported afterwards still reaches the consumer normally.
	service := putService(t, producer, "after-uid", "after", 1, "after-1")
	if _, _, err := producer.QueueExport(ctx, recordFrom(service), []string{"late"}); err != nil {
		t.Fatal(err)
	}
	envelopes, err = producer.PendingOutbox(ctx, "late", 100)
	if err != nil || len(envelopes) != 1 {
		t.Fatalf("post-bootstrap export not queued: %d err=%v", len(envelopes), err)
	}
	if _, err := consumer.Receive(ctx, "producer", envelopes); err != nil {
		t.Fatal(err)
	}
	if _, _, err := consumer.ApplyInbox(ctx, "producer", envelopes[0].Sequence); err != nil {
		t.Fatal(err)
	}
	if _, err := consumer.Import(ctx, store.ServiceKey{Namespace: "default", Name: "after"}); err != nil {
		t.Fatalf("post-bootstrap service missing: %v", err)
	}
}
