# ServiceFederator

ServiceFederator projects an exported HTTP service from one cluster into other clusters while preserving the source identity, export generation, port contract, endpoint ownership and delivery acknowledgement. Each process uses SQLite for its authoritative state. The included Compose topology starts one producer, a consumer seeded by bootstrap, two more consumers and two real HTTP fixtures.

## What it owns

- Local services use a stable `cluster_id + service_uid` identity. A reused display name cannot continue an old service's history.
- Adding a consumer bootstraps it from a full snapshot of everything already exported, including services that have not changed for a long time. The snapshot is staged whole, then the ordered updates and withdrawals that follow it are applied.
- Every export update or withdrawal receives a new epoch. One immutable record is copied into independent per-peer outboxes.
- A consumer accepts continuous per-source sequences. Receipt does not acknowledge delivery; the acknowledgement advances only after remote state, the multi-source decision, endpoint ownership, the import and its receipt commit together.
- Compatible sources can share one projected endpoint. A withdrawal removes only that source's reference and deletes the endpoint after its final reference disappears.
- Health leases include the source, service UID, export epoch, endpoint UID, instance generation and port name. An address reused by a new process cannot inherit an old result.
- The version 1 fixed-import database remains executable input. Opening it with the current server migrates source ownership and emits one migration receipt per original source.

## Run the topology

The production image is built from the repository. The fixture containers expose `/healthz` and are deliberately separate processes.

```bash
docker compose up --build -d
bash scripts/demo.sh
```

The demo registers `catalog` on the producer, exports one immutable epoch to both consumers, synchronizes their independent streams, reads both imports and probes the real fixture. Useful state endpoints are:

```text
GET  /v1/state
GET  /v1/services
GET  /v1/outbox/{peer}
GET  /v1/imports
GET  /v1/imports/{namespace}/{name}
POST /v1/bootstrap/{peer}
GET  /v1/receipts
GET  /v1/audit
```

Stop the topology with `docker compose down`. Add `-v` only when the SQLite volumes should also be discarded.

## Production flows

### Publish to two consumers

Register the consumer processes as peers, register a local service, then create an export epoch:

```bash
curl -fsS -X PUT -H 'Content-Type: application/json' \
  --data '{"base_url":"http://consumer-east:8080","priority":100}' \
  http://127.0.0.1:18080/v1/peers/consumer-east

curl -fsS -X POST -H 'Content-Type: application/json' \
  --data '{"uid":"catalog-uid","namespace":"default","name":"catalog","generation":1,"ports":[{"name":"http","protocol":"http","port":80,"target_port":18081}],"endpoints":[{"uid":"catalog-east-1","host":"fixture-east","instance_generation":1}]}' \
  http://127.0.0.1:18080/v1/services

curl -fsS -X POST -H 'Content-Type: application/json' \
  --data '{"peers":["consumer-east","consumer-west"]}' \
  http://127.0.0.1:18080/v1/exports/catalog-uid
```

`POST /v1/exchange/sync/{peer}` sends pending records. The receiver normally reconciles the new inbox rows immediately. Repeating the call resends only unacknowledged records, and a duplicate sequence must carry the original digest.

### Add a consumer and seed it with a snapshot

A consumer that joins after services already exist has nothing in its stream. Bootstrap it so it receives every exported service, then the updates and withdrawals produced afterwards:

```bash
curl -fsS -X POST -H 'Content-Type: application/json' \
  --data '{"base_url":"http://consumer-south:8080","priority":100}' \
  http://127.0.0.1:18080/v1/bootstrap/consumer-south

curl -fsS -X POST -H 'Content-Type: application/json' \
  --data '{}' \
  http://127.0.0.1:18080/v1/exchange/sync/consumer-south
```

The producer records one snapshot with a contiguous sequence range and sends the whole block; later updates and withdrawals are queued behind it, so the consumer applies the snapshot first and then the ordered changes. A snapshot that has not been fully received is staged and cannot become an active import or advance the confirmation watermark. An interrupted sync resumes the same snapshot (repeating the bootstrap call returns it), and a service another consumer already acknowledged is not skipped for this one. Services whose latest export is a withdrawal are omitted.

### Change a port contract or withdraw

Submit the same service UID with a nondecreasing generation and its new port contract, then publish again. The new immutable export receives the next epoch. To revoke the source, call:

```bash
curl -fsS -X DELETE -H 'Content-Type: application/json' \
  --data '{"peers":["consumer-east","consumer-west"]}' \
  http://127.0.0.1:18080/v1/exports/catalog-uid
```

The consumer records a `withdrawn` receipt after recalculating remaining sources. The import disappears only when no compatible source remains.

### Recover from an interrupted projection

`scripts/failure-demo.sh` enables the `projection-failure` control on one consumer. The message reaches its durable inbox, but its acknowledgement remains behind and the producer retains the outbox row. Clearing the fault, running `POST /v1/reconcile`, and syncing again completes the original sequence without adding a second endpoint.

Other deterministic controls are `partition-outbound`, `reject-receive`, `hold-reconcile` and `probe-timeout`. Set them with `PUT /v1/faults`. These controls change only this process and are intended for local failure validation.

## Version 1 stock data

Generate the original two-source fixed-import database:

```bash
mkdir -p var
go run ./cmd/legacy-fixture -db var/legacy-v1.db -cluster consumer-legacy
go run ./cmd/servicefederator -db var/legacy-v1.db -cluster consumer-legacy -listen :18095
```

The server upgrades the file in place to schema version 3, creates remote source records and endpoint reference rows, and retains a `legacy_migrated` receipt for each source. Opening the file with another cluster ID is rejected.

## Verification

Run validation in Linux Docker:

```bash
go test ./...
go vet ./...
docker build -t servicefederator:local .
```

The native tests cover independent fanout streams, sequence gaps, projection acknowledgement boundaries, shared endpoint withdrawal, generation-bound probes, cluster identity, the real v1 migration, and consumer bootstrap: full snapshot capture including dormant services, partial-snapshot staging that cannot surface or advance the watermark, resumed sync of the same snapshot, and ordered post-snapshot updates and withdrawals. `/v1/audit` cross-checks watermarks, imports, source references, decision heads, record digests, live probe ownership, duplicate receipts and snapshot completeness from one read transaction.

## Directory map

```text
cmd/servicefederator  HTTP process
cmd/fixture-service   real probe target
cmd/legacy-fixture    original v1 stock-data writer
internal/discovery    local service and endpoint snapshots
internal/exporter     immutable export epochs and fanout
internal/exchange     HTTP delivery and receive streams
internal/reconcile    pending-message controller
internal/projection   imported service read model
internal/probe        generation-bound HTTP leases
internal/store        SQLite schema, transactions and migration
internal/audit        cross-table consistency report
scripts               repeatable normal and failure demonstrations
```
