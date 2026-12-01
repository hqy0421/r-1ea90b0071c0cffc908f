# Architecture and state transitions

## Identity layers

A display key such as `default/catalog` selects competing exports; it is not an identity. The local service identity is `(cluster_id, service_uid)`. Each mutation produces a higher export epoch, while each endpoint carries its own instance generation. This separation allows an operator to withdraw and recreate a display name without a delayed message reviving the old service or an old health lease certifying a new process.

## Delivery boundary

The producer writes the same serialized export record into one outbox per peer. Sequences are allocated independently because one consumer can be partitioned while another remains current. The consumer first persists an inbox row. Its contiguous acknowledgement stays unchanged until the row has updated the remote export view, created a decision revision, replaced the import and endpoint references, written a receipt and changed the inbox status within one SQLite transaction.

This order makes a receive-only success safe to retry. A producer that loses the HTTP response sends the same sequence and digest again. A different digest for an existing sequence is corruption and stops the stream. A sequence gap also stops the source, preventing an old contract from arriving after and overwriting a newer contract.

## Bootstrapping a new consumer

Per-peer streams only carry changes, so a consumer added after services already exist would otherwise see nothing. `POST /v1/bootstrap/{peer}` captures the producer's export heads into one snapshot and appends it to that peer's stream as a contiguous sequence block. Each service appears once at its latest epoch — including services that have not changed for a long time — and services whose latest export is a withdrawal are omitted, because they are not active at the snapshot point. Records already queued or delivered to the peer are skipped, so nothing is duplicated.

Updates and withdrawals produced after the snapshot are allocated higher sequences, so the consumer applies the snapshot first and then the ordered changes. The whole snapshot block is delivered in one batch regardless of the usual row limit; if a delivery is interrupted the same unacknowledged block is resent, which resumes the same snapshot rather than starting over. A producer also returns the existing snapshot on a repeated bootstrap call instead of rebuilding it, so an interrupted sync is not restarted and records a second consumer already acknowledged are not skipped here.

On the consumer, snapshot rows are written to the inbox tagged with their snapshot id, and a manifest records the declared range and count. They stay unapplied until every record in the range has been received; only then do they reconcile and project. `ApplyInbox` refuses a snapshot row while the snapshot is incomplete and refuses any row that is not the next expected sequence, so a later update can never overtake a partial snapshot. Because the acknowledgement is part of the same apply transaction, a partial snapshot can never become an active import or advance the confirmation watermark.

## Multi-source decisions

Peer priority and cluster ID give a deterministic first source. Other sources join only when their canonical port contract matches. Compatible endpoints with the same UID, address and instance generation are coalesced, while their source references remain separate. An incompatible reuse of an endpoint UID is rejected for that source. Every decision is stored as an immutable revision before the import head moves.

## Projection and cleanup

The import is a read model for a namespace/name key. `endpoint_sources` records which source service and export epoch keep each endpoint alive. A withdrawal updates the source record and recalculates the entire key. Deleting one source therefore preserves an endpoint used by another source, and deleting the final source removes the import. The receipt is part of the same transaction, so a visible withdrawal receipt always corresponds to the projected result.

## Probes

An HTTP probe is keyed by source cluster, service UID, export epoch, endpoint UID, endpoint instance generation and port name. The tuple is intentionally more specific than an address. A new contract, source or process gets no health status until it is checked. The `/healthz` request goes to the selected target port and stores its bounded lease; consumers expose the result beside the imported endpoint.

## Migration

Schema version 1 recorded fixed imported rows without delivery logs, export epochs or source reference tables. Its executable writer is `cmd/legacy-fixture`. The upgrade groups the original rows by source service, creates epoch 1 source exports, reconciles each display key, projects endpoint ownership and records one receipt per source. Schema version 2 gains generation-bound probe leases in version 3. Version 4 adds bootstrap snapshots: a per-peer snapshot manifest, `snapshot_id` on outbox and inbox rows, and a consumer-side snapshot manifest. The database cluster identity is retained throughout and prevents accidental attachment to another cluster process.
