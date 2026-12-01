package exporter

import (
	"context"
	"fmt"

	"servicefederator/internal/discovery"
	"servicefederator/internal/store"
)

type Exporter struct {
	store   *store.Store
	catalog *discovery.Catalog
}

func New(database *store.Store, catalog *discovery.Catalog) *Exporter {
	return &Exporter{store: database, catalog: catalog}
}

type PublishRequest struct {
	ServiceUID string   `json:"service_uid"`
	Peers      []string `json:"peers"`
}

type WithdrawRequest struct {
	ServiceUID string   `json:"service_uid"`
	Peers      []string `json:"peers"`
}

type BootstrapRequest struct {
	PeerID   string `json:"peer_id"`
	BaseURL  string `json:"base_url"`
	Priority int    `json:"priority"`
}

func (e *Exporter) Publish(ctx context.Context, request PublishRequest) (store.ExportRecord, []store.Envelope, error) {
	service, err := e.catalog.Get(ctx, request.ServiceUID)
	if err != nil {
		return store.ExportRecord{}, nil, err
	}
	record := store.ExportRecord{SourceCluster: service.ClusterID, ServiceUID: service.UID, Namespace: service.Namespace,
		Name: service.Name, Generation: service.Generation, Ports: service.Ports, Endpoints: service.Endpoints}
	return e.store.QueueExport(ctx, record, request.Peers)
}

func (e *Exporter) Withdraw(ctx context.Context, request WithdrawRequest) (store.ExportRecord, []store.Envelope, error) {
	service, err := e.catalog.Get(ctx, request.ServiceUID)
	if err != nil {
		return store.ExportRecord{}, nil, err
	}
	last, err := e.store.LastExport(ctx, request.ServiceUID)
	if err != nil && err != store.ErrNotFound {
		return store.ExportRecord{}, nil, err
	}
	if err == nil && last.Withdrawn {
		return store.ExportRecord{}, nil, fmt.Errorf("service export is already withdrawn at epoch %d", last.Epoch)
	}
	record := store.ExportRecord{SourceCluster: service.ClusterID, ServiceUID: service.UID, Namespace: service.Namespace,
		Name: service.Name, Generation: service.Generation, Withdrawn: true, Ports: service.Ports}
	return e.store.QueueExport(ctx, record, request.Peers)
}

// Bootstrap queues a full snapshot of every exported service for one peer.
// Unknown peers are registered from the request's base_url so an operator can
// add a consumer in a single call. It returns the manifest range and whether a
// previous bootstrap had already completed.
func (e *Exporter) Bootstrap(ctx context.Context, request BootstrapRequest) (store.Envelope, int, bool, error) {
	if request.PeerID == "" {
		return store.Envelope{}, 0, false, fmt.Errorf("peer is required")
	}
	if _, err := e.store.Peer(ctx, request.PeerID); err != nil {
		if err != store.ErrNotFound {
			return store.Envelope{}, 0, false, err
		}
		if request.BaseURL == "" {
			return store.Envelope{}, 0, false, fmt.Errorf("peer %q is unknown; base_url is required to register it", request.PeerID)
		}
		if _, err := e.store.PutPeer(ctx, store.Cluster{ID: request.PeerID, BaseURL: request.BaseURL, Priority: request.Priority}); err != nil {
			return store.Envelope{}, 0, false, err
		}
	}
	envelope, count, completed, err := e.store.BootstrapPeer(ctx, request.PeerID)
	return envelope, count, completed, err
}
