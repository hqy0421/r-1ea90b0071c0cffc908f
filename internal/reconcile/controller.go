package reconcile

import (
	"context"
	"errors"

	"servicefederator/internal/store"
)

type Controller struct{ store *store.Store }

func New(database *store.Store) *Controller { return &Controller{store: database} }

type Result struct {
	Applied   int              `json:"applied"`
	Blocked   int              `json:"blocked"`
	Decisions []store.Decision `json:"decisions"`
	Receipts  []store.Receipt  `json:"receipts"`
}

// Run applies pending inbox rows in order. A row that cannot yet apply - a
// partial snapshot, or a gap behind it - stops that source without failing the
// run: the remaining rows and the confirmation watermark wait for the records
// that complete the sequence.
func (c *Controller) Run(ctx context.Context, limit int) (Result, error) {
	pending, err := c.store.PendingInbox(ctx, limit)
	if err != nil {
		return Result{}, err
	}
	var result Result
	for _, envelope := range pending {
		decision, receipt, err := c.store.ApplyInbox(ctx, envelope.PeerID, envelope.Sequence)
		if err != nil {
			if errors.Is(err, store.ErrSnapshotIncomplete) || errors.Is(err, store.ErrSequenceGap) {
				result.Blocked++
				continue
			}
			result.Blocked++
			return result, err
		}
		result.Applied++
		result.Decisions = append(result.Decisions, decision)
		if receipt != nil {
			result.Receipts = append(result.Receipts, *receipt)
		}
	}
	return result, nil
}
