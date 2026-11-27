package orders

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/Arlow5761/kilatmart-envoy-lb/internal/service"
	"github.com/google/uuid"
)

type Store interface {
	CreateOrder(ctx context.Context, dedupKey string, productID string, quantity int) (Order, error)
	GetOrder(ctx context.Context, id string) (Order, error)
	Transition(ctx context.Context, id string, t Transition) (bool, error)
	ListUnresolved(ctx context.Context, staleAfter time.Duration, limit int) ([]string, error)
	AbortAllPrepared(ctx context.Context, reason string) (int64, error)
}

// Coordinator runs the 2PC with inventory. Decisions are persisted before
// they are sent, status changes are compare-and-set, and inventory calls are
// idempotent, so any step can be repeated after a crash.
type Coordinator struct {
	store     Store
	inventory Inventory
	log       *slog.Logger
}

func NewCoordinator(store Store, inventory Inventory, log *slog.Logger) *Coordinator {
	return &Coordinator{store: store, inventory: inventory, log: log}
}

const maxSteps = 8

// Advance drives the order until it is terminal or a step fails. With
// presumeAbort, a prepare order is aborted instead of reserved.
func (c *Coordinator) Advance(ctx context.Context, id string, presumeAbort bool) (Order, error) {
	var order Order
	for range maxSteps {
		var err error
		order, err = c.store.GetOrder(ctx, id)
		if err != nil {
			return order, err
		}
		if order.Status.Terminal() {
			return order, nil
		}

		if err := c.step(ctx, order, presumeAbort); err != nil {
			return order, err
		}
	}
	return order, errors.New("order did not settle")
}

func (c *Coordinator) step(ctx context.Context, order Order, presumeAbort bool) error {
	log := c.log.With("order", order.ID, "status", order.Status, "request_id", service.RequestID(ctx))

	switch order.Status {
	case StatusPrepare:
		if presumeAbort {
			log.Warn("aborting stale order")
			return c.transition(ctx, order.ID, Transition{From: StatusPrepare, To: StatusAborting, AbortReason: ReasonTimedOut})
		}

		err := c.inventory.Reserve(ctx, order.ProductID, order.ID, order.Quantity)
		var rejected *RejectedError
		if errors.As(err, &rejected) {
			log.Info("reservation rejected", "reason", rejected.Reason)
			// Abort anyway, in case an earlier delayed reserve lands later.
			return c.transition(ctx, order.ID, Transition{From: StatusPrepare, To: StatusAborting, AbortReason: rejected.Reason})
		} else if err != nil {
			return err
		}
		return c.transition(ctx, order.ID, Transition{From: StatusPrepare, To: StatusCommit})

	case StatusCommit:
		name, err := c.inventory.Commit(ctx, order.ProductID, order.ID)
		if err != nil {
			if errors.Is(err, ErrProtocol) {
				log.Error("cannot commit order", "err", err)
			}
			return err
		}
		return c.transition(ctx, order.ID, Transition{From: StatusCommit, To: StatusPlaced, ProductName: name})

	case StatusAborting:
		if err := c.inventory.Abort(ctx, order.ProductID, order.ID); err != nil {
			if errors.Is(err, ErrProtocol) {
				log.Error("cannot abort order", "err", err)
			}
			return err
		}
		return c.transition(ctx, order.ID, Transition{From: StatusAborting, To: StatusAborted})
	}

	return errors.New("unknown order status " + string(order.Status))
}

func (c *Coordinator) transition(ctx context.Context, id string, t Transition) error {
	// Losing the CAS is fine: Advance reloads and follows the winner.
	_, err := c.store.Transition(ctx, id, t)
	return err
}

// AbortInterrupted aborts every order left in prepare by a previous process.
// Only safe before serving requests, and only with a single orders instance.
func (c *Coordinator) AbortInterrupted(ctx context.Context) error {
	n, err := c.store.AbortAllPrepared(ctx, ReasonRestarted)
	if err != nil {
		return err
	}
	if n > 0 {
		c.log.Warn("aborting orders interrupted by restart", "count", n)
	}
	return nil
}

type ReconcilerConfig struct {
	Interval    time.Duration
	StaleAfter  time.Duration
	BatchSize   int
	StepTimeout time.Duration
}

// Reconcile finishes orders left unresolved by crashes or abandoned requests.
func (c *Coordinator) Reconcile(ctx context.Context, cfg ReconcilerConfig) {
	ticker := time.NewTicker(cfg.Interval)
	defer ticker.Stop()

	for {
		c.reconcileOnce(ctx, cfg)

		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (c *Coordinator) reconcileOnce(ctx context.Context, cfg ReconcilerConfig) {
	ids, err := c.store.ListUnresolved(ctx, cfg.StaleAfter, cfg.BatchSize)
	if err != nil {
		if ctx.Err() == nil {
			c.log.Error("listing unresolved orders", "err", err)
		}
		return
	}

	for _, id := range ids {
		stepCtx, cancel := context.WithTimeout(service.WithRequestID(ctx, "reconcile-"+uuid.NewString()), cfg.StepTimeout)
		order, err := c.Advance(stepCtx, id, true)
		cancel()
		if err != nil {
			c.log.Warn("order still unresolved", "order", id, "status", order.Status, "err", err)
		} else {
			c.log.Info("order resolved", "order", id, "status", order.Status)
		}
	}
}
