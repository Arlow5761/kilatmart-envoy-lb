package orders

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"
)

type memStore struct {
	mu     sync.Mutex
	orders map[string]Order
	dedup  map[string]string
	nextID int
}

func newMemStore() *memStore {
	return &memStore{orders: map[string]Order{}, dedup: map[string]string{}}
}

func (s *memStore) CreateOrder(_ context.Context, key, productID string, quantity int) (Order, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if id, ok := s.dedup[key]; ok {
		return s.orders[id], nil
	}
	s.nextID++
	o := Order{ID: fmt.Sprintf("order-%d", s.nextID), Status: StatusPrepare, ProductID: productID, Quantity: quantity, UpdatedAt: time.Now()}
	s.orders[o.ID] = o
	s.dedup[key] = o.ID
	return o, nil
}

func (s *memStore) GetOrder(_ context.Context, id string) (Order, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	o, ok := s.orders[id]
	if !ok {
		return Order{}, DBErrNotFound
	}
	return o, nil
}

func (s *memStore) Transition(_ context.Context, id string, t Transition) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	o := s.orders[id]
	if o.Status != t.From {
		return false, nil
	}
	o.Status = t.To
	if t.ProductName != "" {
		o.ProductName = t.ProductName
	}
	if t.AbortReason != "" {
		o.AbortReason = t.AbortReason
	}
	o.UpdatedAt = time.Now()
	s.orders[id] = o
	return true, nil
}

func (s *memStore) ListUnresolved(_ context.Context, staleAfter time.Duration, _ int) ([]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var ids []string
	for id, o := range s.orders {
		if o.Status == StatusCommit || o.Status == StatusAborting ||
			(o.Status == StatusPrepare && time.Since(o.UpdatedAt) > staleAfter) {
			ids = append(ids, id)
		}
	}
	return ids, nil
}

func (s *memStore) AbortAllPrepared(_ context.Context, reason string) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var n int64
	for id, o := range s.orders {
		if o.Status == StatusPrepare {
			o.Status, o.AbortReason = StatusAborting, reason
			s.orders[id] = o
			n++
		}
	}
	return n, nil
}

// fakeInventory mimics the inventory service's idempotent reservation
// semantics and lets tests inject failures, including "applied, but the
// response was lost".
type fakeInventory struct {
	mu           sync.Mutex
	stock        int
	reservations map[string]string // orderID -> reserved/committed/aborted
	quantities   map[string]int
	fail         map[string]int  // op -> number of calls to fail outright
	applyAndFail map[string]int  // op -> number of calls to apply but report failure
	protocolErr  map[string]bool // op -> report a protocol violation
	calls        map[string]int
}

func newFakeInventory(stock int) *fakeInventory {
	return &fakeInventory{
		stock:        stock,
		reservations: map[string]string{},
		quantities:   map[string]int{},
		fail:         map[string]int{},
		applyAndFail: map[string]int{},
		protocolErr:  map[string]bool{},
		calls:        map[string]int{},
	}
}

var errLost = &UnavailableError{Op: "test", Err: errors.New("response lost")}

// inject reports whether to fail before applying, and whether to fail after.
func (f *fakeInventory) inject(op string) (before, after bool) {
	f.calls[op]++
	if f.fail[op] > 0 {
		f.fail[op]--
		return true, false
	}
	if f.applyAndFail[op] > 0 {
		f.applyAndFail[op]--
		return false, true
	}
	return false, false
}

func (f *fakeInventory) reserved() int {
	n := 0
	for id, st := range f.reservations {
		if st == "reserved" {
			n += f.quantities[id]
		}
	}
	return n
}

func (f *fakeInventory) Reserve(_ context.Context, _, orderID string, quantity int) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	before, after := f.inject("reserve")
	if before {
		return errLost
	}
	switch f.reservations[orderID] {
	case "aborted":
		return &RejectedError{Reason: "reservation was aborted"}
	case "":
		if f.stock < f.reserved()+quantity {
			return &RejectedError{Reason: "not enough stock"}
		}
		f.reservations[orderID] = "reserved"
		f.quantities[orderID] = quantity
	}
	if after {
		return errLost
	}
	return nil
}

func (f *fakeInventory) Commit(_ context.Context, _, orderID string) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	before, after := f.inject("commit")
	if before {
		return "", errLost
	}
	if f.protocolErr["commit"] {
		return "", ErrProtocol
	}
	switch f.reservations[orderID] {
	case "reserved":
		f.reservations[orderID] = "committed"
		f.stock -= f.quantities[orderID]
	case "committed":
	default:
		return "", ErrProtocol
	}
	if after {
		return "", errLost
	}
	return "widget", nil
}

func (f *fakeInventory) Abort(_ context.Context, _, orderID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	before, after := f.inject("abort")
	if before {
		return errLost
	}
	if f.reservations[orderID] == "committed" {
		return ErrProtocol
	}
	f.reservations[orderID] = "aborted"
	if after {
		return errLost
	}
	return nil
}

func setup(stock int) (*memStore, *fakeInventory, *Coordinator) {
	store := newMemStore()
	inv := newFakeInventory(stock)
	return store, inv, NewCoordinator(store, inv, slog.New(slog.NewTextHandler(io.Discard, nil)))
}

func create(t *testing.T, store *memStore, key string, qty int) Order {
	t.Helper()
	o, err := store.CreateOrder(context.Background(), key, "product", qty)
	if err != nil {
		t.Fatal(err)
	}
	return o
}

func advance(t *testing.T, c *Coordinator, id string, presumeAbort bool, wantErr bool) Order {
	t.Helper()
	o, err := c.Advance(context.Background(), id, presumeAbort)
	if (err != nil) != wantErr {
		t.Fatalf("Advance err = %v, wantErr %v", err, wantErr)
	}
	return o
}

func wantStatus(t *testing.T, o Order, want Status) {
	t.Helper()
	if o.Status != want {
		t.Fatalf("status = %s, want %s", o.Status, want)
	}
}

func TestHappyPath(t *testing.T) {
	store, inv, c := setup(10)
	o := create(t, store, "k", 3)

	o = advance(t, c, o.ID, false, false)
	wantStatus(t, o, StatusPlaced)
	if o.ProductName != "widget" || inv.stock != 7 || inv.reservations[o.ID] != "committed" {
		t.Fatalf("unexpected state: %+v stock=%d", o, inv.stock)
	}
}

func TestRejectedReservationIsAbortedOnInventory(t *testing.T) {
	store, inv, c := setup(2)
	o := create(t, store, "k", 3)

	o = advance(t, c, o.ID, false, false)
	wantStatus(t, o, StatusAborted)
	if o.AbortReason != "not enough stock" {
		t.Fatalf("reason = %q", o.AbortReason)
	}
	// The abort tombstone must exist so a delayed reserve cannot succeed.
	if inv.reservations[o.ID] != "aborted" {
		t.Fatalf("reservation = %q, want aborted tombstone", inv.reservations[o.ID])
	}
}

// Gap 1/2: reserve fails before or after being applied; the client retry
// resumes the same order and reserves exactly once.
func TestReserveFailureThenRetry(t *testing.T) {
	for _, mode := range []string{"before", "after"} {
		t.Run(mode, func(t *testing.T) {
			store, inv, c := setup(10)
			if mode == "before" {
				inv.fail["reserve"] = 1
			} else {
				inv.applyAndFail["reserve"] = 1
			}
			o := create(t, store, "k", 3)

			o = advance(t, c, o.ID, false, true)
			wantStatus(t, o, StatusPrepare)

			retried := create(t, store, "k", 3)
			if retried.ID != o.ID {
				t.Fatal("dedup returned a different order")
			}
			o = advance(t, c, retried.ID, false, false)
			wantStatus(t, o, StatusPlaced)
			if inv.stock != 7 {
				t.Fatalf("stock = %d, want 7", inv.stock)
			}
		})
	}
}

// Gap 2/3: the order is stuck in prepare holding a reservation; the
// reconciler presumes abort and releases the stock. A late reserve is then
// rejected.
func TestStalePrepareIsAbortedByReconciler(t *testing.T) {
	store, inv, c := setup(10)
	inv.applyAndFail["reserve"] = 1
	o := create(t, store, "k", 3)
	advance(t, c, o.ID, false, true)
	if inv.reserved() != 3 {
		t.Fatalf("reserved = %d, want 3 held", inv.reserved())
	}

	o = advance(t, c, o.ID, true, false)
	wantStatus(t, o, StatusAborted)
	if o.AbortReason != ReasonTimedOut || inv.reserved() != 0 {
		t.Fatalf("reason=%q reserved=%d", o.AbortReason, inv.reserved())
	}

	var rejected *RejectedError
	if err := inv.Reserve(context.Background(), "product", o.ID, 3); !errors.As(err, &rejected) {
		t.Fatalf("late reserve err = %v, want rejection", err)
	}
}

// Gaps 4/5: once commit is recorded, the order only moves forward, even
// when driven by the reconciler with presumeAbort, and even if the earlier
// commit was applied but its response lost.
func TestCommitIsAlwaysCompleted(t *testing.T) {
	for _, mode := range []string{"before", "after"} {
		t.Run(mode, func(t *testing.T) {
			store, inv, c := setup(10)
			if mode == "before" {
				inv.fail["commit"] = 1
			} else {
				inv.applyAndFail["commit"] = 1
			}
			o := create(t, store, "k", 3)

			o = advance(t, c, o.ID, false, true)
			wantStatus(t, o, StatusCommit)

			o = advance(t, c, o.ID, true, false)
			wantStatus(t, o, StatusPlaced)
			if inv.stock != 7 {
				t.Fatalf("stock = %d, want 7 (committed exactly once)", inv.stock)
			}
		})
	}
}

// An abort decision survives a failed abort call and is finished later.
func TestAbortIsAlwaysCompleted(t *testing.T) {
	store, inv, c := setup(2)
	inv.fail["abort"] = 1
	o := create(t, store, "k", 3)

	o = advance(t, c, o.ID, false, true)
	wantStatus(t, o, StatusAborting)

	o = advance(t, c, o.ID, true, false)
	wantStatus(t, o, StatusAborted)
}

func TestProtocolViolationLeavesOrderForOperator(t *testing.T) {
	store, inv, c := setup(10)
	inv.protocolErr["commit"] = true
	o := create(t, store, "k", 3)

	o, err := c.Advance(context.Background(), o.ID, false)
	if !errors.Is(err, ErrProtocol) {
		t.Fatalf("err = %v, want ErrProtocol", err)
	}
	wantStatus(t, o, StatusCommit)
}

func TestReconcileResolvesEverything(t *testing.T) {
	store, inv, c := setup(10)
	inv.fail["commit"] = 1
	a := create(t, store, "a", 3)
	advance(t, c, a.ID, false, true) // stuck in commit

	b := create(t, store, "b", 2) // never driven, stuck in prepare

	c.reconcileOnce(context.Background(), ReconcilerConfig{StaleAfter: 0, BatchSize: 10, StepTimeout: time.Second})

	a, _ = store.GetOrder(context.Background(), a.ID)
	b, _ = store.GetOrder(context.Background(), b.ID)
	wantStatus(t, a, StatusPlaced)
	wantStatus(t, b, StatusAborted)
	if inv.stock != 7 || inv.reserved() != 0 {
		t.Fatalf("stock=%d reserved=%d", inv.stock, inv.reserved())
	}
}

// After a restart, prepare orders are aborted immediately, including ones
// holding a reservation, while commit orders still complete.
func TestRestartAbortsPrepared(t *testing.T) {
	store, inv, c := setup(10)
	held := create(t, store, "held", 2)
	inv.applyAndFail["reserve"] = 1
	advance(t, c, held.ID, false, true) // reservation exists, order in prepare
	fresh := create(t, store, "fresh", 1)
	inv.fail["commit"] = 1
	committing := create(t, store, "committing", 3)
	advance(t, c, committing.ID, false, true) // stuck in commit

	if err := c.AbortInterrupted(context.Background()); err != nil {
		t.Fatal(err)
	}
	// Not stale yet: the reconciler must still pick them up right away.
	c.reconcileOnce(context.Background(), ReconcilerConfig{StaleAfter: time.Hour, BatchSize: 10, StepTimeout: time.Second})

	for _, o := range []Order{held, fresh} {
		o, _ = store.GetOrder(context.Background(), o.ID)
		wantStatus(t, o, StatusAborted)
		if o.AbortReason != ReasonRestarted {
			t.Fatalf("reason = %q", o.AbortReason)
		}
	}
	committing, _ = store.GetOrder(context.Background(), committing.ID)
	wantStatus(t, committing, StatusPlaced)
	if inv.stock != 7 || inv.reserved() != 0 {
		t.Fatalf("stock=%d reserved=%d", inv.stock, inv.reserved())
	}
}

// A client retry and the reconciler drive the same order concurrently.
func TestConcurrentDrivers(t *testing.T) {
	for range 50 {
		store, inv, c := setup(10)
		o := create(t, store, "k", 3)

		var wg sync.WaitGroup
		for i := range 4 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				c.Advance(context.Background(), o.ID, i%2 == 0)
			}()
		}
		wg.Wait()

		o, _ = store.GetOrder(context.Background(), o.ID)
		switch o.Status {
		case StatusPlaced:
			if inv.stock != 7 || inv.reservations[o.ID] != "committed" {
				t.Fatalf("placed but stock=%d res=%s", inv.stock, inv.reservations[o.ID])
			}
		case StatusAborted:
			if inv.stock != 10 || inv.reservations[o.ID] != "aborted" {
				t.Fatalf("aborted but stock=%d res=%s", inv.stock, inv.reservations[o.ID])
			}
		default:
			t.Fatalf("unsettled status %s", o.Status)
		}
	}
}
