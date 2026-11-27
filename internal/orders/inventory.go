package orders

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	"github.com/Arlow5761/kilatmart-envoy-lb/internal/service"
	inventoryapi "github.com/Arlow5761/kilatmart-envoy-lb/pkg/inventory"
)

// Inventory is the 2PC participant. Every call must be idempotent.
type Inventory interface {
	Reserve(ctx context.Context, productID, orderID string, quantity int) error
	Commit(ctx context.Context, productID, orderID string) (string, error)
	Abort(ctx context.Context, productID, orderID string) error
}

type RejectedError struct {
	Reason string
}

func (e *RejectedError) Error() string {
	return "reservation rejected: " + e.Reason
}

// ErrProtocol means inventory contradicts a recorded decision; needs an operator.
var ErrProtocol = errors.New("inventory state contradicts recorded decision")

type UnavailableError struct {
	Op     string
	Status int
	Err    error
}

func (e *UnavailableError) Error() string {
	if e.Err != nil {
		return fmt.Sprintf("inventory %s: %v", e.Op, e.Err)
	}
	return fmt.Sprintf("inventory %s: unexpected status %d", e.Op, e.Status)
}

func (e *UnavailableError) Unwrap() error { return e.Err }

type InventoryClient struct {
	client *inventoryapi.ClientWithResponses
}

func NewInventoryClient(baseURL string, httpClient *http.Client) (*InventoryClient, error) {
	propagate := func(ctx context.Context, req *http.Request) error {
		if id := service.RequestID(ctx); id != "" {
			req.Header.Set(service.RequestIDHeader, id)
		}
		return nil
	}
	client, err := inventoryapi.NewClientWithResponses(baseURL,
		inventoryapi.WithHTTPClient(httpClient),
		inventoryapi.WithRequestEditorFn(propagate),
	)
	if err != nil {
		return nil, err
	}
	return &InventoryClient{client: client}, nil
}

func problemTitle(p *inventoryapi.Problem, fallback string) string {
	if p != nil && p.Title != "" {
		return p.Title
	}
	return fallback
}

func (c *InventoryClient) Reserve(ctx context.Context, productID, orderID string, quantity int) error {
	resp, err := c.client.ReserveProductWithResponse(ctx, productID, inventoryapi.NewReservation{
		OrderId:  orderID,
		Quantity: quantity,
	})
	if err != nil {
		return &UnavailableError{Op: "reserve", Err: err}
	}

	switch code := resp.StatusCode(); {
	case code == http.StatusCreated:
		return nil
	case code == http.StatusNotFound:
		return &RejectedError{Reason: ReasonProductNotFound}
	case code == http.StatusConflict:
		return &RejectedError{Reason: problemTitle(resp.ApplicationproblemJSON409, "reservation rejected")}
	case code >= 400 && code < 500 && code != http.StatusRequestTimeout && code != http.StatusTooManyRequests:
		return &RejectedError{Reason: problemTitle(resp.ApplicationproblemJSON4XX, "reservation rejected")}
	default:
		return &UnavailableError{Op: "reserve", Status: code}
	}
}

func (c *InventoryClient) Commit(ctx context.Context, productID, orderID string) (string, error) {
	resp, err := c.client.CommitReservationWithResponse(ctx, productID, orderID)
	if err != nil {
		return "", &UnavailableError{Op: "commit", Err: err}
	}

	switch code := resp.StatusCode(); {
	case code == http.StatusOK && resp.JSON200 != nil:
		return resp.JSON200.Name, nil
	case code == http.StatusNotFound || code == http.StatusConflict:
		return "", fmt.Errorf("%w: commit returned %d", ErrProtocol, code)
	default:
		return "", &UnavailableError{Op: "commit", Status: code}
	}
}

func (c *InventoryClient) Abort(ctx context.Context, productID, orderID string) error {
	resp, err := c.client.AbortReservationWithResponse(ctx, productID, orderID)
	if err != nil {
		return &UnavailableError{Op: "abort", Err: err}
	}

	switch code := resp.StatusCode(); code {
	case http.StatusNoContent, http.StatusNotFound:
		// 404: no product, so nothing to abort.
		return nil
	case http.StatusConflict:
		return fmt.Errorf("%w: abort returned 409 (already committed)", ErrProtocol)
	default:
		return &UnavailableError{Op: "abort", Status: code}
	}
}
