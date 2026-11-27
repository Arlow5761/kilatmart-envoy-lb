package inventory

import (
	"context"
	"errors"

	"github.com/Arlow5761/kilatmart-envoy-lb/pkg/inventory"
)

type BackingStore interface {
	Begin(ctx context.Context) (BackingStoreTx, error)
}

type BackingStoreTx interface {
	NewProduct(params NewProduct) (Product, error)
	GetProduct(id string) (Product, error)
	MutateProductStock(id string, delta int) (Product, error)
	ReserveProduct(productId string, orderId string, quantity int) (Reservation, error)
	CommitReservation(productId string, orderId string) (Product, error)
	AbortReservation(productId string, orderId string) error
	GetDuplicate(key string) (string, error)
	Deduplicate(key string, ref string) error
	Commit() error
	// Abort must be a no-op after Commit.
	Abort() error
}

type Server struct {
	backingStore BackingStore
}

var _ inventory.StrictServerInterface = (*Server)(nil)

func NewServer(backingStore BackingStore) (*Server, error) {
	return &Server{
		backingStore: backingStore,
	}, nil
}

func problem(status int, title string) inventory.Problem {
	return inventory.Problem{Status: status, Title: title}
}

var (
	internalError  = problem(500, "internal server error")
	retryableError = problem(503, "concurrent request in progress, retry")
)

func productInfo(p Product) inventory.ProductInfo {
	return inventory.ProductInfo{
		ProductId:   p.ID(),
		Name:        p.Name(),
		Description: p.Description(),
		Stock:       p.Stock(),
	}
}

func (s *Server) NewProduct(ctx context.Context, request inventory.NewProductRequestObject) (inventory.NewProductResponseObject, error) {
	if request.Body.Stock < 0 {
		return inventory.NewProduct4XXApplicationProblemPlusJSONResponse{Body: problem(400, "stock must not be negative"), StatusCode: 400}, nil
	}

	tx, err := s.backingStore.Begin(ctx)
	if err != nil {
		return inventory.NewProduct5XXApplicationProblemPlusJSONResponse{Body: internalError, StatusCode: 500}, nil
	}
	defer tx.Abort()

	duplicateRef, err := tx.GetDuplicate(request.Body.DedupId)
	if err != nil {
		if errors.Is(err, DBErrInvalidID) {
			return inventory.NewProduct4XXApplicationProblemPlusJSONResponse{Body: problem(400, "invalid dedup id"), StatusCode: 400}, nil
		}
		return inventory.NewProduct5XXApplicationProblemPlusJSONResponse{Body: internalError, StatusCode: 500}, nil
	}
	if duplicateRef != "" {
		product, err := tx.GetProduct(duplicateRef)
		if err != nil {
			return inventory.NewProduct5XXApplicationProblemPlusJSONResponse{Body: internalError, StatusCode: 500}, nil
		}
		return inventory.NewProduct201JSONResponse(productInfo(product)), nil
	}

	product, err := tx.NewProduct(NewProduct{
		Name:        request.Body.Name,
		Description: request.Body.Description,
		Stock:       request.Body.Stock,
	})
	if err != nil {
		return inventory.NewProduct5XXApplicationProblemPlusJSONResponse{Body: internalError, StatusCode: 500}, nil
	}

	if err := tx.Deduplicate(request.Body.DedupId, product.ID()); err != nil {
		if errors.Is(err, DBErrConflict) {
			return inventory.NewProduct409ApplicationProblemPlusJSONResponse(problem(409, "request is a duplicate")), nil
		}
		return inventory.NewProduct5XXApplicationProblemPlusJSONResponse{Body: internalError, StatusCode: 500}, nil
	}

	if err := tx.Commit(); err != nil {
		return inventory.NewProduct5XXApplicationProblemPlusJSONResponse{Body: internalError, StatusCode: 500}, nil
	}

	return inventory.NewProduct201JSONResponse(productInfo(product)), nil
}

func (s *Server) GetProduct(ctx context.Context, request inventory.GetProductRequestObject) (inventory.GetProductResponseObject, error) {
	tx, err := s.backingStore.Begin(ctx)
	if err != nil {
		return inventory.GetProduct5XXApplicationProblemPlusJSONResponse{Body: internalError, StatusCode: 500}, nil
	}
	defer tx.Abort()

	product, err := tx.GetProduct(request.ProductId)
	if err != nil {
		if errors.Is(err, DBErrNotFound) {
			return inventory.GetProduct4XXApplicationProblemPlusJSONResponse{Body: problem(404, "product not found"), StatusCode: 404}, nil
		}
		return inventory.GetProduct5XXApplicationProblemPlusJSONResponse{Body: internalError, StatusCode: 500}, nil
	}

	return inventory.GetProduct200JSONResponse(productInfo(product)), nil
}

func (s *Server) UpdateProductStock(ctx context.Context, request inventory.UpdateProductStockRequestObject) (inventory.UpdateProductStockResponseObject, error) {
	tx, err := s.backingStore.Begin(ctx)
	if err != nil {
		return inventory.UpdateProductStock5XXApplicationProblemPlusJSONResponse{Body: internalError, StatusCode: 500}, nil
	}
	defer tx.Abort()

	duplicateRef, err := tx.GetDuplicate(request.Body.DedupId)
	if err != nil {
		if errors.Is(err, DBErrInvalidID) {
			return inventory.UpdateProductStock4XXApplicationProblemPlusJSONResponse{Body: problem(400, "invalid dedup id"), StatusCode: 400}, nil
		}
		return inventory.UpdateProductStock5XXApplicationProblemPlusJSONResponse{Body: internalError, StatusCode: 500}, nil
	}
	if duplicateRef != "" {
		product, err := tx.GetProduct(duplicateRef)
		if err != nil {
			return inventory.UpdateProductStock5XXApplicationProblemPlusJSONResponse{Body: internalError, StatusCode: 500}, nil
		}
		return inventory.UpdateProductStock200JSONResponse(productInfo(product)), nil
	}

	product, err := tx.MutateProductStock(request.ProductId, request.Body.StockDelta)
	if err != nil {
		if errors.Is(err, DBErrNotFound) {
			return inventory.UpdateProductStock4XXApplicationProblemPlusJSONResponse{Body: problem(404, "product not found"), StatusCode: 404}, nil
		} else if errors.Is(err, DBErrInvalidStock) {
			return inventory.UpdateProductStock409ApplicationProblemPlusJSONResponse(problem(409, "not enough stock")), nil
		}
		return inventory.UpdateProductStock5XXApplicationProblemPlusJSONResponse{Body: internalError, StatusCode: 500}, nil
	}

	if err := tx.Deduplicate(request.Body.DedupId, product.ID()); err != nil {
		if errors.Is(err, DBErrConflict) {
			// Lost a race on the dedup id; a retry returns the winner's result.
			return inventory.UpdateProductStock5XXApplicationProblemPlusJSONResponse{Body: retryableError, StatusCode: 503}, nil
		}
		return inventory.UpdateProductStock5XXApplicationProblemPlusJSONResponse{Body: internalError, StatusCode: 500}, nil
	}

	if err := tx.Commit(); err != nil {
		return inventory.UpdateProductStock5XXApplicationProblemPlusJSONResponse{Body: internalError, StatusCode: 500}, nil
	}

	return inventory.UpdateProductStock200JSONResponse(productInfo(product)), nil
}

func (s *Server) ReserveProduct(ctx context.Context, request inventory.ReserveProductRequestObject) (inventory.ReserveProductResponseObject, error) {
	if request.Body.Quantity <= 0 {
		return inventory.ReserveProduct4XXApplicationProblemPlusJSONResponse{Body: problem(400, "quantity must be positive"), StatusCode: 400}, nil
	}

	tx, err := s.backingStore.Begin(ctx)
	if err != nil {
		return inventory.ReserveProduct5XXApplicationProblemPlusJSONResponse{Body: internalError, StatusCode: 500}, nil
	}
	defer tx.Abort()

	reservation, err := tx.ReserveProduct(request.ProductId, request.Body.OrderId, request.Body.Quantity)
	if err != nil {
		if errors.Is(err, DBErrNotFound) {
			return inventory.ReserveProduct4XXApplicationProblemPlusJSONResponse{Body: problem(404, "product not found"), StatusCode: 404}, nil
		} else if errors.Is(err, DBErrInvalidID) {
			return inventory.ReserveProduct4XXApplicationProblemPlusJSONResponse{Body: problem(400, "invalid order id"), StatusCode: 400}, nil
		} else if errors.Is(err, DBErrInvalidStock) {
			return inventory.ReserveProduct409ApplicationProblemPlusJSONResponse(problem(409, "not enough stock")), nil
		} else if errors.Is(err, DBErrConflict) {
			return inventory.ReserveProduct409ApplicationProblemPlusJSONResponse(problem(409, "order already has a different reservation for this product")), nil
		} else if errors.Is(err, DBErrAborted) {
			return inventory.ReserveProduct409ApplicationProblemPlusJSONResponse(problem(409, "reservation was aborted")), nil
		}
		return inventory.ReserveProduct5XXApplicationProblemPlusJSONResponse{Body: internalError, StatusCode: 500}, nil
	}

	if err := tx.Commit(); err != nil {
		return inventory.ReserveProduct5XXApplicationProblemPlusJSONResponse{Body: internalError, StatusCode: 500}, nil
	}

	return inventory.ReserveProduct201JSONResponse{
		OrderId:   reservation.OrderID(),
		ProductId: reservation.ProductID(),
		Quantity:  reservation.Quantity(),
	}, nil
}

func (s *Server) CommitReservation(ctx context.Context, request inventory.CommitReservationRequestObject) (inventory.CommitReservationResponseObject, error) {
	tx, err := s.backingStore.Begin(ctx)
	if err != nil {
		return inventory.CommitReservation5XXApplicationProblemPlusJSONResponse{Body: internalError, StatusCode: 500}, nil
	}
	defer tx.Abort()

	product, err := tx.CommitReservation(request.ProductId, request.OrderId)
	if err != nil {
		if errors.Is(err, DBErrNotFound) {
			return inventory.CommitReservation404ApplicationProblemPlusJSONResponse(problem(404, "product/reservation not found")), nil
		} else if errors.Is(err, DBErrAborted) {
			return inventory.CommitReservation409ApplicationProblemPlusJSONResponse(problem(409, "reservation was aborted")), nil
		}
		return inventory.CommitReservation5XXApplicationProblemPlusJSONResponse{Body: internalError, StatusCode: 500}, nil
	}

	if err := tx.Commit(); err != nil {
		return inventory.CommitReservation5XXApplicationProblemPlusJSONResponse{Body: internalError, StatusCode: 500}, nil
	}

	return inventory.CommitReservation200JSONResponse(productInfo(product)), nil
}

func (s *Server) AbortReservation(ctx context.Context, request inventory.AbortReservationRequestObject) (inventory.AbortReservationResponseObject, error) {
	tx, err := s.backingStore.Begin(ctx)
	if err != nil {
		return inventory.AbortReservation5XXApplicationProblemPlusJSONResponse{Body: internalError, StatusCode: 500}, nil
	}
	defer tx.Abort()

	err = tx.AbortReservation(request.ProductId, request.OrderId)
	if err != nil {
		if errors.Is(err, DBErrNotFound) {
			return inventory.AbortReservation404ApplicationProblemPlusJSONResponse(problem(404, "product not found")), nil
		} else if errors.Is(err, DBErrCommitted) {
			return inventory.AbortReservation409ApplicationProblemPlusJSONResponse(problem(409, "reservation was already committed")), nil
		}
		return inventory.AbortReservation5XXApplicationProblemPlusJSONResponse{Body: internalError, StatusCode: 500}, nil
	}

	if err := tx.Commit(); err != nil {
		return inventory.AbortReservation5XXApplicationProblemPlusJSONResponse{Body: internalError, StatusCode: 500}, nil
	}

	return inventory.AbortReservation204Response{}, nil
}
