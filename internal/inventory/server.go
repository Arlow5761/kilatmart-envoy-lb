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

func (s *Server) NewProduct(ctx context.Context, request inventory.NewProductRequestObject) (inventory.NewProductResponseObject, error) {
	tx, err := s.backingStore.Begin(ctx)
	if err != nil {
		return inventory.NewProduct5XXApplicationProblemPlusJSONResponse{
			Body: inventory.Problem{
				Status: 500,
				Title:  "internal server error",
			},
			StatusCode: 500,
		}, nil
	}
	defer func() {
		if err != nil {
			tx.Abort()
		}
	}()

	duplicateRef, err := tx.GetDuplicate(request.Body.DedupId)
	if err != nil {
		return inventory.NewProduct5XXApplicationProblemPlusJSONResponse{
			Body: inventory.Problem{
				Status: 500,
				Title:  "internal server error",
			},
			StatusCode: 500,
		}, nil
	} else if duplicateRef != "" {
		product, err := tx.GetProduct(duplicateRef)
		if err != nil {
			return inventory.NewProduct5XXApplicationProblemPlusJSONResponse{
				Body: inventory.Problem{
					Status: 500,
					Title:  "internal server error",
				},
				StatusCode: 500,
			}, nil
		}

		return inventory.NewProduct201JSONResponse{
			ProductId:   product.ID(),
			Name:        product.Name(),
			Description: product.Description(),
			Stock:       product.Stock(),
		}, nil
	}

	productPayload := NewProduct{
		Name:        request.Body.Name,
		Description: request.Body.Description,
		Stock:       request.Body.Stock,
	}

	product, err := tx.NewProduct(productPayload)
	if err != nil {
		return inventory.NewProduct5XXApplicationProblemPlusJSONResponse{
			Body: inventory.Problem{
				Status: 500,
				Title:  "internal server error",
			},
			StatusCode: 500,
		}, nil
	}

	err = tx.Deduplicate(request.Body.DedupId, product.id)
	if err != nil {
		return inventory.NewProduct5XXApplicationProblemPlusJSONResponse{
			Body: inventory.Problem{
				Status: 500,
				Title:  "internal server error",
			},
			StatusCode: 500,
		}, nil
	}

	err = tx.Commit()
	if err != nil {
		return inventory.NewProduct5XXApplicationProblemPlusJSONResponse{
			Body: inventory.Problem{
				Status: 500,
				Title:  "internal server error",
			},
			StatusCode: 500,
		}, nil
	}

	return inventory.NewProduct201JSONResponse{
		ProductId:   product.ID(),
		Name:        product.Name(),
		Description: product.Description(),
		Stock:       product.Stock(),
	}, nil
}

func (s *Server) GetProduct(ctx context.Context, request inventory.GetProductRequestObject) (inventory.GetProductResponseObject, error) {
	tx, err := s.backingStore.Begin(ctx)
	if err != nil {
		return inventory.GetProduct5XXApplicationProblemPlusJSONResponse{
			Body: inventory.Problem{
				Status: 500,
				Title:  "internal server error",
			},
			StatusCode: 500,
		}, nil
	}
	defer tx.Abort()

	product, err := tx.GetProduct(request.ProductId)
	if err != nil {
		if errors.Is(err, DBErrNotFound) {
			return inventory.GetProduct4XXApplicationProblemPlusJSONResponse{
				Body: inventory.Problem{
					Status: 404,
					Title:  "product not found",
				},
				StatusCode: 404,
			}, nil
		} else {
			return inventory.GetProduct5XXApplicationProblemPlusJSONResponse{
				Body: inventory.Problem{
					Status: 500,
					Title:  "internal server error",
				},
				StatusCode: 500,
			}, nil
		}
	}

	return inventory.GetProduct200JSONResponse{
		ProductId:   product.ID(),
		Name:        product.Name(),
		Description: product.Description(),
		Stock:       product.Stock(),
	}, nil
}

func (s *Server) UpdateProductStock(ctx context.Context, request inventory.UpdateProductStockRequestObject) (inventory.UpdateProductStockResponseObject, error) {
	tx, err := s.backingStore.Begin(ctx)
	if err != nil {
		return inventory.UpdateProductStock5XXApplicationProblemPlusJSONResponse{
			Body: inventory.Problem{
				Status: 500,
				Title:  "internal server error",
			},
			StatusCode: 500,
		}, nil
	}
	defer func() {
		if err != nil {
			tx.Abort()
		}
	}()

	duplicateRef, err := tx.GetDuplicate(request.Body.DedupId)
	if err != nil {
		return inventory.UpdateProductStock5XXApplicationProblemPlusJSONResponse{
			Body: inventory.Problem{
				Status: 500,
				Title:  "internal server error",
			},
			StatusCode: 500,
		}, nil
	} else if duplicateRef != "" {
		product, err := tx.GetProduct(duplicateRef)
		if err != nil {
			return inventory.UpdateProductStock5XXApplicationProblemPlusJSONResponse{
				Body: inventory.Problem{
					Status: 500,
					Title:  "internal server error",
				},
				StatusCode: 500,
			}, nil
		}

		return inventory.UpdateProductStock200JSONResponse{
			ProductId:   product.ID(),
			Name:        product.Name(),
			Description: product.Description(),
			Stock:       product.Stock(),
		}, nil
	}

	product, err := tx.MutateProductStock(request.ProductId, request.Body.StockDelta)
	if err != nil {
		if errors.Is(err, DBErrNotFound) {
			return inventory.UpdateProductStock409ApplicationProblemPlusJSONResponse{
				Status: 404,
				Title:  "product not found",
			}, nil
		} else if errors.Is(err, DBErrInvalidStock) {
			return inventory.UpdateProductStock409ApplicationProblemPlusJSONResponse{
				Status: 409,
				Title:  "not enough stock",
			}, nil
		} else {
			return inventory.UpdateProductStock5XXApplicationProblemPlusJSONResponse{
				Body: inventory.Problem{
					Status: 500,
					Title:  "internal server error",
				},
				StatusCode: 500,
			}, nil
		}
	}

	err = tx.Deduplicate(request.Body.DedupId, product.id)
	if err != nil {
		return inventory.UpdateProductStock5XXApplicationProblemPlusJSONResponse{
			Body: inventory.Problem{
				Status: 500,
				Title:  "internal server error",
			},
			StatusCode: 500,
		}, nil
	}

	err = tx.Commit()
	if err != nil {
		return inventory.UpdateProductStock5XXApplicationProblemPlusJSONResponse{
			Body: inventory.Problem{
				Status: 500,
				Title:  "internal server error",
			},
			StatusCode: 500,
		}, nil
	}

	return inventory.UpdateProductStock200JSONResponse{
		ProductId:   product.ID(),
		Name:        product.Name(),
		Description: product.Description(),
		Stock:       product.Stock(),
	}, nil
}

func (s *Server) ReserveProduct(ctx context.Context, request inventory.ReserveProductRequestObject) (inventory.ReserveProductResponseObject, error) {
	tx, err := s.backingStore.Begin(ctx)
	if err != nil {
		return inventory.ReserveProduct5XXApplicationProblemPlusJSONResponse{
			Body: inventory.Problem{
				Status: 500,
				Title:  "internal server error",
			},
			StatusCode: 500,
		}, nil
	}
	defer func() {
		if err != nil {
			tx.Abort()
		}
	}()

	reservation, err := tx.ReserveProduct(request.ProductId, request.Body.OrderId, request.Body.Quantity)
	if err != nil {
		if errors.Is(err, DBErrNotFound) {
			return inventory.ReserveProduct4XXApplicationProblemPlusJSONResponse{
				Body: inventory.Problem{
					Status: 404,
					Title:  "product not found",
				},
				StatusCode: 404,
			}, nil
		} else if errors.Is(err, DBErrInvalidStock) {
			return inventory.ReserveProduct409ApplicationProblemPlusJSONResponse{
				Status: 409,
				Title:  "not enough stock",
			}, nil
		} else {
			return inventory.ReserveProduct5XXApplicationProblemPlusJSONResponse{
				Body: inventory.Problem{
					Status: 500,
					Title:  "internal server error",
				},
				StatusCode: 500,
			}, nil
		}
	}

	err = tx.Commit()
	if err != nil {
		return inventory.ReserveProduct5XXApplicationProblemPlusJSONResponse{
			Body: inventory.Problem{
				Status: 500,
				Title:  "internal server error",
			},
			StatusCode: 500,
		}, nil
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
		return inventory.CommitReservation5XXApplicationProblemPlusJSONResponse{
			Body: inventory.Problem{
				Status: 500,
				Title:  "internal server error",
			},
			StatusCode: 500,
		}, nil
	}
	defer func() {
		if err != nil {
			tx.Abort()
		}
	}()

	product, err := tx.CommitReservation(request.ProductId, request.OrderId)
	if err != nil {
		if errors.Is(err, DBErrNotFound) {
			return inventory.CommitReservation4XXApplicationProblemPlusJSONResponse{
				Body: inventory.Problem{
					Status: 404,
					Title:  "product/reservation not found",
				},
				StatusCode: 404,
			}, nil
		} else {
			return inventory.CommitReservation5XXApplicationProblemPlusJSONResponse{
				Body: inventory.Problem{
					Status: 500,
					Title:  "internal server error",
				},
				StatusCode: 500,
			}, nil
		}
	}

	err = tx.Commit()
	if err != nil {
		return inventory.CommitReservation5XXApplicationProblemPlusJSONResponse{
			Body: inventory.Problem{
				Status: 500,
				Title:  "internal server error",
			},
			StatusCode: 500,
		}, nil
	}

	return inventory.CommitReservation200JSONResponse{
		ProductId:   product.ID(),
		Name:        product.Name(),
		Description: product.Description(),
		Stock:       product.Stock(),
	}, nil
}

func (s *Server) AbortReservation(ctx context.Context, request inventory.AbortReservationRequestObject) (inventory.AbortReservationResponseObject, error) {
	tx, err := s.backingStore.Begin(ctx)
	if err != nil {
		return inventory.AbortReservation5XXApplicationProblemPlusJSONResponse{
			Body: inventory.Problem{
				Status: 500,
				Title:  "internal server error",
			},
			StatusCode: 500,
		}, nil
	}
	defer func() {
		if err != nil {
			tx.Abort()
		}
	}()

	err = tx.AbortReservation(request.ProductId, request.OrderId)
	if err != nil {
		if errors.Is(err, DBErrNotFound) {
			return inventory.AbortReservation404ApplicationProblemPlusJSONResponse{
				Status: 404,
				Title:  "reservation not found",
			}, nil
		} else {
			return inventory.AbortReservation5XXApplicationProblemPlusJSONResponse{
				Body: inventory.Problem{
					Status: 500,
					Title:  "internal server error",
				},
				StatusCode: 500,
			}, nil
		}
	}

	err = tx.Commit()
	if err != nil {
		return inventory.AbortReservation5XXApplicationProblemPlusJSONResponse{
			Body: inventory.Problem{
				Status: 500,
				Title:  "internal server error",
			},
			StatusCode: 500,
		}, nil
	}

	return inventory.AbortReservation204Response{}, nil
}
