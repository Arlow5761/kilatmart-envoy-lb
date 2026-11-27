package orders

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/Arlow5761/kilatmart-envoy-lb/internal/service"
	"github.com/Arlow5761/kilatmart-envoy-lb/pkg/orders"
	"github.com/google/uuid"
)

type Server struct {
	store          Store
	coordinator    *Coordinator
	advanceTimeout time.Duration
	log            *slog.Logger
}

var _ orders.StrictServerInterface = (*Server)(nil)

func NewServer(store Store, coordinator *Coordinator, advanceTimeout time.Duration, log *slog.Logger) *Server {
	return &Server{store: store, coordinator: coordinator, advanceTimeout: advanceTimeout, log: log}
}

func problem(status int, title string) orders.Problem {
	return orders.Problem{Status: status, Title: title}
}

var internalError = problem(500, "internal server error")

func orderInfo(o Order) orders.OrderInfo {
	info := orders.OrderInfo{
		OrderId:   o.ID,
		ProductId: o.ProductID,
		Quantity:  o.Quantity,
	}

	switch o.Status {
	case StatusPlaced:
		info.Status = orders.Placed
	case StatusAborted:
		info.Status = orders.Rejected
	default:
		info.Status = orders.Processing
	}
	if o.ProductName != "" {
		info.ProductName = &o.ProductName
	}
	if o.Status == StatusAborted && o.AbortReason != "" {
		info.Reason = &o.AbortReason
	}

	return info
}

func validUUID(s string) bool {
	_, err := uuid.Parse(s)
	return err == nil
}

func (s *Server) NewOrder(ctx context.Context, request orders.NewOrderRequestObject) (orders.NewOrderResponseObject, error) {
	badRequest := func(title string) (orders.NewOrderResponseObject, error) {
		return orders.NewOrder4XXApplicationProblemPlusJSONResponse{Body: problem(400, title), StatusCode: 400}, nil
	}
	body := request.Body
	if !validUUID(body.DedupId) {
		return badRequest("invalid dedup id")
	}
	if !validUUID(body.ProductId) {
		return badRequest("invalid product id")
	}
	if body.Quantity <= 0 {
		return badRequest("quantity must be positive")
	}

	order, err := s.store.CreateOrder(ctx, body.DedupId, body.ProductId, body.Quantity)
	if err != nil {
		if errors.Is(err, DBErrDedupMismatch) {
			return orders.NewOrder4XXApplicationProblemPlusJSONResponse{Body: problem(422, err.Error()), StatusCode: 422}, nil
		}
		s.log.Error("creating order", "err", err)
		return orders.NewOrder5XXApplicationProblemPlusJSONResponse{Body: internalError, StatusCode: 500}, nil
	}

	// Finish the current step even if the client disconnects.
	advanceCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.advanceTimeout)
	defer cancel()

	order, err = s.coordinator.Advance(advanceCtx, order.ID, false)
	if err != nil {
		s.log.Warn("order not settled in request", "request_id", service.RequestID(ctx), "order", order.ID, "status", order.Status, "err", err)
		return orders.NewOrder5XXApplicationProblemPlusJSONResponse{
			Body:       problem(503, "order "+order.ID+" is still being processed, retry with the same dedupId"),
			StatusCode: 503,
		}, nil
	}

	if order.Status == StatusAborted {
		if order.AbortReason == ReasonProductNotFound {
			return orders.NewOrder4XXApplicationProblemPlusJSONResponse{Body: problem(404, ReasonProductNotFound), StatusCode: 404}, nil
		}
		return orders.NewOrder409ApplicationProblemPlusJSONResponse(problem(409, "order rejected: "+order.AbortReason)), nil
	}

	return orders.NewOrder201JSONResponse(orderInfo(order)), nil
}

func (s *Server) GetOrder(ctx context.Context, request orders.GetOrderRequestObject) (orders.GetOrderResponseObject, error) {
	order, err := s.store.GetOrder(ctx, request.OrderId)
	if err != nil {
		if errors.Is(err, DBErrNotFound) {
			return orders.GetOrder4XXApplicationProblemPlusJSONResponse{Body: problem(404, "order not found"), StatusCode: 404}, nil
		}
		s.log.Error("getting order", "err", err)
		return orders.GetOrder5XXApplicationProblemPlusJSONResponse{Body: internalError, StatusCode: 500}, nil
	}

	return orders.GetOrder200JSONResponse(orderInfo(order)), nil
}
