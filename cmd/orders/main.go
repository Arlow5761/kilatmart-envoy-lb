package main

import (
	"log/slog"
	"net/http"
	"os"
	"time"

	"github.com/Arlow5761/kilatmart-envoy-lb/internal/orders"
	"github.com/Arlow5761/kilatmart-envoy-lb/internal/service"
	ordersapi "github.com/Arlow5761/kilatmart-envoy-lb/pkg/orders"
)

func main() {
	if err := run(); err != nil {
		slog.Error("orders service failed", "err", err)
		os.Exit(1)
	}
}

func run() error {
	log := service.SetupLogging("orders")

	addr := service.Addr("ORDERS_SERVICE_PORT")
	dbURI := service.MustEnv("ORDERS_DB_URI")
	inventoryURI := service.MustEnv("INVENTORY_SERVICE_URI")

	db, err := orders.OpenDatabase(dbURI)
	if err != nil {
		return err
	}
	defer db.Close()

	// Must outlast Envoy's 10s route timeout; Envoy handles retries.
	inventory, err := orders.NewInventoryClient(inventoryURI, &http.Client{Timeout: 12 * time.Second})
	if err != nil {
		return err
	}

	spec, err := ordersapi.GetSpec()
	if err != nil {
		return err
	}

	coordinator := orders.NewCoordinator(db, inventory, log)
	server := orders.NewServer(db, coordinator, 20*time.Second, log)
	api := ordersapi.HandlerFromMux(ordersapi.NewStrictHandler(server, nil), nil)

	ctx, stop := service.SignalContext()
	defer stop()

	// Runs before serving, so no live request can own a prepare order yet.
	if err := coordinator.AbortInterrupted(ctx); err != nil {
		return err
	}

	go coordinator.Reconcile(ctx, orders.ReconcilerConfig{
		Interval:    5 * time.Second,
		StaleAfter:  30 * time.Second,
		BatchSize:   100,
		StepTimeout: 20 * time.Second,
	})

	return service.Serve(ctx, addr, service.Handler(spec, api))
}
