package main

import (
	"context"
	"log/slog"
	"os"

	"github.com/Arlow5761/kilatmart-envoy-lb/internal/inventory"
	"github.com/Arlow5761/kilatmart-envoy-lb/internal/service"
	inventoryapi "github.com/Arlow5761/kilatmart-envoy-lb/pkg/inventory"
)

type Database struct {
	concrete *inventory.Database
}

func (db *Database) Begin(ctx context.Context) (inventory.BackingStoreTx, error) {
	tx, err := db.concrete.Begin(ctx)
	if err != nil {
		// Avoid a typed nil in the interface.
		return nil, err
	}
	return tx, nil
}

func main() {
	if err := run(); err != nil {
		slog.Error("inventory service failed", "err", err)
		os.Exit(1)
	}
}

func run() error {
	service.SetupLogging("inventory")

	addr := service.Addr("INVENTORY_SERVICE_PORT")
	dbURI := service.MustEnv("INVENTORY_DB_URI")

	db, err := inventory.OpenDatabase(dbURI)
	if err != nil {
		return err
	}
	defer db.Close()

	spec, err := inventoryapi.GetSpec()
	if err != nil {
		return err
	}

	server, err := inventory.NewServer(&Database{concrete: db})
	if err != nil {
		return err
	}

	api := inventoryapi.HandlerFromMux(inventoryapi.NewStrictHandler(server, nil), nil)

	ctx, stop := service.SignalContext()
	defer stop()

	return service.Serve(ctx, addr, service.Handler(spec, api))
}
