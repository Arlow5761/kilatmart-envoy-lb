package main

import (
	"context"
	"errors"
	"net/http"
	"os"

	"github.com/Arlow5761/kilatmart-envoy-lb/internal/inventory"
	inventoryapi "github.com/Arlow5761/kilatmart-envoy-lb/pkg/inventory"
	middleware "github.com/oapi-codegen/nethttp-middleware"
)

type Database struct {
	concrete *inventory.Database
}

func (db *Database) Begin(ctx context.Context) (inventory.BackingStoreTx, error) {
	return db.concrete.Begin(ctx)
}

func main() {
	port := os.Getenv("INVENTORY_SERVICE_PORT")
	if port == "" {
		port = ":80"
	} else {
		port = ":" + port
	}

	dbConn := os.Getenv("INVENTORY_DB_URI")
	if dbConn == "" {
		panic(errors.New("inventory db uri is not set"))
	}

	db, err := inventory.OpenDatabase(dbConn)
	if err != nil {
		panic(err)
	}

	swagger, err := inventoryapi.GetSpec()
	if err != nil {
		panic(err)
	}
	swagger.Servers = nil

	server, err := inventory.NewServer(&Database{concrete: db})
	if err != nil {
		panic(err)
	}

	strictHandler := inventoryapi.NewStrictHandler(server, nil)

	mux := http.NewServeMux()
	inventoryapi.HandlerFromMux(strictHandler, mux)

	handler := middleware.OapiRequestValidator(swagger)(mux)

	err = http.ListenAndServe(port, handler)
	if err != nil {
		panic(err)
	}
}
