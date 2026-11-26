package main

import (
	"fmt"
	"net/http"
	"os"

	"github.com/Arlow5761/kilatmart-envoy-lb/internal/analytics"
	"github.com/Arlow5761/kilatmart-envoy-lb/internal/billing"
	"github.com/Arlow5761/kilatmart-envoy-lb/internal/inventory"
	"github.com/Arlow5761/kilatmart-envoy-lb/internal/kirimcepat"
	"github.com/Arlow5761/kilatmart-envoy-lb/internal/orders"
)

func main() {
	role, exists := os.LookupEnv("SERVICE_ROLE")
	if !exists {
		panic("environment variable SERVICE_ROLE is not set")
	}

	port := os.Getenv("PORT")
	if port == "" {
		port = "8080"
	}

	switch role {
	case "analytics":
		analytics.Initialize()
	case "billing":
		billing.Initialize()
	case "inventory":
		inventory.Initialize()
	case "kirimcepat":
		kirimcepat.Initialize()
	case "orders":
		orders.Initialize()
	default:
		panic(fmt.Sprintf("SERVICE_ROLE value %s is not recognized", role))
	}

	http.ListenAndServe(":" + port, nil)
}
