package service

import (
	"context"
	"log/slog"
	"net/http"
	"os"
	"time"

	"github.com/google/uuid"
)

const (
	RequestIDHeader = "X-Request-Id"
	ServedByHeader  = "X-Served-By"
)

type requestIDKey struct{}

func WithRequestID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, requestIDKey{}, id)
}

func RequestID(ctx context.Context) string {
	id, _ := ctx.Value(requestIDKey{}).(string)
	return id
}

// Instance names this process in logs and the X-Served-By header.
func Instance() string {
	if name := os.Getenv("INSTANCE_NAME"); name != "" {
		return name
	}
	name, _ := os.Hostname()
	return name
}

// SetupLogging switches the default logger to JSON tagged with the service
// and instance, so the tests can follow a request across containers.
func SetupLogging(serviceName string) *slog.Logger {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil)).With("service", serviceName, "instance", Instance())
	slog.SetDefault(log)
	return log
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(code int) {
	r.status = code
	r.ResponseWriter.WriteHeader(code)
}

// traced propagates the request id and logs every request except health checks.
func traced(next http.Handler) http.Handler {
	instance := Instance()
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := r.Header.Get(RequestIDHeader)
		if id == "" {
			id = uuid.NewString()
		}
		w.Header().Set(RequestIDHeader, id)
		w.Header().Set(ServedByHeader, instance)

		if r.URL.Path == "/healthz" {
			next.ServeHTTP(w, r)
			return
		}

		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		start := time.Now()
		next.ServeHTTP(rec, r.WithContext(WithRequestID(r.Context(), id)))

		slog.Info("request",
			"request_id", id,
			"method", r.Method,
			"path", r.URL.Path,
			"status", rec.status,
			"duration_ms", time.Since(start).Milliseconds(),
			"attempt", r.Header.Get("X-Envoy-Attempt-Count"),
		)
	})
}
