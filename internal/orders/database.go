package orders

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

var DBErrNotFound = errors.New("order not found")
var DBErrDedupMismatch = errors.New("dedup id was used for a different order")

type Database struct {
	pool *pgxpool.Pool
}

func OpenDatabase(uri string) (*Database, error) {
	pool, err := pgxpool.New(context.Background(), uri)
	if err != nil {
		return nil, err
	}

	return &Database{pool: pool}, nil
}

func (db *Database) Close() {
	db.pool.Close()
}

func isInvalidUUID(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "22P02"
}

const orderColumns = `id, status, product_id, COALESCE(product_name, ''), quantity, COALESCE(abort_reason, ''), updated_at`

func scanOrder(row pgx.Row) (Order, error) {
	var o Order
	var status string
	err := row.Scan(&o.ID, &status, &o.ProductID, &o.ProductName, &o.Quantity, &o.AbortReason, &o.UpdatedAt)
	o.Status = Status(status)
	return o, err
}

// CreateOrder returns the existing order if the dedup key is taken.
func (db *Database) CreateOrder(ctx context.Context, dedupKey string, productID string, quantity int) (Order, error) {
	// The second attempt runs after losing a race on the dedup key.
	for range 2 {
		order, raced, err := db.createOrder(ctx, dedupKey, productID, quantity)
		if raced {
			continue
		}
		return order, err
	}
	return Order{}, errors.New("dedup key contention")
}

func (db *Database) createOrder(ctx context.Context, dedupKey string, productID string, quantity int) (order Order, raced bool, err error) {
	tx, err := db.pool.Begin(ctx)
	if err != nil {
		return Order{}, false, err
	}
	defer tx.Rollback(ctx)

	var ref string
	err = tx.QueryRow(ctx, `SELECT ref FROM dedup WHERE key = $1`, dedupKey).Scan(&ref)
	if err == nil {
		order, err := scanOrder(tx.QueryRow(ctx, `SELECT `+orderColumns+` FROM orders WHERE id = $1`, ref))
		if err != nil {
			return Order{}, false, err
		}
		if order.ProductID != productID || order.Quantity != quantity {
			return Order{}, false, DBErrDedupMismatch
		}
		return order, false, nil
	} else if !errors.Is(err, pgx.ErrNoRows) {
		return Order{}, false, err
	}

	order, err = scanOrder(tx.QueryRow(ctx, `
		INSERT INTO orders (status, product_id, quantity)
		VALUES ('prepare', $1, $2)
		RETURNING `+orderColumns,
		productID, quantity,
	))
	if err != nil {
		return Order{}, false, err
	}

	tag, err := tx.Exec(ctx, `
		INSERT INTO dedup (key, ref) VALUES ($1, $2)
		ON CONFLICT (key) DO NOTHING
	`, dedupKey, order.ID)
	if err != nil {
		return Order{}, false, err
	}
	if tag.RowsAffected() == 0 {
		return Order{}, true, nil
	}

	if err := tx.Commit(ctx); err != nil {
		return Order{}, false, err
	}

	return order, false, nil
}

func (db *Database) GetOrder(ctx context.Context, id string) (Order, error) {
	order, err := scanOrder(db.pool.QueryRow(ctx, `SELECT `+orderColumns+` FROM orders WHERE id = $1`, id))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) || isInvalidUUID(err) {
			return Order{}, DBErrNotFound
		}
		return Order{}, err
	}
	return order, nil
}

// Transition is a compare-and-set on the status.
func (db *Database) Transition(ctx context.Context, id string, t Transition) (bool, error) {
	tag, err := db.pool.Exec(ctx, `
		UPDATE orders
		SET status = $3,
		    product_name = COALESCE(NULLIF($4, ''), product_name),
		    abort_reason = COALESCE(NULLIF($5, ''), abort_reason),
		    updated_at = now()
		WHERE id = $1 AND status = $2
	`, id, string(t.From), string(t.To), t.ProductName, t.AbortReason)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() == 1, nil
}

func (db *Database) AbortAllPrepared(ctx context.Context, reason string) (int64, error) {
	tag, err := db.pool.Exec(ctx, `
		UPDATE orders
		SET status = 'aborting', abort_reason = $1, updated_at = now()
		WHERE status = 'prepare'
	`, reason)
	if err != nil {
		return 0, err
	}
	return tag.RowsAffected(), nil
}

func (db *Database) ListUnresolved(ctx context.Context, staleAfter time.Duration, limit int) ([]string, error) {
	rows, err := db.pool.Query(ctx, `
		SELECT id
		FROM orders
		WHERE status IN ('commit', 'aborting')
		   OR (status = 'prepare' AND updated_at < now() - make_interval(secs => $1))
		ORDER BY updated_at
		LIMIT $2
	`, staleAfter.Seconds(), limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}
