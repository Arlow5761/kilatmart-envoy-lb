package inventory

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Database struct {
	pool *pgxpool.Pool
}

func OpenDatabase(uri string) (*Database, error) {
	pool, err := pgxpool.New(context.Background(), uri)
	if err != nil {
		return nil, err
	}

	return &Database{
		pool: pool,
	}, nil
}

func (pool *Database) Close() {
	pool.pool.Close()
}

type Transaction struct {
	pool *Database
	tx   pgx.Tx
	ctx  context.Context
}

var DBErrNotFound = errors.New("item not found")
var DBErrInvalidStock = errors.New("invalid stock")
var DBErrInvalidID = errors.New("invalid id")
var DBErrConflict = errors.New("conflicting request")
var DBErrAborted = errors.New("reservation already aborted")
var DBErrCommitted = errors.New("reservation already committed")

func isInvalidUUID(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "22P02"
}

func isCheckViolation(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "23514"
}

func (db *Database) Begin(ctx context.Context) (*Transaction, error) {
	tx, err := db.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}

	return &Transaction{
		pool: db,
		tx:   tx,
		ctx:  ctx,
	}, nil
}

func (tx *Transaction) Commit() error {
	return tx.tx.Commit(tx.ctx)
}

// Abort is a no-op after Commit.
func (tx *Transaction) Abort() error {
	err := tx.tx.Rollback(tx.ctx)
	if errors.Is(err, pgx.ErrTxClosed) {
		return nil
	}
	return err
}

func (tx *Transaction) NewProduct(params NewProduct) (Product, error) {
	const query = `
		INSERT INTO products (name, description, stock)
		VALUES ($1, $2, $3)
		RETURNING id, name, description, stock
	`

	product := Product{}
	err := tx.tx.QueryRow(
		tx.ctx,
		query,
		params.Name,
		params.Description,
		params.Stock,
	).Scan(
		&product.id,
		&product.name,
		&product.description,
		&product.stock,
	)

	if err != nil {
		return Product{}, err
	}

	return product, nil
}

func (tx *Transaction) GetProduct(id string) (Product, error) {
	const query = `
		SELECT id, name, description, stock
		FROM products
		WHERE id = $1
	`

	product := Product{}
	err := tx.tx.
		QueryRow(tx.ctx, query, id).
		Scan(
			&product.id,
			&product.name,
			&product.description,
			&product.stock,
		)

	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) || isInvalidUUID(err) {
			return Product{}, DBErrNotFound
		} else {
			return Product{}, err
		}
	}

	return product, nil
}

func (tx *Transaction) MutateProductStock(id string, delta int) (Product, error) {
	const query = `
		UPDATE products
		SET stock = stock + $1
		WHERE id = $2
		RETURNING id, name, description, stock
	`

	product := Product{}
	err := tx.tx.
		QueryRow(tx.ctx, query, delta, id).
		Scan(
			&product.id,
			&product.name,
			&product.description,
			&product.stock,
		)

	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) || isInvalidUUID(err) {
			return Product{}, DBErrNotFound
		} else if isCheckViolation(err) {
			return Product{}, DBErrInvalidStock
		} else {
			return Product{}, err
		}
	}

	// Safe without extra locking: the UPDATE holds the product row lock.
	const reservedQuery = `
		SELECT COALESCE(SUM(quantity), 0)
		FROM reservations
		WHERE product_id = $1 AND status = 'reserved'
	`

	var reserved int
	err = tx.tx.QueryRow(tx.ctx, reservedQuery, id).Scan(&reserved)
	if err != nil {
		return Product{}, err
	}

	if product.stock < reserved {
		return Product{}, DBErrInvalidStock
	}

	return product, nil
}

// lockProduct serializes reservation operations per product.
func (tx *Transaction) lockProduct(productId string) error {
	const query = `
		SELECT 1
		FROM products
		WHERE id = $1
		FOR UPDATE
	`

	var exists int
	err := tx.tx.QueryRow(tx.ctx, query, productId).Scan(&exists)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) || isInvalidUUID(err) {
			return DBErrNotFound
		}
		return err
	}

	return nil
}

func (tx *Transaction) ReserveProduct(productId string, orderId string, quantity int) (Reservation, error) {
	if err := tx.lockProduct(productId); err != nil {
		return Reservation{}, err
	}

	// Retried requests find their existing reservation.
	const existingQuery = `
		SELECT order_id, product_id, quantity, status
		FROM reservations
		WHERE order_id = $1 AND product_id = $2
	`

	var existing Reservation
	var status string
	err := tx.tx.
		QueryRow(tx.ctx, existingQuery, orderId, productId).
		Scan(&existing.orderId, &existing.productId, &existing.quantity, &status)
	if err == nil {
		if status == "aborted" {
			return Reservation{}, DBErrAborted
		} else if existing.quantity != quantity {
			return Reservation{}, DBErrConflict
		}
		return existing, nil
	} else if isInvalidUUID(err) {
		return Reservation{}, DBErrInvalidID
	} else if !errors.Is(err, pgx.ErrNoRows) {
		return Reservation{}, err
	}

	const query = `
		INSERT INTO reservations (order_id, product_id, quantity)
		SELECT $1::uuid, $2::uuid, $3::int
		FROM products p
		WHERE p.id = $2::uuid
		  AND p.stock >= $3::int + COALESCE(
			(SELECT SUM(r.quantity) FROM reservations r
			 WHERE r.product_id = $2::uuid AND r.status = 'reserved'),
			0
		  )
		RETURNING order_id, product_id, quantity
	`

	var reservation Reservation
	err = tx.tx.
		QueryRow(tx.ctx, query, orderId, productId, quantity).
		Scan(
			&reservation.orderId,
			&reservation.productId,
			&reservation.quantity,
		)

	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Reservation{}, DBErrInvalidStock
		}
		return Reservation{}, err
	}

	return reservation, nil
}

func (tx *Transaction) CommitReservation(productId string, orderId string) (Product, error) {
	if err := tx.lockProduct(productId); err != nil {
		return Product{}, err
	}

	const reservationQuery = `
		SELECT quantity, status
		FROM reservations
		WHERE order_id = $1 AND product_id = $2
	`

	var quantity int
	var status string
	err := tx.tx.
		QueryRow(tx.ctx, reservationQuery, orderId, productId).
		Scan(&quantity, &status)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) || isInvalidUUID(err) {
			return Product{}, DBErrNotFound
		}
		return Product{}, err
	}

	switch status {
	case "aborted":
		return Product{}, DBErrAborted
	case "committed":
		return tx.GetProduct(productId)
	}

	const markQuery = `
		UPDATE reservations
		SET status = 'committed'
		WHERE order_id = $1 AND product_id = $2
	`

	if _, err := tx.tx.Exec(tx.ctx, markQuery, orderId, productId); err != nil {
		return Product{}, err
	}

	const productsQuery = `
		UPDATE products
		SET stock = stock - $1
		WHERE id = $2
		RETURNING id, name, description, stock
	`

	product := Product{}
	err = tx.tx.
		QueryRow(tx.ctx, productsQuery, quantity, productId).
		Scan(
			&product.id,
			&product.name,
			&product.description,
			&product.stock,
		)
	if err != nil {
		if isCheckViolation(err) {
			return Product{}, DBErrInvalidStock
		}
		return Product{}, err
	}

	return product, nil
}

func (tx *Transaction) AbortReservation(productId string, orderId string) error {
	if err := tx.lockProduct(productId); err != nil {
		return err
	}

	// The tombstone stops a delayed reserve from taking stock later.
	const query = `
		INSERT INTO reservations (order_id, product_id, quantity, status)
		VALUES ($1, $2, 0, 'aborted')
		ON CONFLICT (order_id, product_id) DO UPDATE
		SET status = 'aborted'
		WHERE reservations.status <> 'committed'
		RETURNING status
	`

	var status string
	err := tx.tx.QueryRow(tx.ctx, query, orderId, productId).Scan(&status)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return DBErrCommitted
		} else if isInvalidUUID(err) {
			return DBErrNotFound
		}
		return err
	}

	return nil
}

func (tx *Transaction) GetDuplicate(key string) (string, error) {
	const query = `
		SELECT ref
		FROM dedup
		WHERE key = $1
	`

	var duplicateRef string
	err := tx.tx.QueryRow(tx.ctx, query, key).Scan(&duplicateRef)

	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return "", nil
		} else if isInvalidUUID(err) {
			return "", DBErrInvalidID
		} else {
			return "", err
		}
	}

	return duplicateRef, nil
}

func (tx *Transaction) Deduplicate(key string, ref string) error {
	const insertQuery = `
		INSERT INTO dedup (key, ref) VALUES ($1, $2)
	`

	_, err := tx.tx.Exec(tx.ctx, insertQuery, key, ref)
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" {
			return DBErrConflict
		} else if isInvalidUUID(err) {
			return DBErrInvalidID
		}
		return err
	}

	return nil
}
