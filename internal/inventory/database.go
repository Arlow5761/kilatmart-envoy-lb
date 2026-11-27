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

func isInvalidUUID(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "22P02"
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

// Abort rolls back the transaction. It is safe to call after Commit, in which
// case it does nothing.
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
		} else {
			return Product{}, err
		}
	}

	// The UPDATE above holds the row lock on the product, and reservations
	// also take that lock, so this sum cannot change under us.
	const reservedQuery = `
		SELECT COALESCE(SUM(quantity), 0)
		FROM reservations
		WHERE product_id = $1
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

func (tx *Transaction) ReserveProduct(productId string, orderId string, quantity int) (Reservation, error) {
	const lockQuery = `
		SELECT 1
		FROM products
		WHERE id = $1
		FOR UPDATE
	`

	var exists int
	err := tx.tx.QueryRow(tx.ctx, lockQuery, productId).Scan(&exists)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) || isInvalidUUID(err) {
			return Reservation{}, DBErrNotFound
		}
		return Reservation{}, err
	}

	// A reservation for this order/product pair may already exist (e.g. a
	// retried request). Inserting again would violate the primary key and
	// poison the transaction, so check first; the product row lock above
	// serializes concurrent reservations for this product.
	const existingQuery = `
		SELECT order_id, product_id, quantity
		FROM reservations
		WHERE order_id = $1 AND product_id = $2
	`

	var existing Reservation
	err = tx.tx.
		QueryRow(tx.ctx, existingQuery, orderId, productId).
		Scan(&existing.orderId, &existing.productId, &existing.quantity)
	if err == nil {
		if existing.quantity != quantity {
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
			(SELECT SUM(r.quantity) FROM reservations r WHERE r.product_id = $2),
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
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23503" {
			return Reservation{}, DBErrNotFound
		} else if errors.Is(err, pgx.ErrNoRows) {
			return Reservation{}, DBErrInvalidStock
		} else {
			return Reservation{}, err
		}
	}

	return reservation, nil
}

func (tx *Transaction) CommitReservation(productId string, orderId string) (Product, error) {
	const reservationsQuery = `
		DELETE FROM reservations
		WHERE order_id = $1 AND product_id = $2
		RETURNING quantity
	`

	var quantity int
	err := tx.tx.
		QueryRow(tx.ctx, reservationsQuery, orderId, productId).
		Scan(&quantity)

	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) || isInvalidUUID(err) {
			return Product{}, DBErrNotFound
		} else {
			return Product{}, err
		}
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
		if errors.Is(err, pgx.ErrNoRows) || isInvalidUUID(err) {
			return Product{}, DBErrNotFound
		} else {
			return Product{}, err
		}
	}

	if product.stock < 0 {
		return Product{}, DBErrInvalidStock
	}

	return product, nil
}

func (tx *Transaction) AbortReservation(productId string, orderId string) error {
	const query = `
		DELETE FROM reservations
		WHERE order_id = $1 AND product_id = $2
	`

	tag, err := tx.tx.Exec(tx.ctx, query, orderId, productId)
	if err != nil {
		if isInvalidUUID(err) {
			return DBErrNotFound
		}
		return err
	}

	if tag.RowsAffected() < 1 {
		return DBErrNotFound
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
			// A concurrent request with the same dedup key won the race.
			return DBErrConflict
		} else if isInvalidUUID(err) {
			return DBErrInvalidID
		}
		return err
	}

	return nil
}
