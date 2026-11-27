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
	tx.tx.Commit(tx.ctx)
	return nil
}

func (tx *Transaction) Abort() error {
	tx.tx.Rollback(tx.ctx)
	return nil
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

	if product.stock < 0 {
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

	const query = `
		INSERT INTO reservations (order_id, product_id, quantity)
		SELECT $1, $2, $3
		FROM products p
		WHERE p.id = $2
		  AND p.stock >= $3 + COALESCE(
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

	tag, err := tx.tx.Exec(tx.ctx, query, productId, orderId)
	if err != nil {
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
		return err
	}

	return nil
}
