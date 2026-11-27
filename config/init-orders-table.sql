CREATE TYPE order_status AS ENUM ('prepare', 'commit', 'placed', 'aborting', 'aborted');

CREATE TABLE orders (
    id UUID DEFAULT uuidv7() PRIMARY KEY,
    status order_status NOT NULL DEFAULT 'prepare',
    product_id UUID NOT NULL,
    product_name TEXT,
    quantity INT NOT NULL CHECK (quantity > 0),
    abort_reason TEXT,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX orders_unresolved ON orders (updated_at)
    WHERE status IN ('prepare', 'commit', 'aborting');

CREATE TABLE dedup (
    key UUID PRIMARY KEY,
    ref UUID NOT NULL
);

-- Sample data: placed orders for products seeded in init-products-table.sql,
-- with matching committed reservations there.
INSERT INTO orders (id, status, product_id, product_name, quantity) VALUES
    ('019a0001-0000-7000-8000-000000000001', 'placed', '019a0000-0000-7000-8000-000000000001', 'Kopi Arabika Gayo 250 g', 2),
    ('019a0001-0000-7000-8000-000000000002', 'placed', '019a0000-0000-7000-8000-000000000004', 'Beras Pandan Wangi 5 kg', 1),
    ('019a0001-0000-7000-8000-000000000003', 'placed', '019a0000-0000-7000-8000-000000000009', 'Indomie Goreng 5-pack', 3),
    ('019a0001-0000-7000-8000-000000000004', 'placed', '019a0000-0000-7000-8000-000000000003', 'Sambal Bawang 200 g', 2),
    ('019a0001-0000-7000-8000-000000000005', 'placed', '019a0000-0000-7000-8000-000000000001', 'Kopi Arabika Gayo 250 g', 1);
