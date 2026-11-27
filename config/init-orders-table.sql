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
