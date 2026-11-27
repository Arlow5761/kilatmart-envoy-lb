CREATE TYPE reservation_status AS ENUM ('reserved', 'committed', 'aborted');

CREATE TABLE products (
    id UUID DEFAULT uuidv7() PRIMARY KEY,
    name TEXT NOT NULL,
    description TEXT NOT NULL,
    stock INT NOT NULL CHECK (stock >= 0)
);

-- Rows are kept as tombstones so retried/delayed requests stay idempotent.
CREATE TABLE reservations (
    order_id UUID NOT NULL,
    product_id UUID NOT NULL REFERENCES products (id) ON DELETE CASCADE,
    quantity INT NOT NULL,
    status reservation_status NOT NULL DEFAULT 'reserved',
    PRIMARY KEY (order_id, product_id)
);

CREATE TABLE dedup (
    key UUID PRIMARY KEY,
    ref UUID
);
