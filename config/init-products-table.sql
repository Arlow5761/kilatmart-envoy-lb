CREATE TABLE products (
    id UUID DEFAULT uuidv7() PRIMARY KEY,
    name TEXT,
    description TEXT,
    stock INT NOT NULL
);

CREATE TABLE reservations {
    order_id TEXT NOT NULL,
    product_id TEXT NOT NULL REFERENCES products (id) ON DELETE CASCADE,
    quantity INT NOT NULL,
    PRIMARY KEY (order_id, product_id)
}

CREATE TABLE dedup (
    key UUID PRIMARY KEY,
    ref UUID NULLABLE
);
