CREATE TABLE orders (
    order_id UUID DEFAULT uuidv7() PRIMARY KEY,
    product_id UUID NOT NULL,
    product_name TEXT,
    quantity INT NOT NULL
);

CREATE TABLE dedup (
    dedup_key TEXT PRIMARY KEY
);
