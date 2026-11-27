CREATE TYPE  order_status AS ENUM ('draft', 'placed');

CREATE TABLE orders (
    id UUID DEFAULT uuidv7() PRIMARY KEY,
    status order_status NOT NULL,
    product_id UUID NOT NULL,
    product_name TEXT,
    quantity INT NOT NULL
);

CREATE TABLE dedup (
    key UUID PRIMARY KEY,
    ref UUID NULLABLE
);
