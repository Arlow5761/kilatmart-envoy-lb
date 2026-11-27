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

-- Sample data. IDs are fixed so the seeded orders in init-orders-table.sql
-- can refer to them. Stock is what remains after those orders.
INSERT INTO products (id, name, description, stock) VALUES
    ('019a0000-0000-7000-8000-000000000001', 'Kopi Arabika Gayo 250 g', 'Single-origin ground coffee from Aceh', 38),
    ('019a0000-0000-7000-8000-000000000002', 'Teh Melati 25 sachets', 'Jasmine tea bags', 120),
    ('019a0000-0000-7000-8000-000000000003', 'Sambal Bawang 200 g', 'Garlic chili sauce in a glass jar', 64),
    ('019a0000-0000-7000-8000-000000000004', 'Beras Pandan Wangi 5 kg', 'Fragrant long-grain rice', 25),
    ('019a0000-0000-7000-8000-000000000005', 'Minyak Kelapa 1 L', 'Cold-pressed coconut oil', 40),
    ('019a0000-0000-7000-8000-000000000006', 'Kecap Manis 600 ml', 'Sweet soy sauce', 90),
    ('019a0000-0000-7000-8000-000000000007', 'Keripik Singkong 150 g', 'Spicy cassava chips', 150),
    ('019a0000-0000-7000-8000-000000000008', 'Gula Aren 500 g', 'Palm sugar blocks', 55),
    ('019a0000-0000-7000-8000-000000000009', 'Indomie Goreng 5-pack', 'Fried instant noodles', 200),
    ('019a0000-0000-7000-8000-000000000010', 'Rendang Bumbu 100 g', 'Rendang spice paste', 0);

-- Reservations of the seeded orders, already committed.
INSERT INTO reservations (order_id, product_id, quantity, status) VALUES
    ('019a0001-0000-7000-8000-000000000001', '019a0000-0000-7000-8000-000000000001', 2, 'committed'),
    ('019a0001-0000-7000-8000-000000000002', '019a0000-0000-7000-8000-000000000004', 1, 'committed'),
    ('019a0001-0000-7000-8000-000000000003', '019a0000-0000-7000-8000-000000000009', 3, 'committed'),
    ('019a0001-0000-7000-8000-000000000004', '019a0000-0000-7000-8000-000000000003', 2, 'committed'),
    ('019a0001-0000-7000-8000-000000000005', '019a0000-0000-7000-8000-000000000001', 1, 'committed');
