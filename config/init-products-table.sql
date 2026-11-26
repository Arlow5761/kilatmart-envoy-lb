CREATE TABLE products (
    id UUID DEFAULT uuidv7() PRIMARY KEY,
    name TEXT,
    description TEXT,
    stock INT NOT NULL
);

CREATE TABLE dedup (
    dedup_key TEXT PRIMARY KEY
);
