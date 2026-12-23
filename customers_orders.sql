-- One schema for the skew experiment: customers and their orders.
-- Every variant generates exactly the same number of customers and orders;
-- only how the orders are shared between customers changes.
CREATE TABLE customers (
    id          BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name        TEXT NOT NULL,
    country     TEXT NOT NULL,
    segment     TEXT NOT NULL,
    created_at  TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE orders (
    id           BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    customer_id  BIGINT NOT NULL REFERENCES customers (id),
    amount       NUMERIC(10, 2) NOT NULL,
    status       TEXT NOT NULL,
    placed_at    TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);
