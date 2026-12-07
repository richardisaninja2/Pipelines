-- Schema for local development (runs once, when the Postgres volume is first created).
-- Primary keys follow the README's recommendation so duplicates can never be created.

CREATE TABLE IF NOT EXISTS products (
    product     text PRIMARY KEY,
    category    text,
    unit_price  double precision
);

CREATE TABLE IF NOT EXISTS customers (
    customer_id    integer PRIMARY KEY,
    customer_name  text,
    email          text,
    country        text
);

CREATE TABLE IF NOT EXISTS orders (
    order_id      text PRIMARY KEY,
    customer_id   integer,
    order_date    date,
    product       text,
    status        text,
    country       text,
    total_amount  double precision,
    updated_at    timestamp
);
