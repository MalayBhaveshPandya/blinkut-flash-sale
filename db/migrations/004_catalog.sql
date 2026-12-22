CREATE TABLE IF NOT EXISTS catalog_stock_view (
    store_id TEXT NOT NULL,
    product_id TEXT NOT NULL,
    available_qty INT NOT NULL,
    version INT NOT NULL,
    last_event_id BIGINT,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (store_id, product_id)
);
