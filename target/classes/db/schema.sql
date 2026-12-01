
CREATE TABLE IF NOT EXISTS orders (
    order_id TEXT PRIMARY KEY,
    current_status TEXT NOT NULL
        CHECK (current_status IN (
            'ORDER_CREATED',
            'PAYMENT_COMPLETED',
            'ORDER_SHIPPED'
        )),
    last_sequence BIGINT NOT NULL
        CHECK (last_sequence > 0),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS processed_events (
    event_id TEXT PRIMARY KEY,
    order_id TEXT NOT NULL,
    event_type TEXT NOT NULL,
    event_sequence BIGINT NOT NULL
        CHECK (event_sequence > 0),
    processed_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT unique_order_sequence
        UNIQUE (order_id, event_sequence)
);
