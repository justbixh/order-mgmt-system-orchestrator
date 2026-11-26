-- State of each order's saga, owned by the orchestrator in the Order Service.
-- Unlike a choreography (where the flow only exists as the sum of events), the orchestrator keeps
-- "where is this order in the flow?" in one row, so it can be read, debugged and resumed.
CREATE TABLE order_saga (
    order_id   UUID         PRIMARY KEY REFERENCES orders (id),
    state      VARCHAR(30)  NOT NULL,
    created_at TIMESTAMPTZ  NOT NULL,
    updated_at TIMESTAMPTZ  NOT NULL,
    version    BIGINT       NOT NULL
);
