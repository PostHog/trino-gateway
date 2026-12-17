SET lock_timeout = '2s';

-- A failed concurrent build can leave an invalid index, so replace it on retry.
DROP INDEX CONCURRENTLY IF EXISTS transaction_binding_open_idx;
CREATE INDEX CONCURRENTLY IF NOT EXISTS transaction_binding_open_idx
    ON transaction_binding(incarnation) WHERE state = 'OPEN';

RESET lock_timeout;
