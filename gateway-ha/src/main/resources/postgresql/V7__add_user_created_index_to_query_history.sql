-- Built concurrently, unlike upstream, so that a large history table keeps accepting writes from running gateways.
-- A cancelled concurrent build leaves an invalid index behind, so a retry must replace it.
DROP INDEX CONCURRENTLY IF EXISTS query_history_user_created_idx;
CREATE INDEX CONCURRENTLY query_history_user_created_idx ON query_history(user_name, created);
