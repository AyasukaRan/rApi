-- Optional PostgreSQL indexes for the home dashboard. Run with psql,
-- outside a transaction, one table at a time while the gateway stays online.
\set ON_ERROR_STOP on
SET lock_timeout = '90s';
SET statement_timeout = '45min';
SET maintenance_work_mem = '96MB';
SELECT set_config(name, '0', false) FROM pg_settings
  WHERE name = 'max_parallel_maintenance_workers';

-- Match the test-log exclusion in applyLogSourceFilter exactly. The
-- partial predicate avoids storing unbounded token names and log content.
-- User history uses the date and ID order even when multiple types match.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_rapi_usage_owner_time
  ON public.logs (user_id, created_at, id, type, quota)
  WHERE NOT (COALESCE(type, 0) = 8 OR (COALESCE(type, 0) = 2
    AND COALESCE(token_id, 0) = 0 AND COALESCE(token_name, '') = '模型测试'
    AND COALESCE(content, '') = '模型测试'));

-- Recorded channel usage includes refunds. Keep both token columns so
-- complete periods can be summed without fetching log bodies.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_rapi_usage_channel_time
  ON public.logs (channel_id, created_at, type, quota, prompt_tokens, completion_tokens)
  WHERE type IN (2, 6)
    AND NOT (COALESCE(type, 0) = 8 OR (COALESCE(type, 0) = 2
      AND COALESCE(token_id, 0) = 0 AND COALESCE(token_name, '') = '模型测试'
      AND COALESCE(content, '') = '模型测试'));

DO $$
BEGIN
  IF (SELECT count(*) FROM pg_index
      WHERE indrelid = 'public.logs'::regclass AND indisvalid AND indisready
        AND indexrelid IN ('public.idx_rapi_usage_owner_time'::regclass,
                           'public.idx_rapi_usage_channel_time'::regclass)) <> 2 THEN
    RAISE EXCEPTION 'Incomplete logs indexes';
  END IF;
END
$$;
