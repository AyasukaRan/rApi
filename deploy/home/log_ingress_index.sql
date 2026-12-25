-- Optional PostgreSQL indexes for the source map. Run with psql,
-- outside a transaction, one table at a time while the gateway stays online.
\set ON_ERROR_STOP on
SET lock_timeout = '90s';
SET statement_timeout = '45min';
SET maintenance_work_mem = '96MB';
SELECT set_config(name, '0', false) FROM pg_settings
  WHERE name = 'max_parallel_maintenance_workers';

-- Run on the log database, which can be separate from the primary.
-- A non-NULL empty host has already been processed.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_rapi_log_ingress_backlog
  ON public.logs (created_at DESC, id DESC, request_id DESC)
  WHERE ingress_host IS NULL;

DO $$
BEGIN
  IF (SELECT count(*) FROM pg_index
      WHERE indrelid = 'public.logs'::regclass AND indisvalid AND indisready
        AND indexrelid IN ('public.idx_rapi_log_ingress_backlog'::regclass)) <> 1 THEN
    RAISE EXCEPTION 'Incomplete logs indexes';
  END IF;
END
$$;
