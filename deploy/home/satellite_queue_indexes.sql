-- Optional PostgreSQL indexes for the satellite queues. Run with psql,
-- outside a transaction, one table at a time while the gateway stays online.
\set ON_ERROR_STOP on
SET lock_timeout = '90s';
SET statement_timeout = '45min';
SET maintenance_work_mem = '96MB';
SELECT set_config(name, '0', false) FROM pg_settings
  WHERE name = 'max_parallel_maintenance_workers';

-- These predicates mirror the satellite's background reads. Unfinished
-- rows keep their normal state and stay visible until the writer commits.
-- Run against the primary database.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_rapi_quota_unprojected
  ON public.daily_quota_outboxes (started_at, request_id)
  WHERE local_revision < revision OR local_revision IS NULL;

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_rapi_quota_pending_order
  ON public.daily_quota_outboxes (started_at, request_id)
  WHERE pending = TRUE;

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_rapi_settlement_recovery
  ON public.request_settlements (request_id, state)
  WHERE state = 'pending' OR (state = 'settled' AND log_delivered = FALSE);

DO $$
BEGIN
  IF (SELECT count(*) FROM pg_index
      WHERE indisvalid AND indisready
        AND ((indrelid = 'public.daily_quota_outboxes'::regclass AND indexrelid IN
              ('public.idx_rapi_quota_unprojected'::regclass, 'public.idx_rapi_quota_pending_order'::regclass))
          OR (indrelid = 'public.request_settlements'::regclass AND indexrelid = 'public.idx_rapi_settlement_recovery'::regclass))) <> 3 THEN
    RAISE EXCEPTION 'Incomplete satellite queue indexes';
  END IF;
END
$$;
