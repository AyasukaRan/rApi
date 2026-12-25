-- Optional PostgreSQL indexes for the home dashboard. Run with psql,
-- outside a transaction, one table at a time while the gateway stays online.
\set ON_ERROR_STOP on
SET lock_timeout = '90s';
SET statement_timeout = '45min';
SET maintenance_work_mem = '96MB';
SELECT set_config(name, '0', false) FROM pg_settings
  WHERE name = 'max_parallel_maintenance_workers';

-- Use the existing (node_name, ts) index for the third dimension.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_dashboard_observation_models
  ON public.dashboard_observations (model_name) WHERE model_name <> '';
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_dashboard_observation_groups
  ON public.dashboard_observations (use_group) WHERE use_group <> '';

DO $$
BEGIN
  IF (SELECT count(*) FROM pg_index
      WHERE indrelid = 'public.dashboard_observations'::regclass AND indisvalid AND indisready
        AND indexrelid IN ('public.idx_dashboard_observation_models'::regclass,
                           'public.idx_dashboard_observation_groups'::regclass)) <> 2 THEN
    RAISE EXCEPTION 'Incomplete dashboard_observations indexes';
  END IF;
END
$$;
