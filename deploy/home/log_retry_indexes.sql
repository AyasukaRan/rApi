-- Optional PostgreSQL indexes for the model log list. Run with psql,
-- outside a transaction, one table at a time while the gateway stays online.
\set ON_ERROR_STOP on
SET lock_timeout = '90s';
SET statement_timeout = '45min';
SET maintenance_work_mem = '96MB';
SELECT set_config(name, '0', false) FROM pg_settings
  WHERE name = 'max_parallel_maintenance_workers';


-- A small fraction of failed attempts belong to explicit client sessions.
-- Use the first index to identify candidate request IDs. The follow-up
-- still reads every trace for each candidate so duplicates stay ambiguous.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_trace_retry_candidates
  ON public.request_traces (request_id, conversation_user_id)
  WHERE direction = 'client_request' AND substr(conversation_key, 1, 2) = 'c_';

-- Check the full sequence of possible successors, including late completions.
-- Do not index arbitrary URLs or payloads. Only the selected successor
-- requires validation of method, path and complete body identity.
-- The session lookup also guarantees a nonempty key. Keep the explicit
-- test so a lookup by request ID alone won't scan this wider index.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_trace_retry_session
  ON public.request_traces (conversation_key, conversation_user_id, created_at, request_id, trace_id)
  WHERE direction = 'client_request' AND conversation_key <> '' AND substr(conversation_key, 1, 2) = 'c_';

DO $$
BEGIN
  IF (SELECT count(*) FROM pg_index
      WHERE indrelid = 'public.request_traces'::regclass AND indisvalid AND indisready
        AND indexrelid IN ('public.idx_trace_retry_candidates'::regclass,
                           'public.idx_trace_retry_session'::regclass)) <> 2 THEN
    RAISE EXCEPTION 'Incomplete log retry indexes';
  END IF;
END
$$;
