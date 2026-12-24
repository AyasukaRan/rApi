-- Optional PostgreSQL access paths for the admin conversation browser.
-- Run with psql outside a transaction. Ordinary inserts and reads stay online.
\set ON_ERROR_STOP on
-- A concurrent build waits for old archive readers without blocking DML.
SET lock_timeout = '2min';
SET statement_timeout = '50min';
SET maintenance_work_mem = '96MB';
SELECT set_config(name, '0', false) FROM pg_settings
  WHERE name = 'max_parallel_maintenance_workers';

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_trace_conversation_clients
  ON public.request_traces (direction, conversation_client)
  WHERE conversation_client > '';

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_trace_conversation_threads
  ON public.request_traces (direction, conversation_key, created_at, trace_id, conversation_user_id)
  WHERE conversation_key <> '' AND conversation_key <> trace_id;

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_trace_conversation_user_time
  ON public.request_traces (conversation_user_id, created_at)
  WHERE direction = 'client_request' AND conversation_user_id > 0;

-- Graph resolution needs both ends of the link, even for older siblings.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_trace_conversation_edges
  ON public.request_traces (direction, conversation_user_id, conversation_key, conversation_parent_key, created_at)
  WHERE conversation_user_id > 0 AND conversation_parent_key > '';

DO $$
BEGIN
  IF (SELECT count(*) FROM pg_index
      WHERE indrelid = 'public.request_traces'::regclass AND indisvalid AND indisready
        AND indexrelid IN ('public.idx_trace_conversation_clients'::regclass,
                           'public.idx_trace_conversation_threads'::regclass,
                           'public.idx_trace_conversation_user_time'::regclass,
                           'public.idx_trace_conversation_edges'::regclass)) <> 4 THEN
    RAISE EXCEPTION 'Conversation indexes are not ready';
  END IF;
END
$$;
