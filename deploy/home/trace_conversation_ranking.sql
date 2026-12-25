-- Optional PostgreSQL indexes for the home dashboard. Run with psql,
-- outside a transaction, one table at a time while the gateway stays online.
\set ON_ERROR_STOP on
SET lock_timeout = '90s';
SET statement_timeout = '45min';
SET maintenance_work_mem = '96MB';
SELECT set_config(name, '0', false) FROM pg_settings
  WHERE name = 'max_parallel_maintenance_workers';

-- Share the legacy wire-format test between the two lookup indexes.
SELECT $predicate$(conversation_key <> '' OR format IN ('claude', 'openai_responses')
      OR (format = 'openai' AND (url LIKE '%/chat/completions' OR url LIKE '%/chat/completions?%')
          AND url NOT LIKE '%?%/chat/completions%')
      OR (format = 'gemini' AND (url LIKE '%:generateContent' OR url LIKE '%:generateContent?%')
          AND url NOT LIKE '%?%:generateContent%')
      OR (format = 'gemini' AND (url LIKE '%:streamGenerateContent' OR url LIKE '%:streamGenerateContent?%')
          AND url NOT LIKE '%?%:streamGenerateContent%'))$predicate$ AS is_chat \gset

-- Standalone turns have rank 1. Their stable tie-break is the bytewise
-- trace ID, unlike the locale used by the general (trace_id, seq) index.
-- Keep the partial predicate in sync with ConversationTraceQuery so old
-- unlabelled chat requests remain searchable without indexing other legs.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_trace_single_rank
  ON public.request_traces (trace_id COLLATE "C", created_at, conversation_user_id,
                            conversation_model, conversation_client, conversation_greeting)
  WHERE direction = 'client_request'
    AND (conversation_key = trace_id OR conversation_key IS NULL OR conversation_key = '')
    AND :is_chat;

-- Missing clients and the backfill share this small set. Exclude tool
-- traffic, which can legitimately retain a NULL client forever.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_trace_missing_chat_client
  ON public.request_traces (trace_id COLLATE "C", created_at)
  WHERE direction = 'client_request'
    AND COALESCE(conversation_client, '') = ''
    AND :is_chat;

-- A missing or rare model must not walk the full time index. Keep this
-- narrow: only the first bounded page needs labels from the heap.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_trace_chat_model_time
  ON public.request_traces (conversation_model, created_at, trace_id COLLATE "C")
  WHERE direction = 'client_request' AND conversation_model <> '';

-- Matching a client or a model must retain all turns of the conversation.
-- Keep the labels needed for that aggregate next to each thread's turn IDs.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_trace_thread_match
  ON public.request_traces (conversation_key, created_at, trace_id, conversation_user_id,
                            conversation_model, conversation_client, conversation_greeting)
  WHERE direction = 'client_request' AND conversation_key <> '' AND conversation_key <> trace_id;

\unset is_chat

DO $$
BEGIN
  IF (SELECT count(*) FROM pg_index
      WHERE indrelid = 'public.request_traces'::regclass AND indisvalid AND indisready
        AND indexrelid IN ('public.idx_trace_single_rank'::regclass,
                           'public.idx_trace_missing_chat_client'::regclass,
                           'public.idx_trace_chat_model_time'::regclass,
                           'public.idx_trace_thread_match'::regclass)) <> 4 THEN
    RAISE EXCEPTION 'Incomplete request_traces indexes';
  END IF;
END
$$;
