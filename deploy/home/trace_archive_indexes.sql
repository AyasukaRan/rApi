\set ON_ERROR_STOP on
SET lock_timeout='2s';
SET statement_timeout='50min';
SET maintenance_work_mem='128MB';
SET max_parallel_maintenance_workers=0;
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_trace_archive_pending
  ON public.request_traces(created_at,id)
  WHERE COALESCE(body_encoding,'') NOT IN ('s3_detail_v2','s3_empty_v2') AND (headers<>'' OR body<>'');
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_trace_receipt_pending
  ON public.satellite_log_receipts(created_at,source_node,source_id)
  WHERE kind='trace' AND target_id>0 AND created_at>0;
SELECT count(*)=2 AND bool_and(indisvalid AND indisready) AS ready FROM pg_index
  WHERE indexrelid IN ('public.idx_trace_archive_pending'::regclass,'public.idx_trace_receipt_pending'::regclass) \gset
\if :ready
\else
  \echo 'archive access paths are not valid'
  SELECT 1/0;
\endif
