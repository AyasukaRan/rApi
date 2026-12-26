\set ON_ERROR_STOP on
-- PostgreSQL 15 opt-in maintenance for the independent trace store.
-- This is not an application startup migration. Rerun with the same cut
-- (UTC hour in epoch seconds) if a NOWAIT lock could not be obtained.
SET search_path = pg_catalog,public;
SET lock_timeout = '400ms';
SET max_parallel_maintenance_workers = 0;
SET maintenance_work_mem = '128MB';
SET statement_timeout = '40min';
SELECT current_setting('server_version_num')::integer >= 150000
  AND :cut::bigint > 0 AND :cut::bigint%3600=0 AS supported \gset
\if :supported
\else
  \echo 'invalid cutoff or PostgreSQL older than 15'
  SELECT 1/0;
\endif

CREATE TABLE IF NOT EXISTS public.trace_receipt_pages (
  source_node varchar(64) NOT NULL,
  page_number bigint NOT NULL,
  entries bytea NOT NULL,
  PRIMARY KEY (source_node,page_number),
  CONSTRAINT complete_receipt_page CHECK (length(entries) = 3072)
);
CREATE OR REPLACE VIEW public.rapi_retirable_trace_receipts AS
  SELECT source_node,kind,source_id,payload_hash,target_id,created_at
  FROM public.satellite_log_receipts
  WHERE kind='trace' AND target_id>0 AND created_at>0 WITH LOCAL CHECK OPTION;
REVOKE ALL ON public.rapi_retirable_trace_receipts, public.trace_receipt_pages FROM PUBLIC;
GRANT SELECT, DELETE, UPDATE(target_id) ON public.rapi_retirable_trace_receipts TO rapi_trace_retire;
GRANT SELECT, INSERT, UPDATE(entries) ON public.trace_receipt_pages TO rapi_trace_retire;
GRANT SELECT(headers,body_size,truncated,direction) ON public.request_traces TO rapi_trace_retire,rapi_trace_cold_ro;
GRANT UPDATE(headers) ON public.request_traces TO rapi_trace_retire;

-- An active reader can finish against the old name and its original OID.
-- No row is copied or replayed during this handoff.
SELECT relkind = 'r' AS ordinary FROM pg_class
  WHERE oid='public.request_trace_payload_chunks'::regclass \gset
\if :ordinary
  SELECT NOT EXISTS(SELECT 1 FROM public.request_trace_payload_chunks WHERE bucket>=:cut)
    AND NOT EXISTS(SELECT 1 FROM pg_constraint WHERE confrelid='public.request_trace_payload_chunks'::regclass)
    AND NOT EXISTS(SELECT 1 FROM pg_trigger WHERE tgrelid='public.request_trace_payload_chunks'::regclass AND NOT tgisinternal)
    AS valid_source \gset
  \if :valid_source
  \else
    \echo 'incompatible trace chunk source or cutoff'
    SELECT 1/0;
  \endif
  SELECT NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid='public.request_trace_payload_chunks'::regclass
    AND conname='trace_before_hourly') AS add_bound \gset
  \if :add_bound
    BEGIN;
    LOCK TABLE public.request_trace_payload_chunks IN ACCESS EXCLUSIVE MODE NOWAIT;
    ALTER TABLE public.request_trace_payload_chunks ADD CONSTRAINT trace_before_hourly CHECK (bucket < :cut) NOT VALID;
    COMMIT;
  \endif
  ALTER TABLE public.request_trace_payload_chunks VALIDATE CONSTRAINT trace_before_hourly;
  SELECT EXISTS(SELECT 1 FROM pg_constraint WHERE conname='trace_before_hourly'
    AND conrelid='public.request_trace_payload_chunks'::regclass AND convalidated
    AND regexp_replace(pg_get_expr(conbin,conrelid),'[^0-9]','','g')= :cut::bigint::text) AS correct_bound \gset
  \if :correct_bound
  \else
    \echo 'existing trace boundary does not match cut'
    SELECT 1/0;
  \endif
  BEGIN;
  DO $role$
  BEGIN
    IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname='rapi_trace_partitions') THEN
      CREATE ROLE rapi_trace_partitions NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT;
    END IF;
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname='rapi_trace_partitions' AND (rolsuper OR rolcanlogin OR rolcreaterole OR rolcreatedb OR rolbypassrls)) OR
       EXISTS (SELECT 1 FROM pg_auth_members WHERE member='rapi_trace_partitions'::regrole OR roleid='rapi_trace_partitions'::regrole) THEN
      RAISE EXCEPTION 'partition owner must be a dedicated non-login role';
    END IF;
  END;
  $role$;
  CREATE SCHEMA IF NOT EXISTS rapi_trace_parts AUTHORIZATION rapi_trace_partitions;
  REVOKE ALL ON SCHEMA rapi_trace_parts FROM PUBLIC;
  CREATE TABLE IF NOT EXISTS public.rapi_new_chunks (
    LIKE public.request_trace_payload_chunks INCLUDING DEFAULTS INCLUDING STORAGE,
    PRIMARY KEY(owner,bucket,digest)
  ) PARTITION BY RANGE(bucket);
  CREATE INDEX IF NOT EXISTS rapi_new_bucket_idx ON public.rapi_new_chunks(bucket);
  COMMIT;
  -- Build the future partitions and their indexes away from the live table.
  SELECT format('CREATE TABLE IF NOT EXISTS rapi_trace_parts.%I PARTITION OF public.rapi_new_chunks FOR VALUES FROM (%s) TO (%s)',
    'h'||ts,ts,ts+3600)
    FROM generate_series(:cut::bigint,:cut::bigint+30*3600,3600) ts \gexec
  SELECT format('ALTER TABLE rapi_trace_parts.%I OWNER TO rapi_trace_partitions','h'||ts)
    FROM generate_series(:cut::bigint,:cut::bigint+30*3600,3600) ts \gexec
  BEGIN;
  SET LOCAL statement_timeout='180ms';
  LOCK TABLE public.request_trace_payload_chunks IN ACCESS EXCLUSIVE MODE NOWAIT;
  ALTER TABLE public.request_trace_payload_chunks RENAME TO rapi_chunks_before_hourly;
  ALTER TABLE public.rapi_chunks_before_hourly RENAME CONSTRAINT request_trace_payload_chunks_pkey TO rapi_legacy_chunks_pkey;
  ALTER INDEX public.idx_request_trace_payload_chunks_bucket RENAME TO rapi_legacy_chunks_bucket;
  ALTER TABLE public.rapi_chunks_before_hourly SET SCHEMA rapi_trace_parts;
  ALTER TABLE rapi_trace_parts.rapi_chunks_before_hourly OWNER TO rapi_trace_partitions;
  ALTER TABLE public.rapi_new_chunks RENAME TO request_trace_payload_chunks;
  ALTER TABLE public.request_trace_payload_chunks RENAME CONSTRAINT rapi_new_chunks_pkey TO request_trace_payload_chunks_pkey;
  ALTER INDEX public.rapi_new_bucket_idx RENAME TO idx_request_trace_payload_chunks_bucket;
  ALTER TABLE public.request_trace_payload_chunks ATTACH PARTITION rapi_trace_parts.rapi_chunks_before_hourly
    FOR VALUES FROM (MINVALUE) TO (:cut);
  CREATE TABLE rapi_trace_parts.late PARTITION OF public.request_trace_payload_chunks DEFAULT;
  ALTER TABLE rapi_trace_parts.late OWNER TO rapi_trace_partitions;
  ALTER TABLE public.request_trace_payload_chunks OWNER TO rapi_trace_partitions;
  GRANT SELECT,INSERT,UPDATE,DELETE ON public.request_trace_payload_chunks TO CURRENT_USER;
  GRANT SELECT(owner,bucket,digest,size,data) ON public.request_trace_payload_chunks TO rapi_trace_cold_ro,rapi_trace_retire;
  GRANT DELETE ON public.request_trace_payload_chunks TO rapi_trace_retire;
  COMMIT;
\endif

-- One bounded DDL operation per call. No caller-supplied object names.
-- A busy table, unverified source rows or unexpected schema prevent removal.
BEGIN;
SET LOCAL search_path=pg_catalog;
REVOKE ALL ON SCHEMA rapi_trace_parts FROM PUBLIC;
GRANT USAGE ON SCHEMA rapi_trace_parts TO rapi_trace_retire;
CREATE OR REPLACE FUNCTION rapi_trace_parts.maintain()
RETURNS integer LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog,pg_temp SET lock_timeout = '40ms' SET enable_seqscan = off
-- After the last DELETE, a zero-row estimate can make a bitmap scan of
-- the whole composite primary key plus a sort look cheaper than reading
-- the narrow bucket index. Keep both emptiness probes inside the worker's
-- deadline, even when the old heap has not yet shrunk. Scope the planner
-- settings to this function, including any high-cost fallback plans.
SET enable_sort = off SET jit = off
AS $func$
DECLARE
    base bigint := (extract(epoch FROM clock_timestamp())::bigint/3600)*3600;
    boundary bigint;
    child text;
    populated boolean;
    part record;
    parent_busy boolean := false;
    parent oid := 'public.request_trace_payload_chunks'::regclass;
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_class WHERE oid=parent AND relkind='p'
      AND relowner='rapi_trace_partitions'::regrole) THEN
      RAISE EXCEPTION 'invalid archive parent';
    END IF;
    -- A stale snapshot cannot prove emptiness even after taking a lock.
    IF current_setting('transaction_isolation') <> 'read committed' THEN
      RETURN 0;
    END IF;
    -- ATTACH an empty table instead of CREATE ... PARTITION OF. The weaker
    -- parent lock is compatible with reads and writes on existing hours.
    -- The default still receives late rows and is never moved or emptied.
    FOR i IN 1..24 LOOP
      boundary:=base+i*3600;
      child:='h'||boundary;
      IF to_regclass('rapi_trace_parts.'||child) IS NOT NULL THEN CONTINUE; END IF;
      BEGIN
        LOCK TABLE ONLY public.request_trace_payload_chunks IN SHARE UPDATE EXCLUSIVE MODE NOWAIT;
        LOCK TABLE ONLY rapi_trace_parts.late IN ACCESS EXCLUSIVE MODE NOWAIT;
        IF EXISTS(SELECT 1 FROM ONLY rapi_trace_parts.late WHERE bucket>=boundary AND bucket<boundary+3600) THEN
          CONTINUE;
        END IF;
        EXECUTE format('CREATE TABLE rapi_trace_parts.%I (LIKE public.request_trace_payload_chunks INCLUDING DEFAULTS INCLUDING STORAGE)',child);
        EXECUTE format('ALTER TABLE public.request_trace_payload_chunks ATTACH PARTITION rapi_trace_parts.%I FOR VALUES FROM (%s) TO (%s)',child,boundary,boundary+3600);
        RETURN 1;
      EXCEPTION WHEN lock_not_available OR duplicate_table THEN
        EXIT; -- A busy default must not starve cleanup of unrelated hours.
      END;
    END LOOP;
    FOR part IN
      SELECT c.oid,c.relname FROM pg_class c JOIN pg_inherits a ON c.oid=a.inhrelid
        WHERE a.inhparent=parent AND c.relnamespace='rapi_trace_parts'::regnamespace
          AND c.relowner='rapi_trace_partitions'::regrole AND c.relkind='r'
          AND c.relispartition AND NOT c.relrowsecurity AND NOT c.relhastriggers
          AND (c.relname='rapi_chunks_before_hourly' OR
               CASE WHEN c.relname ~ '^h[0-9]{10}$' THEN substring(c.relname FROM 2)::bigint<=base-7200 ELSE false END)
        ORDER BY c.relname
    LOOP
      -- A live writer can continue to use the parent. Check for *any* row,
      -- including a late delivery, before and after locking this child.
      child:=part.relname;
      BEGIN
        IF parent_busy AND pg_total_relation_size(part.oid) < 1048576 THEN CONTINUE; END IF;
        EXECUTE format('SELECT true FROM ONLY rapi_trace_parts.%I ORDER BY bucket LIMIT 1',child) INTO populated;
        IF populated THEN CONTINUE; END IF;
        EXECUTE format('LOCK TABLE ONLY rapi_trace_parts.%I IN ACCESS EXCLUSIVE MODE NOWAIT',child);
        IF NOT EXISTS (SELECT FROM pg_inherits WHERE inhparent=parent AND inhrelid=part.oid
                       AND inhrelid=to_regclass('rapi_trace_parts.'||child)) THEN RETURN 0; END IF;
        EXECUTE format('SELECT true FROM ONLY rapi_trace_parts.%I ORDER BY bucket LIMIT 1',child) INTO populated;
        IF populated THEN RETURN 0; END IF;
        BEGIN
          LOCK TABLE ONLY public.request_trace_payload_chunks IN ACCESS EXCLUSIVE MODE NOWAIT;
          EXECUTE format('DROP TABLE rapi_trace_parts.%I RESTRICT',child);
          RETURN -1;
        EXCEPTION WHEN lock_not_available THEN
          parent_busy:=true;
          -- Reclaim heap, TOAST and indexes without waiting behind imports.
          -- Leave the empty partition attached until it can be dropped.
          IF pg_total_relation_size(part.oid) >= 1048576 THEN
            EXECUTE format('TRUNCATE TABLE ONLY rapi_trace_parts.%I RESTRICT',child);
            RETURN -2;
          END IF;
        END;
      EXCEPTION WHEN lock_not_available OR undefined_table THEN
        CONTINUE;
      END;
    END LOOP;
    RETURN 0;
EXCEPTION WHEN lock_not_available OR duplicate_table THEN RETURN 0;
END;
$func$;
ALTER FUNCTION rapi_trace_parts.maintain() OWNER TO rapi_trace_partitions;
REVOKE ALL ON FUNCTION rapi_trace_parts.maintain() FROM PUBLIC;
GRANT EXECUTE ON FUNCTION rapi_trace_parts.maintain() TO rapi_trace_retire;
COMMIT;
