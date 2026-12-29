-- Group roles. Login roles are created by the operator and made members of these.
DO $$
BEGIN
  IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'vectordb_app') THEN
    CREATE ROLE vectordb_app NOLOGIN;
  END IF;
  IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'vectordb_worker') THEN
    CREATE ROLE vectordb_worker NOLOGIN;
  END IF;
END $$;

CREATE TABLE tenants (
  id                  uuid PRIMARY KEY,
  name                text NOT NULL CHECK (length(name) BETWEEN 1 AND 200),
  status              text NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'suspended')),
  auth_org_id         text NOT NULL UNIQUE,
  max_vectors         bigint NOT NULL DEFAULT 20000000 CHECK (max_vectors >= 0),
  max_collections     integer NOT NULL DEFAULT 20 CHECK (max_collections >= 0),
  requests_per_second integer NOT NULL DEFAULT 500 CHECK (requests_per_second > 0),
  max_concurrency     integer NOT NULL DEFAULT 100 CHECK (max_concurrency > 0),
  created_at          timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE api_keys (
  id         uuid PRIMARY KEY,
  tenant_id  uuid NOT NULL REFERENCES tenants (id),
  prefix     text NOT NULL UNIQUE,
  key_hash   bytea NOT NULL,
  scopes     text[] NOT NULL,
  expires_at timestamptz,
  revoked_at timestamptz,
  created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX api_keys_tenant ON api_keys (tenant_id, id);

CREATE TABLE collections (
  id              uuid PRIMARY KEY,
  tenant_id       uuid NOT NULL REFERENCES tenants (id),
  name            text NOT NULL,
  dimensions      integer NOT NULL CHECK (dimensions BETWEEN 1 AND 4096),
  metric          text NOT NULL CHECK (metric IN ('cosine', 'dot', 'l2')),
  model_name      text NOT NULL,
  model_version   text NOT NULL,
  shards          integer NOT NULL CHECK (shards BETWEEN 1 AND 64),
  replicas        integer NOT NULL CHECK (replicas BETWEEN 1 AND 5),
  ack_policy      text NOT NULL CHECK (ack_policy IN ('quorum', 'primary', 'all')),
  hnsw_m          integer NOT NULL CHECK (hnsw_m BETWEEN 2 AND 128),
  ef_construction integer NOT NULL CHECK (ef_construction BETWEEN 1 AND 2000),
  status          text NOT NULL DEFAULT 'creating' CHECK (status IN ('creating', 'active', 'failed', 'deleting', 'deleted')),
  created_at      timestamptz NOT NULL DEFAULT now(),
  deleted_at      timestamptz
);
-- A name can be used again once the old collection is gone.
CREATE UNIQUE INDEX collections_name ON collections (tenant_id, name) WHERE status <> 'deleted';
CREATE INDEX collections_purge ON collections (deleted_at) WHERE status = 'deleted';

CREATE TABLE collection_fields (
  collection_id uuid NOT NULL REFERENCES collections (id) ON DELETE CASCADE,
  tenant_id     uuid NOT NULL,
  position      integer NOT NULL,
  name          text NOT NULL,
  type          text NOT NULL,
  PRIMARY KEY (collection_id, name)
);

CREATE TABLE operations (
  id          uuid PRIMARY KEY,
  tenant_id   uuid NOT NULL,
  kind        text NOT NULL,
  target      text NOT NULL,
  state       text NOT NULL DEFAULT 'pending' CHECK (state IN ('pending', 'running', 'succeeded', 'failed')),
  step        text NOT NULL DEFAULT '',
  error       text NOT NULL DEFAULT '',
  created_at  timestamptz NOT NULL DEFAULT now(),
  finished_at timestamptz
);
CREATE INDEX operations_tenant ON operations (tenant_id, id);
CREATE INDEX operations_unfinished ON operations (created_at) WHERE finished_at IS NULL;
CREATE INDEX operations_purge ON operations (finished_at) WHERE finished_at IS NOT NULL;

-- One outbox row starts each operation, and both have the same ID.
CREATE TABLE outbox (
  id         uuid PRIMARY KEY,
  tenant_id  uuid NOT NULL,
  topic      text NOT NULL,
  payload    jsonb NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now(),
  sent_at    timestamptz
);
CREATE INDEX outbox_unsent ON outbox (created_at) WHERE sent_at IS NULL;
CREATE INDEX outbox_purge ON outbox (sent_at) WHERE sent_at IS NOT NULL;

CREATE TABLE audit_log (
  id        uuid NOT NULL,
  tenant_id uuid NOT NULL,
  actor     text NOT NULL,
  action    text NOT NULL,
  target    text NOT NULL,
  at        timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (at, id)
) PARTITION BY RANGE (at);
CREATE INDEX audit_log_tenant ON audit_log (tenant_id, id);
-- Catches rows if the worker has not created the month's partition yet.
CREATE TABLE audit_log_default PARTITION OF audit_log DEFAULT;

-- Row-level security: the application sees only the tenant set for its transaction. A missing setting
-- gives NULL, which matches nothing.
CREATE FUNCTION current_tenant() RETURNS uuid LANGUAGE sql STABLE AS
$$ SELECT nullif(current_setting('app.tenant_id', true), '')::uuid $$;

DO $$
DECLARE t text;
BEGIN
  FOREACH t IN ARRAY ARRAY['api_keys', 'collections', 'collection_fields', 'operations', 'outbox', 'audit_log'] LOOP
    EXECUTE format('ALTER TABLE %I ENABLE ROW LEVEL SECURITY', t);
    EXECUTE format('CREATE POLICY tenant_isolation ON %I TO vectordb_app
      USING (tenant_id = current_tenant()) WITH CHECK (tenant_id = current_tenant())', t);
    EXECUTE format('CREATE POLICY worker_access ON %I TO vectordb_worker USING (true) WITH CHECK (true)', t);
  END LOOP;
END $$;
ALTER TABLE tenants ENABLE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON tenants FOR SELECT TO vectordb_app USING (id = current_tenant());
CREATE POLICY worker_access ON tenants TO vectordb_worker USING (true) WITH CHECK (true);

-- The tenant is not known before the key or token is checked. These functions answer only that question.
CREATE FUNCTION find_api_key(key_prefix text)
RETURNS TABLE (id uuid, key_hash bytea, scopes text[], expires_at timestamptz, revoked_at timestamptz,
  tenant_id uuid, tenant_status text, requests_per_second integer, max_concurrency integer)
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = public, pg_temp AS $$
  SELECT k.id, k.key_hash, k.scopes, k.expires_at, k.revoked_at, t.id, t.status, t.requests_per_second, t.max_concurrency
  FROM api_keys k JOIN tenants t ON t.id = k.tenant_id WHERE k.prefix = key_prefix $$;

CREATE FUNCTION find_tenant_by_org(org text)
RETURNS TABLE (tenant_id uuid, tenant_status text, requests_per_second integer, max_concurrency integer)
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = public, pg_temp AS $$
  SELECT t.id, t.status, t.requests_per_second, t.max_concurrency FROM tenants t WHERE t.auth_org_id = org $$;

REVOKE ALL ON FUNCTION find_api_key(text), find_tenant_by_org(text) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION find_api_key(text), find_tenant_by_org(text) TO vectordb_app;

GRANT USAGE ON SCHEMA public TO vectordb_app, vectordb_worker;
GRANT SELECT ON tenants, api_keys, collections, collection_fields, operations TO vectordb_app;
GRANT INSERT ON collections, collection_fields, operations, outbox, audit_log TO vectordb_app;
GRANT UPDATE (status) ON collections TO vectordb_app;
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO vectordb_worker;
GRANT SELECT ON schema_version TO vectordb_app, vectordb_worker;

-- The worker creates and drops audit partitions, which needs the owner's rights.
CREATE FUNCTION rotate_audit_log(today date, keep_days integer) RETURNS void
LANGUAGE plpgsql SECURITY DEFINER SET search_path = public, pg_temp AS $$
DECLARE m date; part record;
BEGIN
  FOR i IN 0..2 LOOP
    m := date_trunc('month', today)::date + make_interval(months => i);
    IF to_regclass(format('audit_log_%s', to_char(m, 'YYYYMM'))) IS NULL
       AND NOT EXISTS (SELECT FROM audit_log_default WHERE at >= m AND at < m + interval '1 month') THEN
      EXECUTE format('CREATE TABLE audit_log_%s PARTITION OF audit_log FOR VALUES FROM (%L) TO (%L)',
        to_char(m, 'YYYYMM'), m, (m + interval '1 month')::date);
    END IF;
  END LOOP;
  FOR part IN SELECT c.relname FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid
    WHERE i.inhparent = 'audit_log'::regclass AND c.relname ~ '^audit_log_\d{6}$' LOOP
    IF to_date(right(part.relname, 6), 'YYYYMM') + interval '1 month' < today - keep_days THEN
      EXECUTE format('DROP TABLE %I', part.relname);
    END IF;
  END LOOP;
  DELETE FROM audit_log_default WHERE at < today - keep_days;
END $$;
REVOKE ALL ON FUNCTION rotate_audit_log(date, integer) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION rotate_audit_log(date, integer) TO vectordb_worker;

---- create above / drop below ----

DROP TABLE audit_log, outbox, operations, collection_fields, collections, api_keys, tenants;
DROP FUNCTION current_tenant(), find_api_key(text), find_tenant_by_org(text), rotate_audit_log(date, integer);
