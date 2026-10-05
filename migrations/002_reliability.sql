-- Domain model. Names follow the blueprint's persistence model; additions are marked (+).

CREATE TABLE data_sources (id uuid PRIMARY KEY, tenant_id uuid NOT NULL REFERENCES tenants, source_type text NOT NULL, name text NOT NULL, config_ciphertext jsonb NOT NULL,
  current_day int NOT NULL DEFAULT 0, UNIQUE (tenant_id, name));                         -- (+) the simulated warehouse's clock, in days
SELECT enable_tenant_rls('data_sources');

CREATE TABLE data_assets (id uuid PRIMARY KEY, source_id uuid NOT NULL REFERENCES data_sources, asset_type text NOT NULL, qualified_name text NOT NULL, owner text, criticality int NOT NULL, metadata jsonb NOT NULL,
  UNIQUE (source_id, qualified_name));
CREATE TABLE asset_columns (id uuid PRIMARY KEY, asset_id uuid NOT NULL REFERENCES data_assets ON DELETE CASCADE, name text NOT NULL, data_type text NOT NULL, nullable boolean NOT NULL, tags text[] NOT NULL,
  UNIQUE (asset_id, name));
CREATE TABLE lineage_edges (id bigserial PRIMARY KEY, src_asset_id uuid NOT NULL REFERENCES data_assets ON DELETE CASCADE, dst_asset_id uuid NOT NULL REFERENCES data_assets ON DELETE CASCADE, edge_type text NOT NULL,
  discovered_at timestamptz NOT NULL, metadata jsonb NOT NULL, UNIQUE (src_asset_id, dst_asset_id));

CREATE TABLE profiles (id uuid PRIMARY KEY, asset_id uuid NOT NULL REFERENCES data_assets ON DELETE CASCADE, observed_at timestamptz NOT NULL, row_count bigint NOT NULL, null_rates jsonb NOT NULL, distinct_counts jsonb NOT NULL,
  distributions jsonb NOT NULL, schema_hash text NOT NULL,
  day int NOT NULL, freshness_lag_min real NOT NULL, metric_value double precision NOT NULL, columns jsonb NOT NULL,     -- (+)
  UNIQUE (asset_id, day));

CREATE TABLE contracts (id uuid PRIMARY KEY, asset_id uuid NOT NULL REFERENCES data_assets ON DELETE CASCADE, contract_type text NOT NULL, definition jsonb NOT NULL, severity text NOT NULL, active boolean NOT NULL DEFAULT true);

CREATE TABLE anomalies (id uuid PRIMARY KEY, asset_id uuid NOT NULL REFERENCES data_assets ON DELETE CASCADE, anomaly_type text NOT NULL, opened_at timestamptz NOT NULL, score numeric NOT NULL, evidence jsonb NOT NULL, status text NOT NULL,
  day int NOT NULL, UNIQUE (asset_id, day));                                             -- (+) one row per asset and day; re-scanning replaces it
CREATE TABLE incidents (id uuid PRIMARY KEY, tenant_id uuid NOT NULL REFERENCES tenants, opened_at timestamptz NOT NULL, severity text NOT NULL, title text NOT NULL, root_cause_asset_id uuid REFERENCES data_assets,
  status text NOT NULL, day int NOT NULL, diagnosis jsonb);                              -- (+)
SELECT enable_tenant_rls('incidents');
CREATE TABLE incident_anomalies (incident_id uuid REFERENCES incidents ON DELETE CASCADE, anomaly_id uuid REFERENCES anomalies ON DELETE CASCADE, PRIMARY KEY (incident_id, anomaly_id));

CREATE TABLE pipeline_runs (id uuid PRIMARY KEY, source_id uuid NOT NULL REFERENCES data_sources, job_name text NOT NULL, started_at timestamptz NOT NULL, ended_at timestamptz, status text NOT NULL, code_version text,
  metadata jsonb NOT NULL, day int NOT NULL);                                            -- (+)
CREATE INDEX pipeline_runs_day ON pipeline_runs (source_id, day);
