-- Optional Cloudflare D1 schema for fast SQL-filtered daily rollups.
CREATE TABLE IF NOT EXISTS daily_volume (
  day TEXT NOT NULL,
  project TEXT NOT NULL,
  chain TEXT NOT NULL,
  token TEXT NOT NULL,
  visibility TEXT NOT NULL DEFAULT 'public',
  inflow_usd REAL NOT NULL,
  outflow_usd REAL NOT NULL,
  internal_usd REAL NOT NULL,
  tx_count INTEGER NOT NULL,
  unique_counterparties INTEGER NOT NULL,
  PRIMARY KEY (day, project, chain, token)
);

CREATE INDEX IF NOT EXISTS idx_daily_visibility_project_day
  ON daily_volume (visibility, project, day);
