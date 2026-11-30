-- Seed the endpoint and subscriptions tables from the tracegen trace.
-- Run from the repo root (the \copy paths are relative to where psql runs):
--   psql $env:DATABASE_URL -f scripts/seed.sql
-- Re-running resets test state: it clears endpoints and subscriptions, plus the
-- deliveries and attempts that reference endpoints (Postgres refuses to truncate
-- endpoint while delivery points at it). Events and resources are left alone.

BEGIN;

TRUNCATE subscriptions, attempt, delivery, endpoint;

-- Staging tables match the CSV columns exactly; TEMP means they vanish when the session ends.
CREATE TEMP TABLE stage_endpoints(
    endpoint text, url_path text, profile text,
    profile_name text, owner_merchant text, event_types text
);
CREATE TEMP TABLE stage_subs(merchant_id text, endpoint text, event_types text);

\copy stage_endpoints FROM 'tracegen/traces/A600_B40_C1_D1_E300_F200_N3000/endpoints.csv' WITH (FORMAT csv, HEADER true)
\copy stage_subs FROM 'tracegen/traces/A600_B40_C1_D1_E300_F200_N3000/subscriptions.csv' WITH (FORMAT csv, HEADER true)

-- Trace endpoint number becomes the id; other columns keep their schema defaults.
INSERT INTO endpoint(id, urlstring)
    SELECT endpoint, 'http://127.0.0.1:8080' || url_path FROM stage_endpoints;

-- One CSV row lists several event types joined by '|'; split them into one row each.
INSERT INTO subscriptions(merchantid, eventtype, endpointid)
    SELECT merchant_id, unnest(string_to_array(event_types, '|')), endpoint FROM stage_subs;

COMMIT;
