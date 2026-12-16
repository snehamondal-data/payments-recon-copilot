-- Unity Catalog setup for one client on Databricks (Slice 12). Rendered per client, with its catalog and its two
-- service principals' application IDs, by:  python -m recon.tenancy databricks-sql <client>
-- Run once in the SQL editor as the workspace admin. Safe to re-run: IF NOT EXISTS, and GRANT/REVOKE are idempotent.
-- Not SQL: in SQL Warehouses -> your warehouse -> Permissions, give both service principals "Can use".

-- 1. The client's own catalog. Nothing else in the workspace is touched.
CREATE CATALOG IF NOT EXISTS {{CATALOG}};
-- New catalogs give all account users BROWSE (table names, no data). Off, so other clients can't even see it.
REVOKE BROWSE ON CATALOG {{CATALOG}} FROM `account users`;

-- 2. Schemas: the same layout as DuckDB and Snowflake, plus the landing volume the client's exports arrive in.
CREATE SCHEMA IF NOT EXISTS {{CATALOG}}.landing;
CREATE SCHEMA IF NOT EXISTS {{CATALOG}}.raw;
CREATE SCHEMA IF NOT EXISTS {{CATALOG}}.ref;
CREATE SCHEMA IF NOT EXISTS {{CATALOG}}.staging;
CREATE SCHEMA IF NOT EXISTS {{CATALOG}}.intermediate;
CREATE SCHEMA IF NOT EXISTS {{CATALOG}}.marts;
CREATE SCHEMA IF NOT EXISTS {{CATALOG}}.copilot;
CREATE VOLUME IF NOT EXISTS {{CATALOG}}.landing.exports;

-- 3. Loader: reads the landing volume, writes raw and ref, builds dbt's staging, intermediate and marts, writes the
--    copilot's audit log. It owns what it creates.
GRANT USE CATALOG ON CATALOG {{CATALOG}} TO `{{LOADER_SP}}`;
GRANT USE SCHEMA ON SCHEMA {{CATALOG}}.landing TO `{{LOADER_SP}}`;
GRANT READ VOLUME, WRITE VOLUME ON VOLUME {{CATALOG}}.landing.exports TO `{{LOADER_SP}}`;
GRANT USE SCHEMA, CREATE TABLE, SELECT, MODIFY ON SCHEMA {{CATALOG}}.raw TO `{{LOADER_SP}}`;
GRANT USE SCHEMA, CREATE TABLE, SELECT, MODIFY ON SCHEMA {{CATALOG}}.ref TO `{{LOADER_SP}}`;
GRANT USE SCHEMA, CREATE TABLE, SELECT, MODIFY ON SCHEMA {{CATALOG}}.staging TO `{{LOADER_SP}}`;
GRANT USE SCHEMA, CREATE TABLE, SELECT, MODIFY ON SCHEMA {{CATALOG}}.intermediate TO `{{LOADER_SP}}`;
GRANT USE SCHEMA, CREATE TABLE, SELECT, MODIFY ON SCHEMA {{CATALOG}}.marts TO `{{LOADER_SP}}`;
GRANT USE SCHEMA, CREATE TABLE, SELECT, MODIFY ON SCHEMA {{CATALOG}}.copilot TO `{{LOADER_SP}}`;

-- 4. Agent: SELECT only, on raw, ref and marts. Nothing on landing, staging, intermediate or copilot (its own audit
--    log), no MODIFY, no CREATE. Schema-level SELECT also covers the tables the loader and dbt create later.
GRANT USE CATALOG ON CATALOG {{CATALOG}} TO `{{AGENT_SP}}`;
GRANT USE SCHEMA, SELECT ON SCHEMA {{CATALOG}}.raw TO `{{AGENT_SP}}`;
GRANT USE SCHEMA, SELECT ON SCHEMA {{CATALOG}}.ref TO `{{AGENT_SP}}`;
GRANT USE SCHEMA, SELECT ON SCHEMA {{CATALOG}}.marts TO `{{AGENT_SP}}`;

-- 5. Check: the agent should hold only USE CATALOG, USE SCHEMA and SELECT.
SHOW GRANTS `{{AGENT_SP}}` ON CATALOG {{CATALOG}};
