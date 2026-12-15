\set ON_ERROR_STOP on
\getenv pass CDC_PASSWORD
CREATE ROLE cdc LOGIN REPLICATION PASSWORD :'pass';
\getenv pass INGEST_DB_PASSWORD
CREATE ROLE ingest LOGIN PASSWORD :'pass';
\getenv pass APP_DB_PASSWORD
CREATE ROLE agent_app LOGIN PASSWORD :'pass';
\getenv pass AGENT_DB_PASSWORD
CREATE ROLE agent_state LOGIN PASSWORD :'pass';
\getenv pass AIRFLOW_DB_PASSWORD
CREATE ROLE airflow LOGIN PASSWORD :'pass';
\getenv pass LITELLM_DB_PASSWORD
CREATE ROLE litellm LOGIN PASSWORD :'pass';
\getenv pass LANGFUSE_DB_PASSWORD
CREATE ROLE langfuse LOGIN PASSWORD :'pass';
CREATE DATABASE agent OWNER agent_state;
CREATE DATABASE airflow OWNER airflow;
CREATE DATABASE litellm OWNER litellm;
CREATE DATABASE langfuse OWNER langfuse;
CREATE EXTENSION IF NOT EXISTS vector;
CREATE SCHEMA crm;
CREATE SCHEMA erp;
CREATE SCHEMA serving;
CREATE TABLE crm.accounts (
 id text PRIMARY KEY, display_name text NOT NULL, region text NOT NULL,
 segment text NOT NULL CHECK (segment IN ('sme','mid','enterprise')),
 status text NOT NULL CHECK (status IN ('active','paused','pending')),
 credit_vnd bigint NOT NULL CHECK (credit_vnd >= 0),
 updated_at timestamptz NOT NULL DEFAULT now());
CREATE TABLE erp.orders (
 id text PRIMARY KEY, account_id text NOT NULL REFERENCES crm.accounts(id),
 amount_vnd bigint NOT NULL CHECK (amount_vnd >= 0),
 status text NOT NULL CHECK (status IN ('draft','confirmed','paid')),
 updated_at timestamptz NOT NULL DEFAULT now());
CREATE TABLE erp.credit_requests (
 id text PRIMARY KEY, account_id text NOT NULL REFERENCES crm.accounts(id),
 requested_vnd bigint NOT NULL CHECK (requested_vnd > 0), reason text NOT NULL,
 status text NOT NULL CHECK (status IN ('submitted','approved','rejected')),
 idempotency_key text UNIQUE NOT NULL, updated_at timestamptz NOT NULL DEFAULT now());
CREATE TABLE serving.account_features (
 account_id text PRIMARY KEY, display_name text, region text, segment text, credit_vnd bigint,
 confirmed_orders bigint, confirmed_total_vnd bigint, open_requests bigint, gold_version bigint);
CREATE PUBLICATION day28_publication FOR TABLE crm.accounts,erp.orders,erp.credit_requests;
GRANT USAGE ON SCHEMA crm,erp TO cdc,agent_app;
GRANT SELECT ON ALL TABLES IN SCHEMA crm,erp TO cdc,agent_app;
GRANT INSERT ON erp.credit_requests TO agent_app;
GRANT USAGE ON SCHEMA serving TO ingest,agent_app;
GRANT SELECT ON serving.account_features TO agent_app;
GRANT SELECT,INSERT,UPDATE,DELETE ON serving.account_features TO ingest;
