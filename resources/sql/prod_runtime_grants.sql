-- Minimal project-scoped permissions for the PROD run identity.
-- No system-catalog grants, ownership transfer, DELETE/DROP, or raw-volume write.
GRANT USE CATALOG ON CATALOG maven_prod TO `2c645c45-35ce-4f2e-8bc1-8f4dcfbf13a8`;
GRANT USE SCHEMA, CREATE TABLE, CREATE MATERIALIZED VIEW ON SCHEMA maven_prod.bronze TO `2c645c45-35ce-4f2e-8bc1-8f4dcfbf13a8`;
GRANT USE SCHEMA, CREATE TABLE, CREATE MATERIALIZED VIEW ON SCHEMA maven_prod.silver TO `2c645c45-35ce-4f2e-8bc1-8f4dcfbf13a8`;
GRANT USE SCHEMA, CREATE TABLE, CREATE MATERIALIZED VIEW ON SCHEMA maven_prod.gold TO `2c645c45-35ce-4f2e-8bc1-8f4dcfbf13a8`;
GRANT USE SCHEMA, CREATE TABLE ON SCHEMA maven_prod.ops TO `2c645c45-35ce-4f2e-8bc1-8f4dcfbf13a8`;
GRANT USE SCHEMA ON SCHEMA maven_prod.landing TO `2c645c45-35ce-4f2e-8bc1-8f4dcfbf13a8`;
GRANT READ VOLUME ON VOLUME maven_prod.landing.raw_files TO `2c645c45-35ce-4f2e-8bc1-8f4dcfbf13a8`;
GRANT READ VOLUME, WRITE VOLUME ON VOLUME maven_prod.landing.synthetic_files TO `2c645c45-35ce-4f2e-8bc1-8f4dcfbf13a8`;
GRANT READ VOLUME, WRITE VOLUME ON VOLUME maven_prod.landing._checkpoints TO `2c645c45-35ce-4f2e-8bc1-8f4dcfbf13a8`;
