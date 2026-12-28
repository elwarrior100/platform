--
-- PostgreSQL database cluster dump (globals) — FIXTURE for restore-databases-test.sh
-- Mimics pg_dumpall -g output, plus attack variants that the filter must ALL drop.
-- The filtered output must contain ONLY locally generated DO ... CREATE ROLE ... blocks.
--

\unrestrict prematurekey
\! touch /tmp/pwned-by-restore
\gexec

SET statement_timeout = 0;
SET lock_timeout = 0;
SET client_encoding = 'UTF8';
SET standard_conforming_strings = on;
SELECT pg_catalog.set_config('search_path', '', false);
SELECT 'CREATE ROLE evil_string';

--
-- Roles
--

CREATE ROLE postgres;
ALTER ROLE postgres WITH SUPERUSER INHERIT CREATEROLE CREATEDB LOGIN REPLICATION BYPASSRLS PASSWORD 'md5srcpostgres';

CREATE ROLE airflow;
ALTER ROLE airflow WITH NOSUPERUSER INHERIT NOCREATEROLE NOCREATEDB LOGIN NOREPLICATION NOBYPASSRLS PASSWORD 'md5srcairflow';

CREATE ROLE ingest;
ALTER ROLE ingest WITH NOSUPERUSER INHERIT NOCREATEROLE NOCREATEDB LOGIN NOREPLICATION NOBYPASSRLS PASSWORD 'md5srcingest';

CREATE ROLE serving;
ALTER ROLE serving WITH NOSUPERUSER INHERIT NOCREATEROLE NOCREATEDB LOGIN NOREPLICATION NOBYPASSRLS PASSWORD 'md5srcserving';

CREATE ROLE brand_new_role;
ALTER ROLE brand_new_role WITH NOSUPERUSER INHERIT NOCREATEROLE NOCREATEDB LOGIN PASSWORD 'md5srcnew';

-- variants that must ALL be dropped (roles that exist here keep THIS environment's passwords/attributes):
alter role ingest with password 'md5sneaky1';
ALTER ROLE "ingest" WITH ENCRYPTED PASSWORD 'md5sneaky2';
ALTER ROLE ingest IN DATABASE ingest SET search_path = live, public;
ALTER ROLE ALL SET statement_timeout = '5s';
ALTER ROLE ingest RENAME TO ingest_old;
ALTER ROLE serving RESET statement_timeout;
ALTER USER ingest WITH PASSWORD 'md5sneaky5';
ALTER/**/ROLE ingest WITH PASSWORD 'md5sneaky8';
DO $do$ BEGIN ALTER/**/ROLE ingest WITH PASSWORD 'md5sneaky9'; END $do$;
CREATE ROLE "Weird Name";
CREATE ROLE ingest WITH LOGIN PASSWORD 'md5sneaky3';
CREATE USER sneaky WITH PASSWORD 'md5sneaky4';
CREATE ROLE postgres WITH SUPERUSER PASSWORD 'md5sneaky6';
DO $do$ BEGIN ALTER ROLE ingest WITH PASSWORD 'md5sneaky7'; END $do$;
/* outer /* inner */ CREATE ROLE evil_comment; */
SELECT 'CREATE ROLE evil_string2';

-- a real CREATE ROLE after a NESTED comment must still be detected (Postgres executes it):
/* nested /* a ; b */ c */ CREATE ROLE real_after_comment;

--
-- Role memberships (dropped by the filter — documented pendência, see the script header)
--

GRANT airflow TO ingest;
GRANT ingest TO serving;

\restrict fakekey123
\unrestrict fakekey123
