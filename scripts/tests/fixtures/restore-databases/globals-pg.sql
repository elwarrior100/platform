-- Fixture for restore-databases-pg-test.sh (real PostgreSQL). Plain-text passwords (not md5-prefixed) so a
-- login attempt with the literal source password is meaningful under scram-sha-256.
\! touch /tmp/pwned-by-restore-pg-test
SET standard_conforming_strings = on;

CREATE ROLE ingest;
ALTER ROLE ingest WITH LOGIN PASSWORD 'source-ingest-pw';

CREATE ROLE serving;
ALTER ROLE serving WITH LOGIN PASSWORD 'source-serving-pw';

CREATE ROLE airflow;
ALTER ROLE airflow WITH LOGIN PASSWORD 'source-airflow-pw';

CREATE ROLE openmetadata;
ALTER ROLE openmetadata WITH LOGIN PASSWORD 'source-openmetadata-pw';

CREATE ROLE mlflow;
ALTER ROLE mlflow WITH LOGIN PASSWORD 'source-mlflow-pw';

CREATE ROLE superset;
ALTER ROLE superset WITH LOGIN PASSWORD 'source-superset-pw';

CREATE ROLE despesas_owner;
ALTER ROLE despesas_owner WITH LOGIN PASSWORD 'source-owner-pw';

CREATE ROLE despesas_app;
ALTER ROLE despesas_app WITH LOGIN PASSWORD 'source-app-pw';

CREATE ROLE brand_new_role;
ALTER ROLE brand_new_role WITH LOGIN PASSWORD 'source-new-pw';

GRANT airflow TO ingest;
