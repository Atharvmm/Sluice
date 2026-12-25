FROM postgres:17.6-alpine
COPY deploy/init.sql /docker-entrypoint-initdb.d/sluice.sql
