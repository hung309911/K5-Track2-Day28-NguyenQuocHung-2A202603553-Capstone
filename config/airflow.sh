#!/bin/bash
set -e
airflow db migrate
if ! airflow users list -o plain | grep -qw admin; then
  airflow users create -u admin -p "$AIRFLOW_PASSWORD" -f Day -l Lab -r Admin -e admin@example.invalid
fi
exec airflow webserver --workers 1
