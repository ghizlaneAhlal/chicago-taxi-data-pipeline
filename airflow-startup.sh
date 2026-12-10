#!/bin/sh
set -e

rm -f "${AIRFLOW_HOME}/airflow-webserver.pid"
exec airflow standalone
