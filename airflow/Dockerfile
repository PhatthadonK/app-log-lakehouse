FROM apache/airflow:3.4.0

# Project dependencies (dbt, pyducklake, confluent-kafka) live in their own virtualenv,
# so they can never clash with Airflow's own pinned packages.
USER root
RUN python -m venv /opt/project-venv && chown -R airflow:0 /opt/project-venv
USER airflow

COPY requirements.txt /tmp/requirements.txt
# The Airflow image sets PIP_USER / constraints for its own env; turn them off for the venv install
RUN PIP_USER=false PIP_CONSTRAINT="" /opt/project-venv/bin/pip install --no-cache-dir -r /tmp/requirements.txt

# Download the DuckLake extension once, at build time
RUN /opt/project-venv/bin/python -c "import duckdb; duckdb.sql('INSTALL ducklake')"