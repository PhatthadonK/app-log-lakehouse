# Spark 4.1 + PySpark, plus DuckDB inside the SAME image so the benchmark is fair:
# both engines run in one container with the same CPU and memory cap.
# (Base image Python is 3.10; DuckDB reads/writes Parquet natively, so pyarrow isn't needed.)
FROM spark:4.1.2-python3

USER root
RUN pip install --no-cache-dir duckdb==1.5.6 \
    && mkdir -p /home/spark/.ivy2 && chown -R spark:spark /home/spark
USER spark
