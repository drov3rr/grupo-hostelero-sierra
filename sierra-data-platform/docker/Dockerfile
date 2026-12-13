# Spark 4.3 with Python, plus the libraries our jobs use on the workers.
FROM apache/spark:4.3.0-python3
USER root
RUN pip install --no-cache-dir "pandas<3" pyarrow
USER spark
