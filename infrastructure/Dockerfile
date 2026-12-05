# Copy a fixed Java runtime instead of resolving mutable OS packages during build.
FROM eclipse-temurin:17.0.14_7-jre-jammy@sha256:d1ee8c02785c19c525d3af2f1ee8a51ebe85e3f55e1e02f7dcb9cbfe4354d90c AS java
# One runtime lets future thin Airflow tasks invoke the same spark-submit CLI.
FROM apache/airflow:2.10.5-python3.11@sha256:b16e19f925ae0dcabaa2271b37212891ed68bf74e26c2db61f46dddd7d502937
USER root
COPY --from=java /opt/java/openjdk /opt/java/openjdk
ENV JAVA_HOME=/opt/java/openjdk
ENV PATH="${JAVA_HOME}/bin:${PATH}"
RUN mkdir -p /opt/prismalake/jars /warehouse \
    && chown -R airflow:root /opt/prismalake /warehouse
COPY infrastructure/fetch_jars.py /opt/prismalake/fetch_jars.py
RUN python /opt/prismalake/fetch_jars.py
# Member 2 model: revision-pinned all-MiniLM-L6-v2 ONNX export (offline at run time).
COPY infrastructure/fetch_model.py /opt/prismalake/fetch_model.py
RUN python /opt/prismalake/fetch_model.py /opt/prismalake/models/all-MiniLM-L6-v2
USER airflow
COPY requirements.lock /opt/prismalake/requirements.lock
# Isolate Spark's Arrow version from Airflow's preinstalled provider dependencies.
RUN python -m venv /opt/prismalake/venv \
    && /opt/prismalake/venv/bin/pip install --no-cache-dir pip==25.0.1 setuptools==75.8.0 wheel==0.45.1 \
    && /opt/prismalake/venv/bin/pip install --no-cache-dir --no-deps --no-build-isolation -r /opt/prismalake/requirements.lock \
    && /opt/prismalake/venv/bin/pip check \
    && pip check
USER root
COPY --chmod=755 infrastructure/pl-python /usr/local/bin/pl-python
USER airflow
ENV SPARK_HOME=/opt/prismalake/venv/lib/python3.11/site-packages/pyspark \
    PRISMALAKE_MODEL_PATH=/opt/prismalake/models/all-MiniLM-L6-v2 \
    PYTHONPATH=/workspace \
    PYSPARK_PYTHON=/opt/prismalake/venv/bin/python \
    PYSPARK_DRIVER_PYTHON=/opt/prismalake/venv/bin/python \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1
ENV PATH="${SPARK_HOME}/bin:${PATH}"
WORKDIR /workspace
