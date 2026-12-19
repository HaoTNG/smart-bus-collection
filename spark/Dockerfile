FROM apache/spark:4.1.1-python3

USER root
ARG GCS_CONNECTOR_VERSION=2.2.36
ARG GCS_CONNECTOR_SHA256=edafdb0be94214919bc0098f4a2668f2c06e3615b306e6786d53fea3cdc87078

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl \
    && curl -fsSL \
       "https://github.com/GoogleCloudDataproc/hadoop-connectors/releases/download/v${GCS_CONNECTOR_VERSION}/gcs-connector-hadoop3-${GCS_CONNECTOR_VERSION}-shaded.jar" \
       -o "/opt/spark/jars/gcs-connector-hadoop3-${GCS_CONNECTOR_VERSION}-shaded.jar" \
    && echo "${GCS_CONNECTOR_SHA256}  /opt/spark/jars/gcs-connector-hadoop3-${GCS_CONNECTOR_VERSION}-shaded.jar" \
       | sha256sum -c - \
    && rm -rf /var/lib/apt/lists/*

COPY spark/requirements-cloud.txt /tmp/requirements-cloud.txt
RUN python3 -m pip install --no-cache-dir -r /tmp/requirements-cloud.txt

WORKDIR /opt/app
COPY spark/bus_analytics.py /opt/app/bus_analytics.py
COPY cloud /opt/app/cloud
RUN chown -R 185:0 /opt/app
ENV PYTHONPATH=/opt/app
ENV PYSPARK_PYTHON=python3
USER 185
