FROM apache/spark:4.1.3

USER root

COPY requirements-spark.txt /tmp/requirements-spark.txt

RUN python3 -m pip install --no-cache-dir \
    -r /tmp/requirements-spark.txt

WORKDIR /app
COPY consumer.py jdbc_sink.py producer.py /app/

USER 185
