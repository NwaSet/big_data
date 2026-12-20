FROM apache/spark:3.5.9 AS spark
FROM apache/airflow:3.3.2-python3.11 AS model

RUN pip install --no-cache-dir neo4j==5.28.8

FROM model AS predictions
RUN pip install --no-cache-dir confluent-kafka==2.12.2
ENTRYPOINT ["python", "-u", "/job/stream_predictions.py"]
CMD []

FROM model AS airflow
COPY --from=spark /opt/java/openjdk /opt/java/openjdk
COPY --from=spark /opt/spark /opt/spark
ENV JAVA_HOME=/opt/java/openjdk \
    SPARK_HOME=/opt/spark \
    PATH="/opt/spark/bin:/opt/java/openjdk/bin:${PATH}"
