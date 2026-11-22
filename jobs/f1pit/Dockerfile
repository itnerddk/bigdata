# The Spark jobs. Must run on both driver and executors: the Python functions run on executors.
FROM apache/spark:3.5.3

USER root
COPY requirements.txt /opt/f1pit/requirements.txt
RUN pip3 install --no-cache-dir -r /opt/f1pit/requirements.txt

# Kafka, Avro and Cassandra connectors, baked in so a job start doesn't depend on Maven Central
RUN set -e; cd /opt/spark/jars; M=https://repo1.maven.org/maven2; \
    for jar in \
      org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.3/spark-sql-kafka-0-10_2.12-3.5.3.jar \
      org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.3/spark-token-provider-kafka-0-10_2.12-3.5.3.jar \
      org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar \
      org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar \
      org/apache/spark/spark-avro_2.12/3.5.3/spark-avro_2.12-3.5.3.jar \
      com/datastax/spark/spark-cassandra-connector-assembly_2.12/3.5.1/spark-cassandra-connector-assembly_2.12-3.5.1.jar; \
    do wget -q "$M/$jar"; chmod 644 "$(basename "$jar")"; done

COPY f1pit /opt/f1pit/f1pit
ENV PYTHONPATH=/opt/f1pit:/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip
USER spark
