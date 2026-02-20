FROM apache/spark:3.5.3-python3

USER root

# Iceberg and AWS JARs for Spark
ENV ICEBERG_VERSION=1.7.1
ENV HADOOP_AWS_VERSION=3.3.4
ENV AWS_SDK_V1_VERSION=1.12.367

# Download JARs into Spark's jars directory:
#   - Iceberg Spark runtime + AWS bundle (for Iceberg table I/O)
#   - hadoop-aws + aws-java-sdk-bundle (for s3a:// filesystem access)
RUN curl -fSL https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/${ICEBERG_VERSION}/iceberg-spark-runtime-3.5_2.12-${ICEBERG_VERSION}.jar \
      -o /opt/spark/jars/iceberg-spark-runtime.jar && \
    curl -fSL https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-aws-bundle/${ICEBERG_VERSION}/iceberg-aws-bundle-${ICEBERG_VERSION}.jar \
      -o /opt/spark/jars/iceberg-aws-bundle.jar && \
    curl -fSL https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/${HADOOP_AWS_VERSION}/hadoop-aws-${HADOOP_AWS_VERSION}.jar \
      -o /opt/spark/jars/hadoop-aws.jar && \
    curl -fSL https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/${AWS_SDK_V1_VERSION}/aws-java-sdk-bundle-${AWS_SDK_V1_VERSION}.jar \
      -o /opt/spark/jars/aws-java-sdk-bundle.jar

# Spark configuration for Iceberg + REST catalog + S3/MinIO
COPY spark-defaults.conf /opt/spark/conf/spark-defaults.conf

# Install Python dependencies for PySpark scripts
RUN pip install --no-cache-dir pyarrow pandas

USER spark
