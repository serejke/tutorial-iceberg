FROM apache/spark:3.5.3-python3

USER root

# Iceberg and AWS JARs for Spark
ENV ICEBERG_VERSION=1.7.1
ENV AWS_SDK_BUNDLE_VERSION=2.29.38

# Download Iceberg Spark runtime and AWS bundle into Spark's jars directory
RUN curl -fSL https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/${ICEBERG_VERSION}/iceberg-spark-runtime-3.5_2.12-${ICEBERG_VERSION}.jar \
      -o /opt/spark/jars/iceberg-spark-runtime.jar && \
    curl -fSL https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-aws-bundle/${ICEBERG_VERSION}/iceberg-aws-bundle-${ICEBERG_VERSION}.jar \
      -o /opt/spark/jars/iceberg-aws-bundle.jar && \
    curl -fSL https://repo1.maven.org/maven2/software/amazon/awssdk/bundle/${AWS_SDK_BUNDLE_VERSION}/bundle-${AWS_SDK_BUNDLE_VERSION}.jar \
      -o /opt/spark/jars/aws-sdk-bundle.jar

# Spark configuration for Iceberg + REST catalog + S3/MinIO
COPY spark-defaults.conf /opt/spark/conf/spark-defaults.conf

# Install Python dependencies for PySpark scripts
RUN pip install --no-cache-dir pyarrow

USER spark
