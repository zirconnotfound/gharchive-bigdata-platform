# Spark 3.5 + Iceberg + S3A + PostgreSQL JDBC. Build context: repository root.
FROM apache/spark:3.5.9-scala2.12-java17-python3-ubuntu

USER root
ARG MVN=https://repo1.maven.org/maven2
ARG ICEBERG=1.10.2
# Spark 3.5.9 ships Hadoop 3.3.4 -> hadoop-aws 3.3.4 with AWS SDK v1 1.12.262.
# Individual SDK jars (core, s3, kms, sts, dynamodb [referenced by S3A exception translation], jmespath) instead of the 280 MB aws-java-sdk-bundle: the image is
# copied into every Kubernetes node, so its size multiplies on disk (decision D-026).
RUN set -eux; cd /opt/spark/jars; \
    for j in \
      org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/${ICEBERG}/iceberg-spark-runtime-3.5_2.12-${ICEBERG}.jar \
      org/apache/iceberg/iceberg-aws-bundle/${ICEBERG}/iceberg-aws-bundle-${ICEBERG}.jar \
      org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar \
      com/amazonaws/aws-java-sdk-core/1.12.262/aws-java-sdk-core-1.12.262.jar \
      com/amazonaws/aws-java-sdk-s3/1.12.262/aws-java-sdk-s3-1.12.262.jar \
      com/amazonaws/aws-java-sdk-kms/1.12.262/aws-java-sdk-kms-1.12.262.jar \
      com/amazonaws/aws-java-sdk-sts/1.12.262/aws-java-sdk-sts-1.12.262.jar \
      com/amazonaws/aws-java-sdk-dynamodb/1.12.262/aws-java-sdk-dynamodb-1.12.262.jar \
      com/amazonaws/jmespath-java/1.12.262/jmespath-java-1.12.262.jar \
      software/amazon/ion/ion-java/1.0.2/ion-java-1.0.2.jar \
      org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar \
    ; do curl -fsSLO "$MVN/$j"; done; \
    ls -la /opt/spark/jars | grep -Ei 'iceberg|aws|postgres|ion-java|jmespath'

COPY spark/conf/bdsp-spark.conf /opt/bdsp/conf/bdsp-spark.conf
COPY spark/jobs /opt/bdsp/jobs
ENV PYTHONPATH=/opt/bdsp/jobs
USER spark
