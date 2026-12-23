# Hive Metastore 4.2.0 standalone, backend PostgreSQL, accès S3A à SeaweedFS (catalogue partagé Spark + Trino).
ARG HMS_IMAGE=apache/hive:standalone-metastore-4.2.0
FROM ${HMS_IMAGE}

USER root
ARG POSTGRES_JDBC_VERSION=42.7.7
ADD https://repo1.maven.org/maven2/org/postgresql/postgresql/${POSTGRES_JDBC_VERSION}/postgresql-${POSTGRES_JDBC_VERSION}.jar /opt/hive/lib/
# S3A : hadoop-aws est livré avec le Hadoop 3.4.1 de l'image, mais pas le SDK AWS v2 dont il dépend
# (NoClassDefFoundError AwsCredentialsProvider à la création d'une base). Version = aws-java-sdk-v2.version
# déclarée par hadoop-project 3.4.1.
ARG AWS_SDK_V2_VERSION=2.24.6
ADD https://repo1.maven.org/maven2/software/amazon/awssdk/bundle/${AWS_SDK_V2_VERSION}/bundle-${AWS_SDK_V2_VERSION}.jar /opt/hive/lib/
RUN chmod 644 /opt/hive/lib/postgresql-*.jar /opt/hive/lib/bundle-*.jar \
 && for jar in /opt/hadoop/share/hadoop/tools/lib/hadoop-aws-*.jar /opt/hadoop/share/hadoop/tools/lib/bundle-*.jar; do \
      if [ -f "$jar" ]; then ln -sf "$jar" /opt/hive/lib/; echo "S3A: $jar"; fi; \
    done \
 && ls /opt/hive/lib | grep -E 'hadoop-aws|bundle|postgresql'
USER hive
