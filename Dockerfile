FROM flink:1.17.2

# Switch to root to install packages
USER root

# Install Python, pip, and JDK for building dependencies
RUN apt-get update && \
    apt-get install -y python3 python3-pip python3-dev openjdk-11-jdk wget && \
    rm -rf /var/lib/apt/lists/*

# Find and set JAVA_HOME correctly
RUN export JAVA_HOME=$(find /usr/lib/jvm -name "java-11-openjdk*" | head -1)

ENV JAVA_HOME=/usr/lib/jvm/java-11-openjdk-arm64

# Create symlink for python command
RUN ln -sf /usr/bin/python3 /usr/bin/python

# Download Kafka connector and clients JARs + PostgreSQL JDBC driver + Flink JDBC connector (cached layer)
RUN wget -P /opt/flink/lib/ \
    https://repo1.maven.org/maven2/org/apache/flink/flink-connector-kafka/1.17.2/flink-connector-kafka-1.17.2.jar && \
    wget -P /opt/flink/lib/ \
    https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/3.2.0/kafka-clients-3.2.0.jar && \
    wget -P /opt/flink/lib/ \
    https://repo1.maven.org/maven2/org/postgresql/postgresql/42.6.0/postgresql-42.6.0.jar && \
    wget -P /opt/flink/lib/ \
    https://repo1.maven.org/maven2/org/apache/flink/flink-connector-jdbc/1.17.2/flink-connector-jdbc-1.17.2.jar

# Install PyFlink with compatible apache-beam version and all required dependencies
RUN pip3 install \
    apache-flink==1.18.0 \
    apache-beam==2.48.0 \
    apache-flink-libraries==1.18.0 \
    avro-python3==1.10.2 \
    "pandas>=1.3.0" \
    pemja==0.3.0

# Copy job files with proper structure
COPY --chown=flink:flink jobs/ /opt/flink/jobs/

# Ensure Dto directory structure exists and copy files
RUN mkdir -p /opt/flink/jobs/Dto
COPY --chown=flink:flink Dto/ /opt/flink/jobs/Dto/

# Switch back to flink user
USER flink

WORKDIR /opt/flink