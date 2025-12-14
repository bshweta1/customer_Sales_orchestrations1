FROM apache/airflow:2.8.3-python3.10

USER root

# Install OpenJDK 17
RUN apt-get update && \
    apt-get install -y openjdk-17-jdk && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*

# Set JAVA_HOME explicitly
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
ENV PATH=$JAVA_HOME/bin:$PATH

# Switch to airflow user
USER airflow

# Install PySpark and other Python dependencies
RUN pip install --no-cache-dir \
    pyspark==3.5.2 \
    pandas==2.1.0 \
    numpy==1.26.0
