# One Dockerfile: bootstrap dependencies on a new machine, or reuse a local runtime.
ARG SPARK_BASE_IMAGE=dependencies
FROM maven:3.9.9-eclipse-temurin-17@sha256:f58d59b6273e785ac0a4477f6e9b5ba1d7731c75b906c0f7b34076f1851318cc AS iceberg-jars
WORKDIR /build
RUN mkdir -p /java17 && cp -a "$(dirname "$(dirname "$(readlink -f "$(command -v java)")")")"/. /java17/
COPY pom.xml pom.xml
RUN mvn -B -f pom.xml dependency:copy-dependencies -DincludeScope=runtime -DoutputDirectory=/iceberg-jars

FROM apache/spark:3.5.7 AS dependencies
USER root
COPY requirements.txt /tmp/requirements.txt
COPY --from=iceberg-jars /iceberg-jars /opt/spark/extra-jars
ARG PADDLE_WHEEL_URL=https://paddle-whl.cdn.bcebos.com/stable/cpu/paddlepaddle/paddlepaddle-2.6.2-cp38-cp38-linux_x86_64.whl
ADD ${PADDLE_WHEEL_URL} /tmp/paddlepaddle-2.6.2-cp38-cp38-linux_x86_64.whl
RUN python3 -m pip install --no-cache-dir --upgrade 'pip<25' \
    && python3 -m pip install --no-cache-dir /tmp/paddlepaddle-2.6.2-cp38-cp38-linux_x86_64.whl \
    && python3 -m pip install --no-cache-dir -r /tmp/requirements.txt \
    && python3 -m pip install --no-cache-dir lmdb==1.4.1 opencv-python-headless==4.6.0.66
RUN apt-get update && apt-get install -y --no-install-recommends libgl1 libglib2.0-0 && rm -rf /var/lib/apt/lists/*
COPY --from=iceberg-jars /java17 /opt/java/openjdk
ENV JAVA_HOME=/opt/java/openjdk
ENV PATH=/opt/java/openjdk/bin:$PATH

FROM ${SPARK_BASE_IMAGE} AS runtime
USER root
COPY bronze_extract.py transform_lakehouse.py financial_semantics.py financial_context.py financial_gold.py financial_taxonomy.py financial_account_taxonomy.csv silver_to_gold.py /opt/spark/work-dir/
RUN chown -R spark:spark /opt/spark/work-dir
ENV HOME=/tmp/spark-home
RUN mkdir -p /tmp/spark-home/.paddleocr && chown -R spark:spark /tmp/spark-home
USER spark
