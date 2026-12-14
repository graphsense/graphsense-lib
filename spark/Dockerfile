FROM eclipse-temurin:11-jdk

LABEL org.opencontainers.image.title="graphsense-spark"
LABEL org.opencontainers.image.maintainer="contact@ikna.io"
LABEL org.opencontainers.image.url="https://www.ikna.io/"
LABEL org.opencontainers.image.description="The GraphSense Transformation Pipeline reads raw block and transaction data and computes the transformed keyspace holding aggregate data and statistics."
LABEL org.opencontainers.image.source="https://github.com/graphsense/graphsense-lib"

ARG UID=10000

ARG SPARK_UI_PORT=4040

# apt-get upgrade: OS security fixes released after the base image was built.
RUN apt-get update && \
    apt-get upgrade -y --no-install-recommends && \
    apt-get install -y --no-install-recommends curl ca-certificates gnupg && \
    install -d -m 0755 /etc/apt/keyrings && \
    curl -fsSL "https://keyserver.ubuntu.com/pks/lookup?op=get&search=0x2EE0EA64E40A89B84B2DF73499E82A75642AC823" \
        | gpg --dearmor -o /etc/apt/keyrings/sbt.gpg && \
    echo "deb [signed-by=/etc/apt/keyrings/sbt.gpg] https://repo.scala-sbt.org/scalasbt/debian all main" \
        | tee /etc/apt/sources.list.d/sbt.list && \
    echo "deb [signed-by=/etc/apt/keyrings/sbt.gpg] https://repo.scala-sbt.org/scalasbt/debian /" \
        | tee /etc/apt/sources.list.d/sbt_old.list && \
    apt-get update && \
    apt-get install -y --no-install-recommends python3-pip python3-setuptools python3-wheel sbt && \
    useradd -m -d /home/dockeruser -r -u $UID dockeruser

# install Spark (without yarn/: the YARN external shuffle service jar is only
# used by a YARN NodeManager, never in the standalone or local mode used here)
# Spark from archive.apache.org: dlcdn.apache.org drops a release once a newer
# one is out (3.5.8 is gone there, 404). Hadoop 2.10.2 is still on dlcdn,
# which is not rate-limited like the archive host.
ARG SPARK_SHA512=d011e057fcffcfbe2f5aa188c087b186e5e5da706a5526d121e9b4936c2630d768701c95ad55f6947d37ce4a068e83be86cb8ca00f275d5b6c24bfe9ad05b0c8
ARG HADOOP_SHA512=13e95907073d815e3f86cdcc24193bb5eec0374239c79151923561e863326988c7f32a05fb7a1e5bc962728deb417f546364c2149541d6234221b00459154576
RUN mkdir -p /opt/graphsense && \
    wget -q https://archive.apache.org/dist/spark/spark-3.5.8/spark-3.5.8-bin-without-hadoop.tgz -O /tmp/spark.tgz && \
    echo "${SPARK_SHA512}  /tmp/spark.tgz" | sha512sum -c - && \
    tar -xzf /tmp/spark.tgz -C /opt && rm /tmp/spark.tgz && \
    ln -s /opt/spark-3.5.8-bin-without-hadoop /opt/spark && \
    rm -rf /opt/spark-3.5.8-bin-without-hadoop/yarn && \
    wget -q https://dlcdn.apache.org/hadoop/common/hadoop-2.10.2/hadoop-2.10.2.tar.gz -O /tmp/hadoop.tgz && \
    echo "${HADOOP_SHA512}  /tmp/hadoop.tgz" | sha512sum -c - && \
    tar -xzf /tmp/hadoop.tgz -C /opt && rm /tmp/hadoop.tgz && \
    ln -s /opt/hadoop-2.10.2 /opt/hadoop && \
    echo "#!/usr/bin/env bash\nexport SPARK_DIST_CLASSPATH=$(/opt/hadoop/bin/hadoop classpath)" >> /opt/spark/conf/spark-env.sh && \
    chmod 755 /opt/spark/conf/spark-env.sh


ENV SPARK_HOME="/opt/spark"
ENV HADOOP_HOME="/opt/hadoop"
ENV HADOOP_OPTS="-Djava.library.path=$HADOOP_HOME/lib/native"

WORKDIR /opt/graphsense

ARG DSBULK_VERSION=1.11.2
ARG DSBULK_SHA256=249e494c7820ee8f212c47531f77ddd6664404d78e4addadf16159d78c983e5e
RUN mkdir bin && cd bin && \
    curl -fsSL -o dsbulk.tar.gz "https://github.com/datastax/dsbulk/releases/download/${DSBULK_VERSION}/dsbulk-${DSBULK_VERSION}.tar.gz" && \
    echo "${DSBULK_SHA256}  dsbulk.tar.gz" | sha256sum -c - && \
    tar -xzf dsbulk.tar.gz && rm dsbulk.tar.gz
ENV PATH="$PATH:/opt/graphsense/bin/dsbulk-${DSBULK_VERSION}/bin"


ADD src/ ./src
ADD Makefile .
ADD project/build.properties ./project/build.properties
ADD project/plugins.sbt ./project/plugins.sbt
ADD .scalafix.conf .
ADD .scalafmt.conf .
ADD build.sbt .
RUN sbt package && \
    chown -R dockeruser /opt/graphsense && \
    rm -rf /root/.ivy2 /root/.cache /root/.sbt && \
    cp target/scala-2.12/graphsense-spark*.jar graphsense-spark.jar

ADD docker/ .
RUN mv log4j2.properties /opt/spark/conf && cp /opt/spark/conf/log4j2.properties /opt/spark/conf/log4j.properties && cp /opt/spark/conf/log4j2.properties /opt/spark/conf/log4j2.default

USER dockeruser

EXPOSE $SPARK_UI_PORT 
