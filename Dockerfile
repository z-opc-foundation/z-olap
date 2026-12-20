# z-olap Dockerfile —— 独立服务端多阶段构建
# 上下文 = 本仓根目录：
#   docker build -t z-olap:local .
#   docker buildx build --platform linux/amd64 -t z-olap:local --load .
ARG BUILDER_BASE=maven:3.9.9-eclipse-temurin-17
ARG RUNTIME_BASE=eclipse-temurin:17-jre
FROM ${BUILDER_BASE} AS builder
WORKDIR /build
COPY ./pom.xml ./pom.xml
COPY ./z-olap-core ./z-olap-core
COPY ./z-olap-protocol ./z-olap-protocol
COPY ./z-olap-server ./z-olap-server
COPY ./z-olap-client ./z-olap-client
RUN mvn -f pom.xml -pl z-olap-server -am clean package -DskipTests -q

FROM ${RUNTIME_BASE}
LABEL maintainer="zifang"
LABEL description="z-olap - Columnar OLAP Database Server (HTTP JSON)"
RUN apt-get update && apt-get install -y --no-install-recommends tzdata curl && \
    ln -sf /usr/share/zoneinfo/Asia/Shanghai /etc/localtime && \
    apt-get clean && rm -rf /var/lib/apt/lists/*
COPY --from=builder /build/z-olap-server/target/z-olap-server-1.0.0.jar /app/z-olap-server.jar
RUN useradd -m -u 1000 zolap && mkdir -p /data/z-olap && chown -R zolap:zolap /data/z-olap /app
USER zolap
ENV ZOLAP_HOST=0.0.0.0 ZOLAP_PORT=9200 ZOLAP_DATA_DIR=/data/z-olap ZOLAP_AUTO_FLUSH_MS=60000
EXPOSE 9200
HEALTHCHECK --interval=30s --timeout=3s --start-period=10s --retries=3 \
    CMD curl -sf http://127.0.0.1:${ZOLAP_PORT}/health || exit 1
ENTRYPOINT ["java", "-jar", "/app/z-olap-server.jar"]
