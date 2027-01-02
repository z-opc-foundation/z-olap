# 部署镜像：先在仓根执行 mvn -B -DskipTests package 产出可执行 jar，
# 再 docker build --platform linux/amd64 -t <image>:<yyyymmdd>-<main sha> .
FROM --platform=linux/amd64 docker.m.daocloud.io/library/eclipse-temurin:17-jre-jammy
LABEL maintainer="zifang"
ENV TZ=Asia/Shanghai
WORKDIR /app
RUN mkdir -p /data/z-olap
COPY z-olap-server/target/z-olap-server-*.jar /app/app.jar
EXPOSE 9200
ENV ZOLAP_HOST=0.0.0.0
ENV ZOLAP_PORT=9200
ENV ZOLAP_DATA_DIR=/data/z-olap
HEALTHCHECK --interval=30s --timeout=5s --start-period=90s --retries=3 \
  CMD wget -q -O- http://127.0.0.1:9200/health || exit 1
ENTRYPOINT ["java", "-jar", "/app/app.jar"]
