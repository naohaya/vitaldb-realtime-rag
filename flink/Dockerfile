FROM maven:3.9-eclipse-temurin-17 AS build
WORKDIR /src
COPY job/pom.xml job/pom.xml
COPY job/src job/src
RUN mvn -f job/pom.xml -q -DskipTests package

FROM flink:1.18.1-java17
WORKDIR /opt/flink/usrlib
COPY --from=build /src/job/target/*-job*.jar /opt/flink/usrlib/vitals-window-job.jar


# submit
CMD ["/bin/bash", "-lc", "\
  /opt/flink/bin/flink run -m flink-jobmanager:8081 \
  /opt/flink/usrlib/vitals-window-job.jar \
  --kafka ${KAFKA_BOOTSTRAP} --rawTopic ${RAW_TOPIC} --windowTopic ${WINDOW_TOPIC} \
  --win ${WINDOW_SIZE_SEC} --slide ${WINDOW_SLIDE_SEC} \
"]
