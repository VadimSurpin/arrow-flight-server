ARG FLIGHT_RUNTIME_IMAGE=arrowflight-paimon-runtime:local
FROM ${FLIGHT_RUNTIME_IMAGE} AS runtime

FROM eclipse-temurin:21-jdk-jammy AS probe-compiler
COPY --from=runtime /opt/arrowflight/arrow-flight-server.jar /tmp/server.jar
COPY PaimonFlightProbe.java /tmp/PaimonFlightProbe.java
RUN javac --release 21 -cp /tmp/server.jar -d /classes /tmp/PaimonFlightProbe.java

FROM runtime
COPY --from=probe-compiler /classes /paimon-probe/classes
COPY probe.sh /paimon-probe/probe.sh
