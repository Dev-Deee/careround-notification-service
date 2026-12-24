# Builds from the committed sources only. Secrets are given when the container starts, never at build time (.dockerignore keeps .env out).
FROM eclipse-temurin:25-jdk@sha256:a3004be8af9de358fb952d3535a3c3475d16d32430b9dff29f91a6fb8f9c8677 AS build
WORKDIR /src
COPY .mvn .mvn
COPY mvnw pom.xml ./
COPY src src
RUN --mount=type=cache,id=careround-m2,target=/root/.m2,sharing=locked \
    MAVEN_OPTS=-Xmx512m ./mvnw -B -q -ntp clean package -DskipTests && cp target/*-SNAPSHOT.jar /app.jar

FROM eclipse-temurin:25-jre@sha256:daac5882d913911e9e6a8636545b89fa774963a97a2f18f57825d288246ff15a
RUN useradd --system --uid 10001 --no-create-home --shell /usr/sbin/nologin careround
WORKDIR /app
COPY --from=build --chown=root:root /app.jar app.jar
USER 10001
EXPOSE 8087
# After an OutOfMemoryError nothing can be trusted any more: the JVM exits and Docker starts it again (restart policy in the compose file).
ENV JAVA_OPTS="-Xmx256m -Xss512k -XX:MaxMetaspaceSize=160m"
HEALTHCHECK --interval=10s --timeout=5s --start-period=120s --retries=6 \
    CMD ["curl", "-fsS", "-o", "/dev/null", "http://127.0.0.1:8087/actuator/health"]
ENTRYPOINT ["sh", "-c", "exec java $JAVA_OPTS -XX:+ExitOnOutOfMemoryError -jar app.jar"]
