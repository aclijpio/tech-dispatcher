FROM eclipse-temurin:21-jre-alpine
WORKDIR /app
COPY telemetry-ingest/target/telemetry-ingest.jar app.jar
ENTRYPOINT ["java", "-jar", "app.jar"]
