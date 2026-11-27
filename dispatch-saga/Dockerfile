FROM eclipse-temurin:21-jre-alpine
WORKDIR /app
COPY dispatch-saga/target/dispatch-saga.jar app.jar
ENTRYPOINT ["java", "-jar", "app.jar"]
