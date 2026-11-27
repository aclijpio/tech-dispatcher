FROM eclipse-temurin:21-jre-alpine
WORKDIR /app
COPY fleet-service/target/fleet-service.jar app.jar
ENTRYPOINT ["java", "-jar", "app.jar"]
