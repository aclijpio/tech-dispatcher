FROM eclipse-temurin:21-jre-alpine
WORKDIR /app
COPY order-service/target/order-service.jar app.jar
ENTRYPOINT ["java", "-jar", "app.jar"]
