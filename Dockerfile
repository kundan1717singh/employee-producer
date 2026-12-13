FROM eclipse-temurin:25-jre

WORKDIR /app

RUN mkdir -p /app/data

COPY target/employee-producer-0.0.1-SNAPSHOT.jar app.jar

VOLUME ["/app/data"]

EXPOSE 8081

ENTRYPOINT ["java", "-jar", "app.jar"]