FROM maven:3.9.11-eclipse-temurin-25 AS build
WORKDIR /work/app
COPY pom.xml .
COPY src src
RUN mvn -B -ntp clean package

FROM eclipse-temurin:25-jre-noble AS runtime
WORKDIR /work
COPY --from=build /work/app/target/app.jar ./app.jar
ENTRYPOINT ["java", "-jar", "app.jar"]
