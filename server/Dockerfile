# Stage 1: Build the application using Maven
FROM maven:3.9.6-eclipse-temurin-21 AS builder
WORKDIR /app

# Copy the pom.xml and source code
COPY pom.xml .
COPY src ./src

# Compile the Java code into a standalone .jar file
RUN mvn clean package assembly:single -DskipTests

# Stage 2: Create the final lightweight image to run the app
FROM eclipse-temurin:21-jre-alpine
WORKDIR /app

# Copy only the compiled .jar file from the builder stage
COPY --from=builder /app/target/*-jar-with-dependencies.jar server.jar

# Tell Docker how to start the server
CMD ["java", "-Xms256m", "-Xmx512m", "-XX:+UseZGC", "-XX:+ZGenerational", "-Xlog:gc*", "-jar", "server.jar"]



