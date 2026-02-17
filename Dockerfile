# Multi-stage build: compile → minimal runtime image
FROM maven:3.9.6-eclipse-temurin-21 AS builder
WORKDIR /build

# Cache dependencies layer separately
COPY pom.xml .
RUN mvn dependency:go-offline -q

# Build the fat JAR
COPY src/ src/
RUN mvn package -DskipTests -q --enable-preview

# ─────────────────────────────────────────────────────────
FROM eclipse-temurin:21-jre-alpine AS runtime
WORKDIR /app

# Copy the fat JAR from builder stage
COPY --from=builder /build/target/fanout-engine-1.0.0.jar app.jar

# Create output directory
RUN mkdir -p /app/output /app/logs

# Run with constrained heap to demonstrate streaming (100GB file support)
ENTRYPOINT ["java", \
  "-Xmx512m", \
  "-Xms128m", \
  "--enable-preview", \
  "-jar", "app.jar"]

CMD ["application.yaml"]
