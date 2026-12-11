# syntax=docker/dockerfile:1
# check=error=true

# ============================
# Build stage
# ============================
FROM hsldevcom/infodevops-docker-base-images:1.1.1-25-java-jdk AS build
WORKDIR /usr/app

ARG GITHUB_ACTOR=github-actions

COPY mvnw pom.xml ./
COPY .mvn .mvn

COPY .mvn/settings.xml /root/.m2/settings.xml

COPY src src

RUN --mount=type=secret,id=github_token \
    GITHUB_TOKEN="$(cat /run/secrets/github_token)" && \
    export GITHUB_TOKEN GITHUB_ACTOR && \
    ./mvnw -B package -DskipTests

# ============================
# Runtime stage
# ============================
FROM hsldevcom/infodevops-docker-base-images:1.1.1-25-java-jre
RUN useradd --system --uid 10001 --no-create-home app
COPY --from=build /usr/app/target/transitdata-alert-processor-jar-with-dependencies.jar /usr/app/transitdata-alert-processor.jar
USER 10001
ENTRYPOINT ["java", "-XX:InitialRAMPercentage=10.0", "-XX:MaxRAMPercentage=75.0", "-jar", "/usr/app/transitdata-alert-processor.jar"]
