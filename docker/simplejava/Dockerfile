FROM eclipse-temurin:21-jdk-alpine AS build
WORKDIR /build
COPY Main.java .
RUN javac -d /out Main.java

FROM eclipse-temurin:21-jre-alpine
WORKDIR /app
COPY --from=build /out/Main.class .
CMD ["java", "-cp", "/app", "Main"]