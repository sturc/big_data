FROM eclipse-temurin:21-jdk-alpine AS build
WORKDIR /build
COPY ReadAndWriteData.java .
RUN javac -d /out ReadAndWriteData.java

FROM eclipse-temurin:21-jre-alpine
WORKDIR /usr/src/readandwritedata
COPY --from=build /out/ReadAndWriteData.class .
VOLUME [ "/data" ]
CMD ["java", "ReadAndWriteData"]
