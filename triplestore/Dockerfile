FROM maven:3.10.3-eclipse-temurin-25-noble AS build
WORKDIR /build
COPY pom.xml .
RUN mvn -q dependency:copy-dependencies \
    -DoutputDirectory=/build/fuseki \
    -DincludeArtifactIds=jena-fuseki-server \
    -DexcludeTransitive=true \
    -Dmdep.stripVersion=true

FROM eclipse-temurin:25.0.5.1_2-jre-noble
ARG VERSION
ENV VERSION=$VERSION

RUN apt-get update && apt-get install -y --no-install-recommends gettext-base curl && rm -rf /var/lib/apt/lists/*

ENV FUSEKI_HOME=/fuseki
WORKDIR $FUSEKI_HOME

COPY --from=build /build/fuseki/ .

RUN mkdir -p run
COPY configuration ${FUSEKI_HOME}/run/configuration
COPY shiro.ini.template .

COPY startup.sh .

EXPOSE 3030

CMD ["./startup.sh"]
