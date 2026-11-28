# rama-sail-graph: the SPARQL endpoint and the Rama module, built from source.
#
# Rama's licence does not allow redistributing Rama, so no image is published:
# `docker build` downloads the Rama release from Red Planet Labs on your machine
# and checks it against RAMA_SHA256. See README.md, "Docker".
#
#   docker build -t rama-sail-graph:local .
#   docker run --rm -p 127.0.0.1:7200:7200 rama-sail-graph:local ipc   # one container, in-memory
#   docker compose up -d --build                                       # single-node Rama cluster

ARG JRE_IMAGE=eclipse-temurin:25.0.5.1_2-jre-noble

# --- Build the module jar and the SPARQL server jar --------------------------
FROM clojure:temurin-25-lein-2.13.1-noble AS build
WORKDIR /src
# project.clj asks for a 6 GB heap (for the test suite); `update-in` lowers it,
# since compiling needs far less and Docker Desktop's VM may have less.
COPY project.clj ./
RUN lein update-in : assoc :jvm-opts '["-Xss6m","-Xmx2g"]' -- with-profile -dev deps
COPY src src
RUN lein update-in : assoc :jvm-opts '["-Xss6m","-Xmx2g"]' -- uberjar \
 && cp target/rama-sail-graph-*-standalone.jar /tmp/rama-sail-module.jar \
 && lein update-in : assoc :jvm-opts '["-Xss6m","-Xmx2g"]' -- with-profile +sparql-uberjar uberjar \
 && cp target/rama-sail-sparql.jar /tmp/rama-sail-sparql.jar

# --- Download Rama from Red Planet Labs ---------------------------------------
FROM ${JRE_IMAGE} AS rama
ARG RAMA_VERSION=1.10.0
# sha256 of rama-1.10.0.zip as downloaded Nov 28, 2026. Change both together
# (and com.rpl/rama in project.clj: the module needs a cluster of its version).
ARG RAMA_SHA256=5d41feff6e08f92b11163b4303bc30f96b20d2c5c1b3b6be5b3d265b9476ae6f
RUN apt-get update \
 && apt-get install -y --no-install-recommends curl unzip ca-certificates \
 && rm -rf /var/lib/apt/lists/*
# The zip has no top-level directory.
RUN curl -fsSL -o /tmp/rama.zip "https://redplanetlabs.s3.us-west-2.amazonaws.com/rama/rama-${RAMA_VERSION}.zip" \
 && echo "${RAMA_SHA256}  /tmp/rama.zip" | sha256sum -c - \
 && unzip -q /tmp/rama.zip -d /opt/rama \
 && rm /tmp/rama.zip

# --- Runtime -------------------------------------------------------------------
FROM ${JRE_IMAGE}
# python3 runs Rama's `rama` CLI (deploy, moduleStatus); curl is for health checks.
RUN apt-get update \
 && apt-get install -y --no-install-recommends python3 curl \
 && rm -rf /var/lib/apt/lists/* \
 && groupadd --system rama \
 && useradd --system --gid rama --home-dir /var/lib/rama rama \
 && mkdir -p /var/lib/rama \
 && chown rama:rama /var/lib/rama
COPY --from=rama --chown=rama:rama /opt/rama /opt/rama
COPY --from=build /tmp/rama-sail-module.jar /tmp/rama-sail-sparql.jar /opt/rama-sail/
COPY --chmod=755 docker/entrypoint.sh /usr/local/bin/entrypoint.sh
COPY docker/log4j2-server.properties /opt/rama-sail/
ENV RAMA_HOME=/opt/rama \
    PATH=/opt/rama:$PATH
USER rama
WORKDIR /var/lib/rama
EXPOSE 7200 8888
ENTRYPOINT ["entrypoint.sh"]
CMD ["ipc"]
