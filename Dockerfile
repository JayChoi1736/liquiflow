# syntax=docker/dockerfile:1
#
# Three images from one file:
#   docker build --target engine  -t liquiflow-engine .
#   docker build --target gateway -t liquiflow-gateway .
#   docker build --target bridge  -t liquiflow-bridge .
# The build context needs the liquibook submodule checked out
# (git submodule update --init --recursive).

ARG DEBIAN=bookworm

# ---- engine (C++) ----
FROM debian:${DEBIAN} AS engine-build
RUN apt-get update \
 && apt-get install -y --no-install-recommends g++ cmake make \
 && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY third_party/liquibook/src third_party/liquibook/src
COPY engine engine
RUN cmake -S engine -B engine/build -DCMAKE_BUILD_TYPE=Release \
 && cmake --build engine/build -j --target liquiflow-engine

FROM debian:${DEBIAN}-slim AS engine
# /var/lib/liquiflow is for the ID file (--id-file). Mount a named volume there:
# the engine refuses the file system of the container itself.
RUN useradd --system --uid 10001 --no-create-home liquiflow \
 && mkdir -p /run/liquiflow /var/lib/liquiflow && chown liquiflow /run/liquiflow /var/lib/liquiflow
COPY --from=engine-build /src/engine/build/liquiflow-engine /usr/local/bin/
# liquiflow's MIT license, and Liquibook's notice, which its license requires
# with binary redistributions.
COPY LICENSE THIRD_PARTY_NOTICES.md /usr/share/doc/liquiflow-engine/
COPY licenses/liquibook.txt /usr/share/doc/liquiflow-engine/licenses/
USER liquiflow
# Publish on a Unix socket in a volume shared with the gateway, so the engine
# needs no TCP port (and no token) on a network.
ENTRYPOINT ["liquiflow-engine"]
CMD ["--listen", "unix:/run/liquiflow/engine.sock", "--rate", "500"]

# ---- gateway (Go) ----
FROM golang:1.26 AS gateway-build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd cmd
COPY internal internal
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/liquiflow ./cmd/liquiflow \
 && CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/lfbench ./cmd/lfbench \
 && CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/lfbridge ./cmd/lfbridge

FROM alpine:3.22 AS gateway
RUN adduser -S -D -H -u 10001 liquiflow \
 && mkdir -p /run/liquiflow && chown liquiflow /run/liquiflow
COPY --from=gateway-build /out/liquiflow /out/lfbench /usr/local/bin/
COPY LICENSE /usr/share/doc/liquiflow-gateway/
USER liquiflow
EXPOSE 8080
# /healthz is 503 until the engine has connected and sent hello.
HEALTHCHECK --interval=10s --timeout=3s --start-period=10s \
  CMD wget -q -O /dev/null http://127.0.0.1:8080/healthz || exit 1
ENTRYPOINT ["liquiflow"]
CMD ["-addr", ":8080", "-connect", "unix:/run/liquiflow/engine.sock"]

# ---- bridge (Go): engine events -> Kafka ----
FROM alpine:3.22 AS bridge
RUN adduser -S -D -H -u 10001 liquiflow
COPY --from=gateway-build /out/lfbridge /usr/local/bin/
COPY LICENSE /usr/share/doc/liquiflow-bridge/
USER liquiflow
ENTRYPOINT ["lfbridge"]
CMD ["-connect", "unix:/run/liquiflow/engine.sock", "-brokers", "kafka:9092"]
