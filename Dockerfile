# Heartwood container images. Two targets:
#   docker build -t heartwood:dev .                      the broker (the default, last stage)
#   docker build -t hw-smoke:dev --target smoke .        the franz-go test client of the CI jobs
#
# The broker is one static binary on a distroless base: no shell, no package
# manager, running as the unprivileged user 65532. Health checks therefore use the
# binary itself (heartwood probe).

FROM golang:1.27.4-bookworm AS build
WORKDIR /src
COPY go.mod ./
COPY cmd ./cmd
COPY internal ./internal
COPY kmsg ./kmsg
ARG VERSION=dev
RUN CGO_ENABLED=0 go build -trimpath -ldflags "-s -w -X main.version=${VERSION}" -o /out/heartwood ./cmd/heartwood \
 && mkdir -p /out/data && chown 65532:65532 /out/data

FROM golang:1.27.4-bookworm AS smoke-build
WORKDIR /src/matrix
COPY matrix/go.mod matrix/go.sum ./
RUN go mod download
COPY matrix/smoke ./smoke
RUN CGO_ENABLED=0 go build -trimpath -ldflags "-s -w" -o /out/hw-smoke ./smoke

FROM gcr.io/distroless/static-debian13:nonroot AS smoke
COPY --from=smoke-build /out/hw-smoke /hw-smoke
ENTRYPOINT ["/hw-smoke"]

FROM gcr.io/distroless/static-debian13:nonroot AS broker
COPY --from=build /out/heartwood /heartwood
COPY --from=build --chown=65532:65532 /out/data /var/lib/heartwood
# Every option is also an environment variable (heartwood start --help). These
# defaults make `docker run -p 9092:9092 -p 9644:9644 heartwood:dev` a working
# single-node broker for clients on the host. A cluster member sets
# HEARTWOOD_ADVERTISE to "" and lets its entry in HEARTWOOD_CLUSTER say it.
ENV HEARTWOOD_LISTEN=0.0.0.0:9092 \
    HEARTWOOD_ADVERTISE=localhost:9092 \
    HEARTWOOD_ADMIN=0.0.0.0:9644 \
    HEARTWOOD_DATA=/var/lib/heartwood \
    HEARTWOOD_LOG_FORMAT=json
VOLUME /var/lib/heartwood
EXPOSE 9092 9192 9644
USER 65532:65532
HEALTHCHECK --interval=5s --timeout=3s --start-period=30s --retries=3 CMD ["/heartwood", "probe", "http://127.0.0.1:9644/readyz"]
ENTRYPOINT ["/heartwood"]
CMD ["start"]
