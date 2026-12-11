# Build stage: compile a static binary.
FROM golang:1.27 AS build
WORKDIR /src
COPY go.mod ./
COPY cmd ./cmd
COPY internal ./internal
RUN CGO_ENABLED=0 go build -trimpath -o /out/logkv ./cmd/server

# Run stage: a small image with a shell and wget (used by the health check).
FROM alpine:3.20
COPY --from=build /out/logkv /usr/local/bin/logkv
VOLUME /data
EXPOSE 8080
ENTRYPOINT ["logkv"]
