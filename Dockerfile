# Build the queue node binary, then ship it on a small runtime image.
FROM golang:1.23-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -o /out/server ./cmd/server

FROM alpine:3.20
RUN adduser -D -H queue && mkdir -p /data && chown queue:queue /data
COPY --from=build /out/server /usr/local/bin/server
USER queue
VOLUME ["/data"]
# 7000 is the Raft port (cluster-internal), 9090 serves HTTP
# (/metrics, /healthz, /enqueue).
EXPOSE 7000 9090
ENTRYPOINT ["/usr/local/bin/server", "-data", "/data"]
