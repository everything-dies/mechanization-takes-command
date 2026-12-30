FROM golang:1.27-bookworm AS builder
WORKDIR /src
COPY . .
WORKDIR /src/examples/parking
ENV CGO_ENABLED=0 GOOS=linux GOWORK=off
RUN go build -trimpath -ldflags="-s -w" -o /out/host ./cmd/host && \
    go build -trimpath -ldflags="-s -w" -o /out/migrate ./cmd/migrate && \
    go build -trimpath -ldflags="-s -w" -o /out/devjwks ./cmd/devjwks

FROM gcr.io/distroless/static-debian12:nonroot AS devjwks
COPY --from=builder /out/devjwks /app/devjwks
USER 65532:65532
ENTRYPOINT ["/app/devjwks"]

FROM gcr.io/distroless/static-debian12:nonroot AS production
COPY --from=builder /out/host /app/host
COPY --from=builder /out/migrate /app/migrate
USER 65532:65532
EXPOSE 8080 9090
ENTRYPOINT ["/app/host"]
