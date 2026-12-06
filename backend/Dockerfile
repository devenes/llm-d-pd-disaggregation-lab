FROM golang:1.24-alpine AS builder
ARG TARGETOS=linux
ARG TARGETARCH=amd64
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} go build -trimpath -ldflags="-s -w" -o /out/pd-observer ./cmd/pd-observer && \
    CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} go build -trimpath -ldflags="-s -w" -o /out/pd-benchmark ./cmd/pd-benchmark

FROM gcr.io/distroless/static-debian12:nonroot
WORKDIR /
COPY --from=builder /out/pd-observer /pd-observer
COPY --from=builder /out/pd-benchmark /pd-benchmark
USER 65532:65532
EXPOSE 8080
ENTRYPOINT ["/pd-observer"]
