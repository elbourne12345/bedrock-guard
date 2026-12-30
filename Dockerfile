# syntax=docker/dockerfile:1.7
FROM --platform=$BUILDPLATFORM golang:1.26-alpine AS builder
WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY . .
ARG TARGETOS
ARG TARGETARCH
RUN CGO_ENABLED=0 GOOS=${TARGETOS:-linux} GOARCH=${TARGETARCH:-$(go env GOARCH)} \
    go build -trimpath -ldflags="-s -w" -o /out/bedrock-guard ./cmd/bedrock-guard

# Distroless nonroot base includes TLS CA roots with zero shell/package CVEs for AWS Marketplace ECR scanning
FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=builder /out/bedrock-guard /bedrock-guard

USER 65532:65532
EXPOSE 8080
ENV BG_LISTEN="0.0.0.0:8080"

HEALTHCHECK --interval=15s --timeout=3s --start-period=2s --retries=3 \
    CMD ["/bedrock-guard", "healthcheck"]

ENTRYPOINT ["/bedrock-guard"]
