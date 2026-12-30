# syntax=docker/dockerfile:1.7
FROM --platform=$BUILDPLATFORM golang:1.26-alpine AS builder
ENV GOTOOLCHAIN=auto
WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY . .
ARG TARGETOS
ARG TARGETARCH
ARG RELEASE_VERSION=""
RUN EXPECTED_VER="$(tr -d ' \t\r\n' < VERSION)" && \
    if [ -z "${EXPECTED_VER}" ]; then echo "FATAL: VERSION file is empty" >&2; exit 1; fi && \
    if [ -n "${RELEASE_VERSION}" ] && [ "${RELEASE_VERSION}" != "${EXPECTED_VER}" ]; then \
      echo "FATAL: RELEASE_VERSION (${RELEASE_VERSION}) != VERSION (${EXPECTED_VER})" >&2; exit 1; \
    fi && \
    grep -Fq "version       = \"${EXPECTED_VER}\"" cmd/bedrock-guard/main.go && \
    grep -Fq "releaseBanner = \"bedrock-guard v${EXPECTED_VER}\"" cmd/bedrock-guard/main.go && \
    CGO_ENABLED=0 GOOS=${TARGETOS:-linux} GOARCH=${TARGETARCH:-$(go env GOARCH)} \
    go build -trimpath -ldflags="-s -w -X main.version=${EXPECTED_VER} -X 'main.releaseBanner=bedrock-guard v${EXPECTED_VER}'" -o /out/bedrock-guard ./cmd/bedrock-guard

# Distroless nonroot base includes TLS CA roots with zero shell/package CVEs for AWS Marketplace ECR scanning
FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=builder /out/bedrock-guard /bedrock-guard

USER 65532:65532
EXPOSE 8080
ENV BG_LISTEN="0.0.0.0:8080"

HEALTHCHECK --interval=15s --timeout=3s --start-period=2s --retries=3 \
    CMD ["/bedrock-guard", "healthcheck"]

ENTRYPOINT ["/bedrock-guard"]
