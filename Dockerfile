# syntax=docker/dockerfile:1.4

# Stage 1: Build StreamGO Backend Binary (cross-compiled natively on BuildKit host)
FROM --platform=$BUILDPLATFORM golang:1.25-alpine AS go-builder

ARG TARGETOS=linux
ARG TARGETARCH=amd64

RUN apk add --no-cache git ca-certificates

ENV GOTOOLCHAIN=auto

WORKDIR /app

COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} go build -ldflags="-s -w" -o /app/bin/server ./cmd/server

# Stage 2: Production Runtime
FROM alpine:3.21

RUN apk add --no-cache \
    ca-certificates \
    tzdata \
    ffmpeg \
    mediainfo \
    sox

WORKDIR /app

# Copy compiled Go server binary
COPY --from=go-builder /app/bin/server /app/server

# Copy only the example env template; supply real .env at runtime via env_file
COPY .env.example /app/.env.example

ENV PORT=8000 \
    APP_ENV=production

EXPOSE 8000

ENTRYPOINT ["/app/server"]
