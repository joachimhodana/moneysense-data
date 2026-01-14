# Build

FROM golang:1.23-alpine AS build
RUN apk add --no-cache ca-certificates git

WORKDIR /src

# cache deps
COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod \
    go mod download

# copy source
COPY . .

ENV CGO_ENABLED=0 GOOS=linux GOARCH=amd64

# build binary
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    go build -trimpath -ldflags="-s -w" -o /out/scraper ./cmd/main.go

# Runtime (distroless)
FROM gcr.io/distroless/static-debian12:nonroot AS runtime

# certs
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/

WORKDIR /app
COPY --from=build /out/scraper /app/scraper

# Binary reads configuration from environment variables
ENTRYPOINT ["/app/scraper"]
