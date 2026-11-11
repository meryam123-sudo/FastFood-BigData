
# Étape 1 : compiler MinIO depuis GitHub
FROM golang:1.24-alpine AS builder

RUN apk add --no-cache git ca-certificates

ENV CGO_ENABLED=0

RUN go install github.com/minio/minio@RELEASE.2025-10-15T17-29-55Z

# Étape 2 : créer l'image finale
FROM alpine:3.21

RUN apk add --no-cache ca-certificates

COPY --from=builder /go/bin/minio /usr/local/bin/minio

EXPOSE 9000 9001

ENTRYPOINT ["/usr/local/bin/minio"]
