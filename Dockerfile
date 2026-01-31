FROM golang:1.24-alpine AS builder

WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN go build -o vaporwave cmd/vaporwave/main.go

FROM alpine:latest

LABEL org.opencontainers.image.source=https://github.com/flatheadmill/vaporwave

RUN apk --no-cache add ca-certificates

WORKDIR /app
COPY --from=builder /app/vaporwave .

EXPOSE 3000

ENTRYPOINT ["/app/vaporwave"]
