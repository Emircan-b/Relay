FROM golang:1.22-alpine AS builder

WORKDIR /app

COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 go build -o /relay ./cmd/relay

FROM alpine:3.19

RUN apk add --no-cache ca-certificates

COPY --from=builder /relay /usr/local/bin/relay
COPY migrations /migrations

EXPOSE 8080

ENTRYPOINT ["relay"]
