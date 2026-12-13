FROM golang:1.27-alpine3.23 AS builder

WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download
COPY . .

ENV CGO_ENABLED=0
RUN go build -o server ./cmd/server/main.go && \
    go build -o migrate ./cmd/migrate/main.go

FROM alpine:3.23

WORKDIR /app
COPY --from=builder /app/server .
COPY --from=builder /app/migrate .
CMD ["./server"]
