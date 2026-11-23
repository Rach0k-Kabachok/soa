FROM golang:1.24.13-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal
COPY tests ./tests
RUN CGO_ENABLED=0 go build -o /out/producer ./cmd/producer && \
    CGO_ENABLED=0 go build -o /out/analytics ./cmd/analytics && \
    CGO_ENABLED=0 go test -c -o /out/integration ./tests

FROM alpine:3.21
WORKDIR /app
COPY --from=build /out/ /app/
COPY schema /app/schema
COPY sql /app/sql
