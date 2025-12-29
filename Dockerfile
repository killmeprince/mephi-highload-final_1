FROM golang:1.24.2 AS builder
WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags="-s -w" -o /out/iot-analytics ./cmd/iot-analytics

FROM gcr.io/distroless/static-debian12:nonroot
WORKDIR /
COPY --from=builder /out/iot-analytics /iot-analytics
EXPOSE 8080
USER nonroot:nonroot
ENTRYPOINT ["/iot-analytics"]
