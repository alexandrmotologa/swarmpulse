FROM golang:1.27-alpine AS builder

WORKDIR /src
COPY go.mod ./
COPY cmd ./cmd
COPY pkg ./pkg

RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-s -w" -o /out/swarmpulse ./cmd/swarmpulse

FROM gcr.io/distroless/static-debian12:nonroot

COPY --from=builder /out/swarmpulse /swarmpulse
EXPOSE 4318 8080 8585

ENTRYPOINT ["/swarmpulse"]
CMD ["monitor", "--listen", ":4318", "--cockpit", "--cockpit-port", "8585"]
