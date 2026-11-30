FROM golang:1.27.4-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/surveil ./cmd/surveil

FROM alpine:3.24
RUN apk add --no-cache ca-certificates tzdata \
    && addgroup -S surveil \
    && adduser -S -G surveil -H surveil
WORKDIR /app
COPY --from=build /out/surveil /usr/local/bin/surveil
USER surveil
EXPOSE 8080
ENTRYPOINT ["surveil"]
CMD ["-config", "/app/config.yaml"]
