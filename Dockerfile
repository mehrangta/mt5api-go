FROM golang:1.24-alpine AS build
WORKDIR /src
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags='-s -w' -o /out/mt5api-server ./cmd/mt5api-server

FROM alpine:3.21
RUN addgroup -S app && adduser -S -G app app && apk add --no-cache ca-certificates
COPY --from=build /out/mt5api-server /usr/local/bin/mt5api-server
USER app
EXPOSE 8092
ENTRYPOINT ["/usr/local/bin/mt5api-server"]
