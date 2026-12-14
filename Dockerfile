FROM golang:1.24-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/ ./cmd/...

FROM alpine:3.20
RUN adduser -D -u 10001 app
COPY --from=build /out/ingestd /out/loadgen /usr/local/bin/
USER app
EXPOSE 8080
ENTRYPOINT ["ingestd"]
