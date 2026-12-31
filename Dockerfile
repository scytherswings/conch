# golang:1.27-alpine (multi-arch manifest list)
FROM golang:1.27-alpine@sha256:8a75a689dd0c842764e6df05ff6d8a06fd2c2824f3668352f747bef28e6b39fa AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /conch ./cmd/conch

FROM scratch
COPY --from=build /conch /conch
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
ENTRYPOINT ["/conch"]
CMD ["run", "--config", "/etc/conch/conch.yml"]
