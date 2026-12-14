# golang:1.27-alpine (multi-arch manifest list)
FROM golang:1.27-alpine@sha256:116c17d8c68fa18fe4d06e6701246279c4640780f2b45d91282fa33b3bc8e3b1 AS build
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
