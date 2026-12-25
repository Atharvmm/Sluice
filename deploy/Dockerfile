FROM golang:1.27.5 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal
ENV CGO_ENABLED=0 GOMAXPROCS=2 GOMEMLIMIT=1200MiB
RUN go build -trimpath -o /out/ ./cmd/source ./cmd/sink ./cmd/maintenance
FROM alpine:3.22
WORKDIR /opt/sluice
COPY --from=build /out/ /usr/local/bin/
COPY contracts contracts/
USER 65532:65532
