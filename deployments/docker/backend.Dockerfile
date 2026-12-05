FROM golang:1.26.11-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY api api
COPY cmd cmd
COPY internal internal
COPY migrations migrations
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/ ./cmd/...

FROM alpine:3.23
RUN apk upgrade --no-cache && apk add --no-cache ca-certificates && adduser -D -u 10001 nimbus
ARG SERVICE
COPY --from=build /out/${SERVICE} /usr/local/bin/nimbus
ENV GIN_MODE=release
USER 10001
ENTRYPOINT ["/usr/local/bin/nimbus"]
