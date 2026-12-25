FROM golang:1.27-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /ripwinkle ./cmd/ripwinkle

FROM alpine:3
RUN adduser -D -u 10001 ripwinkle && install -d -o ripwinkle /var/lib/ripwinkle
COPY --from=build /ripwinkle /usr/local/bin/ripwinkle
USER ripwinkle
ENV RIPWINKLE_ADDR=0.0.0.0:7233 RIPWINKLE_SPOOL=/var/lib/ripwinkle/spool
EXPOSE 7233
ENTRYPOINT ["ripwinkle"]
CMD ["serve"]
