FROM golang:1.27-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /stepwell ./cmd/stepwell

FROM alpine:3
RUN adduser -D -u 10001 stepwell && install -d -o stepwell /var/lib/stepwell
COPY --from=build /stepwell /usr/local/bin/stepwell
USER stepwell
ENV STEPWELL_ADDR=0.0.0.0:7233 STEPWELL_SPOOL=/var/lib/stepwell/spool
EXPOSE 7233
ENTRYPOINT ["stepwell"]
CMD ["serve"]
