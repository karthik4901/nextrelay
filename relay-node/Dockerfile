FROM golang:1.22-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
COPY . .
RUN CGO_ENABLED=0 go build -o /nextrelay-node ./relay-node/cmd/node

FROM alpine:3.20
COPY --from=build /nextrelay-node /usr/local/bin/nextrelay-node
EXPOSE 8090
ENTRYPOINT ["/usr/local/bin/nextrelay-node"]
