# Builds the control-plane daemon (`kbatch control`) and the demo Go worker into one small image.
FROM golang:1.25-bookworm AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -o /out/kbatch ./cmd/kbatch \
 && CGO_ENABLED=0 go build -trimpath -o /out/demo-worker ./examples/demoworker

FROM alpine:3.20
RUN apk add --no-cache ca-certificates tzdata
COPY --from=build /out/ /usr/local/bin/
ENTRYPOINT ["kbatch"]
CMD ["control"]
