FROM docker.io/library/golang:1.26-alpine AS build
COPY . /src
RUN cd /src && CGO_ENABLED=0 go build -o /booking .

FROM scratch
COPY --from=build /booking /booking
