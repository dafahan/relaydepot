FROM golang:1.25-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /hookdepot .

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /hookdepot /hookdepot
ENV HOOKDEPOT_DB=/data/hookdepot.db
EXPOSE 8080 8081
ENTRYPOINT ["/hookdepot"]
CMD ["serve"]
