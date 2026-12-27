FROM node:22-alpine AS frontend
WORKDIR /app/frontend
COPY frontend/package.json frontend/package-lock.json ./
RUN npm ci
COPY frontend/ ./
RUN npm run build

FROM golang:1.23.4-alpine AS build
WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download
COPY . .
COPY --from=frontend /app/internal/web/static/dist ./internal/web/static/dist
RUN CGO_ENABLED=0 go build -trimpath -o /pulseim ./cmd/pulseim

FROM alpine:3.21
RUN addgroup -S pulse && adduser -S pulse -G pulse
COPY --from=build /pulseim /usr/local/bin/pulseim
USER pulse
ENV PULSE_ADDR=0.0.0.0:8080
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/pulseim"]
