# syntax=docker/dockerfile:1

# The build stage runs on the builder's own architecture and cross-compiles,
# so a multi-platform build needs no emulation.
FROM --platform=$BUILDPLATFORM golang:1.27-alpine AS build
ARG TARGETOS
ARG TARGETARCH
ARG VERSION=dev
WORKDIR /src
# What is copied here is what the image is built from. hack/version.sh has
# the same list (SOURCES): the version of a development build moves when one
# of these changes, and CI builds an image only then.
COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download
COPY cmd cmd
COPY internal internal
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH \
    go build -trimpath -ldflags "-s -w -X main.version=${VERSION}" -o /out/jeblog ./cmd/jeblog

# distroless/static: CA certificates and time zones, no shell, runs as nonroot (65532).
FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/jeblog /jeblog
EXPOSE 8080
ENTRYPOINT ["/jeblog"]
