IMAGE   ?= ghcr.io/jeblog-dev/jeblog
VERSION ?= $(shell hack/version.sh dev 2>/dev/null || echo dev)

.PHONY: build test lint chart image run

build:
	CGO_ENABLED=0 go build -trimpath -ldflags "-X main.version=$(VERSION)" -o bin/jeblog ./cmd/jeblog

test:
	go test -race ./...
	hack/version_test.sh
	hack/image_test.sh

lint:
	@test -z "$$(gofmt -l .)" || (echo "gofmt needed:"; gofmt -l .; exit 1)
	go vet ./...

chart:
	helm lint charts/jeblog
	@for values in charts/jeblog/ci/*.yaml; do \
		helm template jeblog charts/jeblog --namespace jeblog -f $$values >/dev/null || exit 1; \
	done
	hack/helm-repo_test.sh

image:
	docker build --build-arg VERSION=$(VERSION) -t $(IMAGE):$(VERSION) .

# Runs against the cluster of the current kubeconfig context.
CONFIG ?= config.local.yaml
run: build
	bin/jeblog --config $(CONFIG) --namespace default
