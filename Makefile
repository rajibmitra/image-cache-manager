# ---
# Makefile
# ---
.PHONY: build push deploy clean test

IMAGE_NAME ?= rajibmi/image-cache-manager
IMAGE_TAG ?= latest

build:
	docker build -t $(IMAGE_NAME):$(IMAGE_TAG) .

push: build
	docker push $(IMAGE_NAME):$(IMAGE_TAG)

deploy:
	kubectl apply -f manifests/

delete:
	kubectl delete -f manifests/

logs:
	kubectl logs -n image-cache-system -l app=image-cache-manager -f

test:
	go test -v ./...

clean:
	kubectl delete namespace image-cache-system

# Local development
dev:
	go run main.go

lint:
	golangci-lint run

# Build for multiple architectures
build-multiarch:
	docker buildx build --platform linux/amd64,linux/arm64 \
		-t $(IMAGE_NAME):$(IMAGE_TAG) \
		--push .