.PHONY: preflight tf-plan tf-apply render-manifests validate-manifests \
        fmt-backend test-backend test-frontend test-e2e build-images publish-images \
        deploy-gke verify-live compose-config cleanup-gke tf-destroy

preflight:
	./scripts/preflight.sh

tf-plan:
	./scripts/tf-plan.sh

tf-apply:
	./scripts/tf-apply.sh

render-manifests:
	./scripts/render-manifests.sh

validate-manifests:
	./scripts/validate-manifests.sh

fmt-backend:
	cd backend && gofmt -w .

test-backend:
	cd backend && test -z "$$(gofmt -l .)" && go vet ./... && go test -count=1 -v -race ./...

test-frontend:
	cd frontend && pnpm run typecheck && pnpm run lint && pnpm test && pnpm run build

test-e2e:
	cd frontend && pnpm run test:e2e

compose-config:
	docker compose config -q

build-images:
	./scripts/build-images.sh

publish-images:
	./scripts/publish-images.sh

deploy-gke:
	./scripts/deploy-gke.sh

verify-live:
	./scripts/verify-live.sh

cleanup-gke:
	./scripts/cleanup-gke.sh

tf-destroy:
	./scripts/tf-destroy.sh
