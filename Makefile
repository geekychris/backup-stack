.PHONY: check build test test-offsite vet fmt

# Pure Go everywhere (modernc.org/sqlite needs no cgo); the image is static.
export CGO_ENABLED = 0

check: fmt vet build test

build:
	go build ./...

test:
	go test ./...

# The off-site tests need a real restic (they run it against an in-process
# SFTP server); without it they skip, here they must run. RESTIC=/path/to/restic
# if it is not on PATH.
test-offsite:
	BACKUP_TEST_REQUIRE_RESTIC=1 $(if $(RESTIC),BACKUP_TEST_RESTIC=$(RESTIC)) go test -count=1 ./internal/offsite/... ./internal/sync/... ./internal/httpapi/... ./internal/webui/...

vet:
	go vet ./...

fmt:
	@test -z "$$(gofmt -l . | grep -v '^vendor/')" || (gofmt -l . && exit 1)
