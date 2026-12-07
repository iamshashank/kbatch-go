.PHONY: test race integration ui-demo sync-lua build

test:
	go test ./...

race:
	go test -race ./...

# Boots a real single-node KRaft Kafka and a real redis-server (or uses KBATCH_IT_BROKERS /
# KBATCH_IT_REDIS_URL when set) and runs the end-to-end scenarios under ./integration.
integration:
	go test -tags integration -race -count=1 -timeout 30m -v ./integration/...

# Live stack (2 control pods, Go + Ruby workers, steady mixed traffic) with the Web UI on :9393.
ui-demo:
	KBATCH_IT_UI_HOLD=$${HOLD:-15m} go test -tags integration -count=1 -timeout 60m -run TestUIHold -v ./integration/

sync-lua:
	KBATCH_SYNC_LUA=1 go test ./scripts -run TestLuaParityWithRuby -count=1

build:
	go build -o bin/kbatch ./cmd/kbatch
