// Package scripts embeds the Redis Lua state machines shared by Go and Ruby.
//
// The .lua files under lua/ are the single source of truth: kbatch-go embeds them here and
// kbatch-ruby ships byte-identical copies under lib/kbatch/lua/. TestLuaParityWithRuby fails
// if the two ever drift; run `make sync-lua` (or KBATCH_SYNC_LUA=1 go test ./scripts) to copy.
package scripts

import (
	"embed"
	"fmt"
	"sort"
	"strings"
)

//go:embed lua/*.lua
var files embed.FS

// SharedWithRuby lists the scripts kbatch-ruby executes directly (all others are Go-control only).
var SharedWithRuby = []string{
	"ack_batch",
	"acquire_uniq",
	"add_jobs",
	"cancel_batch",
	"checkout_batch",
	"create_batch",
	"delete_batch",
	"mutate_config",
	"rate_limit",
	"release_uniq",
	"renew_leases",
	"seal_batch",
	"spill_outbox",
}

// Source returns the Lua source for name (file lua/<name>.lua). It panics on unknown names
// because a missing script is a build defect, never a runtime condition.
func Source(name string) string {
	b, err := files.ReadFile("lua/" + name + ".lua")
	if err != nil {
		panic(fmt.Sprintf("kbatch: unknown embedded lua script %q", name))
	}
	return string(b)
}

// Names returns every embedded script name, sorted.
func Names() []string {
	entries, _ := files.ReadDir("lua")
	out := make([]string, 0, len(entries))
	for _, e := range entries {
		out = append(out, strings.TrimSuffix(e.Name(), ".lua"))
	}
	sort.Strings(out)
	return out
}
