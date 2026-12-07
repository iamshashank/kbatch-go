package scripts

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func rubyLuaDir() string {
	if d := os.Getenv("KBATCH_RUBY_DIR"); d != "" {
		return filepath.Join(d, "lib", "kbatch", "lua")
	}
	return filepath.Join("..", "..", "kbatch-ruby", "lib", "kbatch", "lua")
}

// TestLuaParityWithRuby guarantees kbatch-ruby executes byte-identical state machines.
// KBATCH_SYNC_LUA=1 rewrites the Ruby copies from this repo instead of failing.
func TestLuaParityWithRuby(t *testing.T) {
	dir := rubyLuaDir()
	if _, err := os.Stat(filepath.Dir(dir)); err != nil {
		t.Skipf("kbatch-ruby checkout not found at %s", filepath.Dir(dir))
	}
	sync := os.Getenv("KBATCH_SYNC_LUA") == "1"
	if sync {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	for _, name := range SharedWithRuby {
		goSrc := []byte(Source(name))
		path := filepath.Join(dir, name+".lua")
		if sync {
			if err := os.WriteFile(path, goSrc, 0o644); err != nil {
				t.Fatal(err)
			}
			continue
		}
		rbSrc, err := os.ReadFile(path)
		if err != nil {
			t.Errorf("%s missing in kbatch-ruby (run make sync-lua): %v", name, err)
			continue
		}
		if !bytes.Equal(goSrc, rbSrc) {
			t.Errorf("%s.lua drifted between kbatch-go and kbatch-ruby (run make sync-lua)", name)
		}
	}
}

func TestAllScriptsCompile(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	defer rdb.Close()
	names := Names()
	if len(names) < 18 {
		t.Fatalf("expected all embedded scripts, got %v", names)
	}
	for _, name := range names {
		if _, err := rdb.ScriptLoad(context.Background(), Source(name)).Result(); err != nil {
			t.Errorf("%s does not compile: %v", name, err)
		}
	}
}
