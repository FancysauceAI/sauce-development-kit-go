package fancysauce

import (
	"context"
	"fmt"
	"maps"
	"math"
	"math/big"
	"strings"
	"sync"
	"testing"
)

func TestAttributionNormalization(t *testing.T) {
	var warnings []string
	c := &Client{warnings: make(map[string]bool), diagnostic: func(msg string) { warnings = append(warnings, msg) }}
	long := strings.Repeat("🙂", 101)
	values := Attribution{
		" Customer ": " acme ", "customer": "duplicate", "cost_center": 42,
		"seq": big.NewInt(9007199254740993), "flag": false, "limit": 1e-7, "ratio": float32(0.1),
		"long": long, "member": long, "conversation": long, "missing": nil,
		"blank": "  ", "invalid": math.NaN(), "infinite": math.Inf(-1),
		"gen_ai.system": "private", "user.id": "private", "fancysauce.bad": "private",
		"invalid key": "private", strings.Repeat("a", 41): true, "data": []string{"private"},
	}
	ctx := c.Attribute(t.Context(), values)
	ctx = c.Metadata(ctx, Attribution{"Member": long, "conversation": "meta", "Trace_Type": " test "})
	want := map[string]any{
		"fancysauce.attribution.customer":    "acme",
		"fancysauce.attribution.cost-center": "42",
		"fancysauce.attribution.seq":         "9007199254740993",
		"fancysauce.attribution.flag":        "false",
		"fancysauce.attribution.limit":       "1e-7",
		"fancysauce.attribution.ratio":       "0.1",
		"fancysauce.attribution.long":        strings.Repeat("🙂", 100),
		"fancysauce.metadata.member":         strings.Repeat("🙂", 100),
		"fancysauce.metadata.conversation":   "meta",
		"fancysauce.metadata.trace-type":     "test",
	}
	if got := c.attribution(ctx); !maps.Equal(got, want) {
		t.Fatalf("unexpected normalized attributes: %v", got)
	}
	count := len(warnings)
	c.Attribute(ctx, values)
	if count == 0 || len(warnings) != count || strings.Contains(strings.Join(warnings, " "), "private") {
		t.Fatalf("unsafe or repeated warnings: %v", warnings)
	}
}

func TestAttributionScopePrecedence(t *testing.T) {
	c := new(Client)
	c.defaults = c.normalizeAttribution(Attribution{"project": "base", "member": "Dev@EXAMPLE.com"})
	parent := c.Attribute(t.Context(), Attribution{"project": "outer", "conversation": "thread"})
	input := Attribution{"project": "inner", "member": "user-1"}
	child := c.Metadata(c.Attribute(parent, input), Attribution{"channel": "queue"})
	input["project"] = "mutated"
	override := c.Override(child, Attribution{"project": "call"})
	opts := []Attribution{{"project": "provider"}}
	const key = "fancysauce.attribution.project"
	for want, ctx := range map[string]context.Context{
		"base":     c.EndAttribution(child, " Project "),
		"outer":    parent,
		"inner":    child,
		"provider": c.withProviderDefaults(child, opts),
		"call":     c.withProviderDefaults(override, opts),
	} {
		if got := c.attribution(ctx)[key]; got != want {
			t.Fatalf("project = %v, want %s", got, want)
		}
	}
	got := c.attribution(child)
	if got["user.email"] != nil || got["user.id"] != "user-1" || got["session.id"] != "thread" || got["gen_ai.conversation.id"] != "thread" {
		t.Fatalf("identity not replaced atomically: %v", got)
	}
	replaced := c.attribution(c.ReplaceAttribution(override, Attribution{"project": "new"}))
	if replaced[key] != "new" || replaced["fancysauce.metadata.channel"] != "queue" || replaced["session.id"] != nil || replaced["user.id"] != nil {
		t.Fatal(replaced)
	}
	reset := c.attribution(c.EndAttribution(override))
	if !maps.Equal(reset, map[string]any{key: "base", "user.email": "dev@example.com"}) {
		t.Fatal(reset)
	}
	if len(new(Client).attribution(child)) != 0 {
		t.Fatal("attribution crossed client boundary")
	}
}

func TestAttributionIsolation(t *testing.T) {
	c := new(Client)
	parent := c.Attribute(t.Context(), Attribution{"environment": "demo"})
	var group sync.WaitGroup
	for i := range 32 {
		group.Add(1)
		go func() {
			defer group.Done()
			value := fmt.Sprintf("tenant-%d", i)
			scoped := c.Attribute(parent, Attribution{"tenant": value})
			if c.attribution(scoped)["fancysauce.attribution.tenant"] != value {
				t.Error("crossed concurrent scopes")
			}
		}()
	}
	group.Wait()
	if len(c.attribution(parent)) != 1 {
		t.Fatal("parent changed")
	}
}
