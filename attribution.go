package fancysauce

import (
	"context"
	"encoding/json"
	"log"
	"maps"
	"math/big"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"
)

// Attribution accepts strings, booleans, integers and finite floating-point values.
// Keys are normalized to lowercase registry slugs. When multiple keys normalize
// to the same slug, the first valid key in lexical order wins.
type Attribution map[string]any

type attributionKey struct{ client *Client }

type attributionScope struct {
	values, metadata, overrides Attribution
}

func (c *Client) scope(ctx context.Context) attributionScope {
	s, _ := ctx.Value(attributionKey{c}).(attributionScope)
	return s
}

func mergeAttribution(base, extra Attribution) Attribution {
	next := make(Attribution, len(base)+len(extra))
	maps.Copy(next, base)
	maps.Copy(next, extra)
	return next
}

// Attribute adds a nested scope without modifying ctx or the caller's map.
// Pass the returned context to provider calls, including calls in other goroutines.
func (c *Client) Attribute(ctx context.Context, values Attribution) context.Context {
	s := c.scope(ctx)
	s.values = mergeAttribution(s.values, c.normalizeAttribution(values))
	return context.WithValue(ctx, attributionKey{c}, s)
}

// Metadata adds descriptive fields. Even member and conversation stay metadata.
func (c *Client) Metadata(ctx context.Context, values Attribution) context.Context {
	s := c.scope(ctx)
	s.metadata = mergeAttribution(s.metadata, c.normalizeBag(values, true))
	return context.WithValue(ctx, attributionKey{c}, s)
}

// Override adds per-call values that take precedence over provider defaults.
// Use the returned context only for the call that needs them.
func (c *Client) Override(ctx context.Context, values Attribution) context.Context {
	s := c.scope(ctx)
	s.overrides = mergeAttribution(s.overrides, c.normalizeAttribution(values))
	return context.WithValue(ctx, attributionKey{c}, s)
}

// EndAttribution removes scoped category keys, restoring any defaults. With no
// keys it also clears metadata, identity fields and per-call overrides.
func (c *Client) EndAttribution(ctx context.Context, keys ...string) context.Context {
	var s attributionScope
	if len(keys) > 0 {
		s = c.scope(ctx)
		s.values = maps.Clone(s.values)
		s.overrides = maps.Clone(s.overrides)
		for _, key := range keys {
			key = attributionSlug(key)
			if key != "member" && key != "conversation" {
				delete(s.values, key)
				delete(s.overrides, key)
			}
		}
	}
	return context.WithValue(ctx, attributionKey{c}, s)
}

// ReplaceAttribution replaces scoped identities, categories and overrides while preserving metadata.
func (c *Client) ReplaceAttribution(ctx context.Context, values Attribution) context.Context {
	s := attributionScope{values: c.normalizeAttribution(values), metadata: c.scope(ctx).metadata}
	return context.WithValue(ctx, attributionKey{c}, s)
}

func (c *Client) withProviderDefaults(ctx context.Context, opts []Attribution) context.Context {
	for _, values := range opts {
		ctx = c.Attribute(ctx, values)
	}
	return ctx
}

var (
	slugPattern  = regexp.MustCompile(`^[a-z0-9-]{1,40}$`)
	emailPattern = regexp.MustCompile(`^[^@\s]+@[^@\s]+\.[^@\s]+$`)
)

func attributionSlug(key string) string {
	return strings.ReplaceAll(strings.ToLower(strings.TrimSpace(key)), "_", "-")
}

func (c *Client) normalizeAttribution(values Attribution) Attribution {
	return c.normalizeBag(values, false)
}

func (c *Client) normalizeBag(values Attribution, metadata bool) Attribution {
	if len(values) == 0 {
		return nil
	}
	out := make(Attribution, len(values))
	for _, raw := range slices.Sorted(maps.Keys(values)) {
		key := attributionSlug(raw)
		switch {
		case !slugPattern.MatchString(key):
			c.warn("invalid attribution key " + strconv.QuoteToASCII(key[:min(len(key), 64)]))
			continue
		case out[key] != nil:
			c.warn("duplicate attribution key: " + key)
			continue
		}
		value := attributionValue(values[raw])
		if value == "" || !utf8.ValidString(value) {
			c.warn("empty or invalid attribution value for " + key)
			continue
		}
		if prefix := cappedValue(value); len(prefix) < len(value) {
			if !metadata && (key == "member" || key == "conversation") {
				c.warn("overlong attribution identity for " + key)
				continue
			}
			value = strings.Clone(prefix)
		}
		out[key] = value
	}
	if c.debug {
		log.Printf("fancysauce: normalized keys (metadata=%t) %q", metadata, slices.Sorted(maps.Keys(out)))
	}
	return out
}

// Match the TypeScript SDK's 200 UTF-16 unit limit without splitting a code point.
func cappedValue(value string) string {
	units := 0
	for offset, r := range value {
		units++
		if r > 0xffff {
			units++
		}
		if units > 200 {
			return value[:offset]
		}
	}
	return value
}

func attributionValue(value any) string {
	switch n := value.(type) {
	case *big.Int:
		if n != nil {
			return n.String()
		}
		return ""
	case big.Int:
		return n.String()
	}
	v := reflect.ValueOf(value)
	switch v.Kind() {
	case reflect.String:
		return strings.TrimSpace(v.String())
	case reflect.Bool:
		return strconv.FormatBool(v.Bool())
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return strconv.FormatInt(v.Int(), 10)
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return strconv.FormatUint(v.Uint(), 10)
	case reflect.Float32, reflect.Float64:
		if v.Float() == 0 {
			return "0"
		}
		var number any = v.Float()
		if v.Kind() == reflect.Float32 {
			number = float32(v.Float())
		}
		buf, err := json.Marshal(number)
		if err == nil {
			return string(buf)
		}
	}
	return ""
}

func (c *Client) attribution(ctx context.Context) map[string]any {
	s := c.scope(ctx)
	values := mergeAttribution(c.defaults, s.values)
	maps.Copy(values, s.overrides)
	attrs := make(map[string]any, len(values)+len(s.metadata))
	for key, v := range values {
		switch key {
		case "member":
			member := v.(string)
			if emailPattern.MatchString(member) && strings.IndexFunc(member, unicode.IsSpace) < 0 {
				attrs["user.email"] = strings.ToLower(member)
			} else {
				attrs["user.id"] = member
			}
		case "conversation":
			attrs["gen_ai.conversation.id"] = v
			attrs["session.id"] = v
		default:
			attrs["fancysauce.attribution."+key] = v
		}
	}
	for key, v := range s.metadata {
		attrs["fancysauce.metadata."+key] = v
	}
	return attrs
}
