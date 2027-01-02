package agent

import (
	"encoding/json"
	"errors"
	"path/filepath"
	"regexp"
	"strings"

	fs "github.com/FancysauceAI/sauce-development-kit-go"
)

var pluginID = regexp.MustCompile(`^fancysauce-savings(-nightly|-preview|-staging)?@[a-z0-9._-]+$`)

var managedName = regexp.MustCompile(`^fancysauce(-nightly|-preview|-staging)?\.sh$`)
var managedPath = regexp.MustCompile(`^/[a-zA-Z0-9_./+-]+$`)

const codexLauncher = `bash "${CLAUDE_PLUGIN_ROOT}/bin/fancysauce" collect --agent codex`
const codexLauncherGuard = `[ -x "${CLAUDE_PLUGIN_ROOT}/bin/fancysauce" ] || exit 0; exec `

type codexCollector struct {
	sessionFlags    bool
	plugin, managed string
	requireStop     bool
	home            string
	job             fs.Job
}

func (c codexCollector) valid() bool {
	if c.sessionFlags {
		return c.plugin == "" && c.managed == ""
	}
	if c.managed == "" {
		return pluginID.MatchString(c.plugin)
	}
	return c.plugin == "" && managedPath.MatchString(c.managed) && filepath.Clean(c.managed) == c.managed && c.managed != "/"
}

type hook struct {
	Source, SourcePath, EventName, PluginID         string
	HandlerType, Command, Matcher                   string
	TrustStatus, Status, CurrentHash, ExecutionMode string
	DisplayOrder                                    int
	Enabled, Async, IsManaged                       bool
}

type codexReply struct {
	Config *struct {
		Servers   map[string]json.RawMessage `json:"mcp_servers"`
		Workspace json.RawMessage            `json:"sandbox_workspace_write"`
	}
	Model, ModelProvider string
	Thread               struct{ ID, Path string }
	Turn                 struct{ ID string }
	Data                 []struct {
		Hooks  []hook
		Errors []json.RawMessage
	}
}

func (c codexCollector) matches(h hook) bool {
	if c.sessionFlags {
		return h.Source == "sessionFlags" && h.TrustStatus == "trusted" && h.PluginID == "" && !h.IsManaged
	}
	if c.managed != "" {
		switch h.Source {
		case "system", "mdm", "cloudRequirements", "cloudManagedConfig", "legacyManagedConfigFile", "legacyManagedConfigMdm":
			return h.PluginID == "" && h.IsManaged && h.TrustStatus == "managed"
		}
		return false
	}
	return h.Source == "plugin" && h.PluginID == c.plugin && (h.TrustStatus == "trusted" || h.TrustStatus == "managed")
}

func (c codexCollector) command(h hook) bool {
	if c.sessionFlags {
		return strings.TrimPrefix(h.Command, codexLauncherGuard) == codexLauncher
	}
	if c.managed != "" {
		event := strings.ToUpper(h.EventName[:1]) + h.EventName[1:]
		return h.Command == c.managed+" "+event
	}
	root := filepath.Dir(h.SourcePath)
	if h.Command == `node "`+filepath.Join(root, "dist/agents/codex/collect.mjs")+`"` {
		return true
	}
	return h.Command == codexLauncher ||
		h.Command == `bash "`+filepath.Join(root, goLauncher)+`" collect --agent codex`
}

func (r codexReply) required(collector codexCollector) (map[string]hook, error) {
	if len(r.Data) != 1 {
		return nil, errors.New("agent: cannot verify Codex hooks")
	}
	// Prefer a trusted collector pinned for this launch, independent of
	// list order. Verify the complete set from that source alone below.
	flags := codexCollector{sessionFlags: true, requireStop: collector.requireStop}
	for _, h := range r.Data[0].Hooks {
		if h.EventName == "sessionStart" && h.Enabled && flags.matches(h) && flags.command(h) {
			collector = flags
			break
		}
	}
	if !collector.sessionFlags && collector.plugin == "" && collector.managed == "" {
		for _, h := range r.Data[0].Hooks {
			if !h.Enabled {
				continue
			}
			candidate := codexCollector{}
			if h.Source == "plugin" && pluginID.MatchString(h.PluginID) {
				candidate.plugin = h.PluginID
			} else {
				path, _, _ := strings.Cut(h.Command, " ")
				candidate.managed = path
				if h.EventName != "sessionStart" || !managedName.MatchString(filepath.Base(path)) || !candidate.valid() || !candidate.matches(h) || !candidate.command(h) {
					continue
				}
			}
			if collector.valid() && (collector.plugin != candidate.plugin || collector.managed != candidate.managed) {
				return nil, errors.New("agent: ambiguous Codex collector")
			}
			collector.plugin, collector.managed = candidate.plugin, candidate.managed
		}
	}
	if !collector.valid() {
		return nil, errors.New("agent: cannot verify Codex hooks")
	}
	found := map[string]hook{}
	for _, h := range r.Data[0].Hooks {
		if h.EventName != "sessionStart" && h.EventName != "userPromptSubmit" && !(collector.requireStop && h.EventName == "stop") {
			continue
		}
		if collector.sessionFlags {
			if h.Source != "sessionFlags" || !collector.command(h) {
				continue
			}
		} else if collector.managed != "" {
			if !strings.HasPrefix(h.Command, collector.managed+" ") {
				continue
			}
		} else if h.Source != "plugin" || h.PluginID != collector.plugin {
			continue
		}
		if !collector.matches(h) {
			return nil, errors.New("agent: untrusted Codex hook, check the worker policy or /hooks")
		}
		if _, ok := found[h.EventName]; ok || !filepath.IsAbs(h.SourcePath) || !h.Enabled || h.Async || h.Matcher != "" || h.HandlerType != "command" || !collector.command(h) {
			return nil, errors.New("agent: incompatible Codex hook")
		}
		found[h.EventName] = h
	}
	if found["sessionStart"].Command == "" || found["userPromptSubmit"].Command == "" || (collector.requireStop && found["stop"].Command == "") {
		return nil, errors.New("agent: missing Codex factory hooks")
	}
	start := found["sessionStart"]
	for _, h := range found {
		if h.Source != start.Source || h.SourcePath != start.SourcePath || (collector.plugin != "" && h.Command != start.Command) {
			return nil, errors.New("agent: inconsistent Codex hook sources")
		}
	}
	for _, problem := range r.Data[0].Errors {
		var item struct{ Path string }
		if json.Unmarshal(problem, &item) != nil || item.Path == "" || item.Path == start.SourcePath {
			return nil, errors.New("agent: invalid Codex collector configuration")
		}
	}
	return found, nil
}
