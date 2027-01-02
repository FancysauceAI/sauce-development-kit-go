package agent

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strings"
)

const collector = "dist/agents/claude-code/collect.mjs"
const collectorArg = "${CLAUDE_PLUGIN_ROOT}/" + collector

const goLauncher = "bin/fancysauce"
const claudeGoCommand = `bash "${CLAUDE_PLUGIN_ROOT}/bin/fancysauce" collect --agent claude-code`

// The launcher silently skips platforms without a bundled collector.
func checkGoBundle(root string) error {
	exe := "fancysauce"
	if runtime.GOOS == "windows" {
		exe += ".exe"
	}
	for _, name := range []string{goLauncher, filepath.Join("bin", runtime.GOOS+"-"+runtime.GOARCH, exe)} {
		if err := checkCollector(root, name); err != nil {
			return err
		}
	}
	return nil
}

func checkCollector(root, name string) error {
	path := filepath.Join(root, name)
	entry, err := filepath.EvalSymlinks(path)
	if err != nil || entry != path {
		return errors.New("agent: missing or redirected collector")
	}
	info, err := os.Stat(entry)
	if err != nil || !info.Mode().IsRegular() {
		return errors.New("agent: expected collector file")
	}
	return nil
}

var pluginName = regexp.MustCompile(`^fancysauce-savings(-nightly|-preview|-staging)?$`)

type hookGroup struct {
	Matcher string
	Hooks   []struct {
		Type, Command string
		Args          []string
	}
}

type staged struct{ Name, Path string }

func stage(dir string, requireStop bool) (staged, error) {
	var plugin staged
	if dir == "" {
		return plugin, errors.New("agent: missing Claude plugin directory")
	}
	root, err := filepath.Abs(dir)
	if err != nil {
		return plugin, err
	}
	root, err = filepath.EvalSymlinks(root)
	if err != nil {
		return plugin, err
	}
	file, err := os.Open(filepath.Join(root, ".claude-plugin", "plugin.json"))
	if err != nil {
		return plugin, err
	}
	defer file.Close()
	var manifest struct {
		Name  string
		Hooks map[string][]hookGroup
	}
	if err = json.NewDecoder(io.LimitReader(file, 1<<20)).Decode(&manifest); err != nil || !pluginName.MatchString(manifest.Name) {
		return plugin, errors.New("agent: expected a FancyTab Claude manifest")
	}
	selected := map[string]any{}
	var folder string
	for event, groups := range manifest.Hooks {
		for _, group := range groups {
			if group.Matcher != "" {
				continue
			}
			for _, hook := range group.Hooks {
				if hook.Type != "command" {
					continue
				}
				command := map[string]any{"type": "command", "command": hook.Command}
				var dir string
				switch {
				case hook.Command == "node" && slices.Equal(hook.Args, []string{collectorArg}):
					dir = "dist"
					command["args"] = []string{collectorArg}
				case hook.Command == claudeGoCommand && len(hook.Args) == 0:
					dir = "bin"
				default:
					continue
				}
				if folder != "" && folder != dir {
					return plugin, errors.New("agent: inconsistent Claude collector formats")
				}
				folder = dir
				selected[event] = []any{map[string]any{"hooks": []any{command}}}
			}
		}
	}
	if selected["SessionStart"] == nil || selected["UserPromptSubmit"] == nil || (requireStop && selected["Stop"] == nil) {
		return plugin, errors.New("agent: missing Claude factory hooks")
	}
	if folder == "bin" {
		err = checkGoBundle(root)
	} else {
		err = checkCollector(root, collector)
	}
	if err != nil {
		return plugin, err
	}
	data, err := json.Marshal(map[string]any{"name": manifest.Name, "hooks": selected})
	if err != nil {
		return plugin, err
	}
	tmp, err := os.MkdirTemp("", "factory-plugin-")
	if err != nil {
		return plugin, err
	}
	defer func() {
		if plugin.Path == "" {
			os.RemoveAll(tmp)
		}
	}()
	if err = os.Symlink(filepath.Join(root, folder), filepath.Join(tmp, folder)); err != nil {
		return plugin, err
	}
	if err = os.Mkdir(filepath.Join(tmp, ".claude-plugin"), 0700); err != nil {
		return plugin, err
	}
	if err = os.WriteFile(filepath.Join(tmp, ".claude-plugin", "plugin.json"), data, 0600); err != nil {
		return plugin, err
	}
	path, err := filepath.EvalSymlinks(tmp)
	if err != nil {
		return plugin, err
	}
	plugin = staged{manifest.Name, path}
	return plugin, nil
}

type claudePlugin struct {
	Name, Path, Source string
}

var unsafePluginChar = regexp.MustCompile(`[^a-zA-Z0-9_-]`)

func (c claudeSession) collector(plugins []claudePlugin) claudePlugin {
	var found claudePlugin
	for _, p := range plugins {
		if !pluginName.MatchString(p.Name) {
			continue
		}
		if found.Name != "" || p.Path == "" || (c.plugin.Path != "" && c.plugin != (staged{p.Name, p.Path})) {
			return claudePlugin{} // Ambiguous or unexpected collector.
		}
		if p.Source == "" {
			p.Source = p.Name + "@inline"
			// Older init frames may only report a marketplace cache path.
			dir := filepath.Dir(p.Path)
			market := filepath.Dir(dir)
			if filepath.Base(dir) == p.Name && filepath.Base(filepath.Dir(market)) == "cache" {
				p.Source = p.Name + "@" + filepath.Base(market)
			}
		}
		if !strings.HasPrefix(p.Source, p.Name+"@") || p.Source == p.Name+"@" {
			return claudePlugin{}
		}
		found = p
	}
	return found
}

// Only an explicitly requested local collector needs a preflight. Avoid
// shadowing an installed collector with a second, inline installation.
func (a Claude) installed(ctx context.Context, env []string) (bool, error) {
	binary := a.Executable
	if binary == "" {
		binary = "claude"
	}
	args := []string{"plugin", "list", "--json"}
	if a.SettingSources != nil {
		args = append([]string{"--setting-sources", strings.Join(a.SettingSources, ",")}, args...)
	}
	cmd := exec.CommandContext(ctx, binary, args...)
	cmd.Dir, cmd.Env = a.Dir, a.environment(env)
	data, err := cmd.Output()
	if err != nil {
		return false, err
	}
	var plugins []struct {
		ID      string
		Enabled bool
	}
	if err := json.Unmarshal(data, &plugins); err != nil {
		return false, err
	}
	for _, p := range plugins {
		name, _, _ := strings.Cut(p.ID, "@")
		if p.Enabled && pluginName.MatchString(name) {
			return true, nil
		}
	}
	return false, nil
}

func collectorFolder(path string) bool {
	file, err := os.Open(filepath.Join(path, ".claude-plugin", "plugin.json"))
	if err != nil {
		return false
	}
	defer file.Close()
	var manifest struct{ Name string }
	return json.NewDecoder(io.LimitReader(file, 1<<20)).Decode(&manifest) == nil && pluginName.MatchString(manifest.Name)
}
