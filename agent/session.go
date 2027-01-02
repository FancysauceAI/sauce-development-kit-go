package agent

import (
	"encoding/json"
	"errors"
	"io"
	iofs "io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"

	fs "github.com/FancysauceAI/sauce-development-kit-go"
	"github.com/FancysauceAI/sauce-development-kit-go/internal/worker"
)

var sessionName = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,255}$`)
var collectorData = regexp.MustCompile(`^fancysauce-savings(-nightly|-preview|-staging)?(-[a-zA-Z0-9_.-]+)?$`)

// A fresh session creates a directory. For a resume, remember the regular
// files before starting the CLI and require a new or rewritten file.
type sessionProof struct {
	data, plugin string
	launch       *worker.Launch
	session      string
	before       map[string]os.FileInfo
	invalid      bool
}

var resuming sync.Map

func (p *sessionProof) beginResume(home, id string) (func(), error) {
	canonical, err := filepath.EvalSymlinks(home)
	if err != nil {
		canonical = home
	}
	key := filepath.Join(canonical, id)
	if _, busy := resuming.LoadOrStore(key, true); busy {
		return nil, errors.New("agent: session already resuming")
	}
	// The verified plugin ID is known only after launch. Snapshot all
	// candidates unless the caller already chose a specific folder.
	before := map[string]os.FileInfo{}
	_, err = (sessionProof{data: p.data}).scanSession(fs.Job{}, home, id, before)
	p.session, p.before, p.invalid = id, before, err != nil
	return func() { resuming.Delete(key) }, nil
}

func (p sessionProof) installation(job fs.Job, home, session string) string {
	var files map[string]os.FileInfo
	if p.session != "" {
		if p.invalid || p.session != session {
			return ""
		}
		files = make(map[string]os.FileInfo)
	}
	id, _ := p.scanSession(job, home, session, files)
	return id
}

func (p sessionProof) scanSession(job fs.Job, home, session string, files map[string]os.FileInfo) (string, error) {
	if !sessionName.MatchString(session) || !filepath.IsLocal(session) {
		return "", os.ErrInvalid
	}
	dir, err := filepath.EvalSymlinks(filepath.Join(home, "plugins", "data"))
	if os.IsNotExist(err) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	data, err := os.OpenRoot(dir)
	if err != nil {
		return "", err
	}
	defer data.Close()
	entries, err := iofs.ReadDir(data.FS(), ".")
	if err != nil {
		return "", err
	}
	var matches []string
	for _, entry := range entries {
		if !entry.IsDir() || !collectorData.MatchString(entry.Name()) || (p.data != "" && entry.Name() != p.data) {
			continue
		}
		folder, err := data.OpenRoot(entry.Name())
		if err != nil {
			return "", err
		}
		path := filepath.Join("state", "sessions", session)
		info, err := folder.Lstat(path)
		if os.IsNotExist(err) {
			folder.Close()
			continue
		}
		if err != nil || !info.IsDir() {
			folder.Close()
			return "", os.ErrInvalid
		}
		matches = append(matches, entry.Name())
		if files != nil {
			err = iofs.WalkDir(folder.FS(), filepath.ToSlash(path), func(name string, d iofs.DirEntry, err error) error {
				if errors.Is(err, iofs.ErrNotExist) && name != filepath.ToSlash(path) {
					return nil
				}
				if err != nil {
					return err
				}
				if d.Type().IsRegular() {
					// On Go 1.24, DirEntry.Info can resolve relative to the process cwd.
					info, err := folder.Lstat(filepath.FromSlash(name))
					if errors.Is(err, iofs.ErrNotExist) {
						return nil
					} // An atomic rename can remove a temporary file after ReadDir.
					if err != nil {
						return err
					}
					if info.Mode().IsRegular() {
						files[entry.Name()+"/"+name] = info
					}
				}
				return nil
			})
		}
		folder.Close()
		if err != nil {
			return "", err
		}
	}
	if len(matches) == 0 {
		return "", nil
	}
	match := matches[0]
	if len(matches) > 1 {
		match = strings.NewReplacer("@", "-", ".", "-").Replace(p.plugin)
		if !pluginID.MatchString(p.plugin) || !slices.Contains(matches, match) {
			if p.launch != nil {
				p.launch.Ambiguous = matches
			}
			return "", nil
		}
	}
	if p.before != nil {
		changed := false
		for path, info := range files {
			if !strings.HasPrefix(path, match+"/") {
				continue
			}
			old := p.before[path]
			if old == nil || !os.SameFile(old, info) || old.Size() != info.Size() || !old.ModTime().Equal(info.ModTime()) {
				changed = true
				break
			}
		}
		if !changed {
			return "", nil
		}
	}
	return job.CollectorInstallID(installID(data, match)), nil
}

func installID(data *os.Root, name string) string {
	path := filepath.Join(name, "install.json")
	info, err := data.Lstat(path)
	if err != nil || !info.Mode().IsRegular() || info.Size() > 64<<10 {
		return ""
	}
	file, err := data.Open(path)
	if err != nil {
		return ""
	}
	defer file.Close()
	var install struct {
		ID string `json:"install_id"`
	}
	raw, err := io.ReadAll(io.LimitReader(file, (64<<10)+1))
	if err != nil || len(raw) > 64<<10 || json.Unmarshal(raw, &install) != nil {
		return ""
	}
	return install.ID
}
