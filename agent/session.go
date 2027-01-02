package agent

import (
	"encoding/json"
	"errors"
	"io"
	iofs "io/fs"
	"os"
	"path/filepath"
	"regexp"
	"sync"

	fs "github.com/FancysauceAI/sauce-development-kit-go"
)

var sessionName = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,255}$`)
var collectorData = regexp.MustCompile(`^fancysauce-savings(-nightly|-preview|-staging)?(-[a-zA-Z0-9_.-]+)?$`)

// A fresh session creates a directory. For a resume, remember the regular
// files before starting the CLI and require a new or rewritten file.
type sessionProof struct {
	session string
	before  map[string]os.FileInfo
	invalid bool
}

var resuming sync.Map

func beginResume(home, id string) (sessionProof, func(), error) {
	canonical, err := filepath.EvalSymlinks(home)
	if err != nil {
		canonical = home
	}
	key := filepath.Join(canonical, id)
	if _, busy := resuming.LoadOrStore(key, true); busy {
		return sessionProof{}, nil, errors.New("agent: session already resuming")
	}
	before := map[string]os.FileInfo{}
	_, err = scanSession(fs.Job{}, home, id, before)
	return sessionProof{session: id, before: before, invalid: err != nil}, func() { resuming.Delete(key) }, nil
}

func sessionInstall(job fs.Job, home, session string) string {
	id, _ := scanSession(job, home, session, nil)
	return id
}

func (p sessionProof) installation(job fs.Job, home, session string) string {
	if p.session == "" {
		return sessionInstall(job, home, session)
	}
	if p.invalid || p.session != session {
		return ""
	}
	now := map[string]os.FileInfo{}
	id, err := scanSession(job, home, session, now)
	if err != nil {
		return ""
	}
	for path, info := range now {
		old := p.before[path]
		if old == nil || !os.SameFile(old, info) || old.Size() != info.Size() || !old.ModTime().Equal(info.ModTime()) {
			return id
		}
	}
	return ""
}

func scanSession(job fs.Job, home, session string, files map[string]os.FileInfo) (string, error) {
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
	var match string
	for _, entry := range entries {
		if !entry.IsDir() || !collectorData.MatchString(entry.Name()) {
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
		if err != nil || !info.IsDir() || match != "" {
			folder.Close()
			return "", os.ErrInvalid
		}
		match = entry.Name()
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
						files[match+"/"+name] = info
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
	if match == "" {
		return "", nil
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
