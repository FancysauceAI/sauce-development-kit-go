package agent

import (
	"encoding/json"
	"io"
	iofs "io/fs"
	"os"
	"path/filepath"
	"regexp"

	fs "github.com/FancysauceAI/sauce-development-kit-go"
)

var sessionName = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,255}$`)
var collectorData = regexp.MustCompile(`^fancysauce-savings(-nightly|-preview|-staging)?(-[a-zA-Z0-9_.-]+)?$`)

// SessionStart writes its marker inside the installation that handled this
// session. Neither a plugin listing nor a path supplied by a CLI proves that.
func sessionInstall(job fs.Job, home, session string) string {
	if !sessionName.MatchString(session) || !filepath.IsLocal(session) {
		return ""
	}
	root, err := os.OpenRoot(home)
	if err != nil {
		return ""
	}
	defer root.Close()
	data, err := root.OpenRoot(filepath.Join("plugins", "data"))
	if err != nil {
		return ""
	}
	defer data.Close()
	entries, err := iofs.ReadDir(data.FS(), ".")
	if err != nil {
		return ""
	}
	var match string
	for _, entry := range entries {
		if !entry.IsDir() || !collectorData.MatchString(entry.Name()) {
			continue
		}
		folder, err := data.OpenRoot(entry.Name())
		if err != nil {
			return ""
		}
		info, err := folder.Lstat(filepath.Join("state", "sessions", session))
		folder.Close()
		if os.IsNotExist(err) {
			continue
		}
		if err != nil || !info.IsDir() || match != "" {
			return ""
		}
		match = entry.Name()
	}
	if match == "" {
		return ""
	}
	return job.CollectorInstallID(installID(data, match))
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
