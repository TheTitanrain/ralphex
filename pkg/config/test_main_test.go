package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestMain(m *testing.M) {
	dir, err := os.MkdirTemp("", "ralphex-config-test-")
	if err == nil {
		_ = os.Setenv("USERPROFILE", dir)
		_ = os.Setenv("HOME", dir)
		_ = os.Setenv("RALPHEX_CONFIG_DIR", filepath.Join(dir, ".config", "ralphex"))
		volume := filepath.VolumeName(dir)
		if volume != "" {
			homePath := strings.TrimPrefix(dir, volume)
			if homePath == "" {
				homePath = string(os.PathSeparator)
			}
			_ = os.Setenv("HOMEDRIVE", volume)
			_ = os.Setenv("HOMEPATH", homePath)
		}
	}
	code := m.Run()
	if err == nil {
		_ = os.RemoveAll(dir)
	}
	os.Exit(code)
}
