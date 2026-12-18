package version

import (
	"runtime"
	"strings"
	"testing"
)

func TestIsDev(t *testing.T) {
	old := Version
	defer func() { Version = old }()
	for _, v := range []string{"dev", "", "0.3.0", "master"} {
		Version = v
		if !IsDev() {
			t.Errorf("IsDev(%q)=false want true", v)
		}
	}
	for _, v := range []string{"v0.3.0", "v1.0.0-rc.1"} {
		Version = v
		if IsDev() {
			t.Errorf("IsDev(%q)=true want false", v)
		}
	}
}

func TestPlatformAndAssetName(t *testing.T) {
	want := runtime.GOOS + "/" + runtime.GOARCH
	if Platform() != want {
		t.Fatalf("Platform()=%q want %q", Platform(), want)
	}
	asset := AssetName()
	if !strings.HasPrefix(asset, "cordloom-") {
		t.Fatalf("AssetName()=%q", asset)
	}
	if runtime.GOOS == "windows" && !strings.HasSuffix(asset, ".exe") {
		t.Fatalf("windows asset missing .exe: %q", asset)
	}
}
