package update

import "testing"

func TestParseSemver(t *testing.T) {
	cases := []struct {
		in      string
		wantErr bool
	}{
		{"v1.2.3", false},
		{"1.2.3", false},
		{"v0.0.1", false},
		{"v1.2.3-rc.1", false},
		{"v1.2.3+build.5", false},
		{"", true},
		{"v1.2", true},
		{"v1.2.3.4", true},
		{"latest", true},
		{"v01.2.3", false}, // tolerated: numeric compare still works
	}
	for _, c := range cases {
		_, err := ParseSemver(c.in)
		if (err != nil) != c.wantErr {
			t.Errorf("ParseSemver(%q) err=%v wantErr=%v", c.in, err, c.wantErr)
		}
	}
}

func TestCompareSemver(t *testing.T) {
	cases := []struct {
		a, b string
		want int
	}{
		{"v0.3.0", "v0.3.0", 0},
		{"v0.3.1", "v0.3.0", 1},
		{"v0.3.0", "v0.3.1", -1},
		{"v0.10.0", "v0.9.9", 1},
		{"v1.0.0", "v0.99.99", 1},
		{"v0.3.0-rc.1", "v0.3.0", -1}, // pre-release < release
		{"v0.3.0-rc.1", "v0.3.0-rc.2", -1},
		{"v0.3.0-alpha", "v0.3.0-1", 1}, // numeric < alphanumeric
		{"v0.3.0+build", "v0.3.0", 0},   // build metadata ignored
		{"1.2.3", "v1.2.4", -1},         // v prefix optional
	}
	for _, c := range cases {
		got, err := CompareSemver(c.a, c.b)
		if err != nil {
			t.Fatalf("CompareSemver(%q,%q): %v", c.a, c.b, err)
		}
		if got != c.want {
			t.Errorf("CompareSemver(%q,%q)=%d want %d", c.a, c.b, got, c.want)
		}
	}
}

func TestIsNewerVersion(t *testing.T) {
	cases := []struct {
		candidate, current string
		want               bool
	}{
		{"v0.4.0", "v0.3.0", true},
		{"v0.3.0", "v0.3.0", false},      // equal → no downgrade/ reinstall
		{"v0.2.9", "v0.3.0", false},      // downgrade refused
		{"v0.4.0-rc.1", "v0.3.0", false}, // pre-release never auto-installs
		{"nightly", "v0.3.0", false},     // unparseable refused
		{"v0.4.0", "dev", false},         // dev current never matches (guarded upstream too)
	}
	for _, c := range cases {
		if got := IsNewerVersion(c.candidate, c.current); got != c.want {
			t.Errorf("IsNewerVersion(%q,%q)=%v want %v", c.candidate, c.current, got, c.want)
		}
	}
}
