package update

import (
	"fmt"
	"strconv"
	"strings"
)

// semver.go — minimal SemVer 2.0 comparison for release tags like "v1.2.3"
// or "v1.2.3-rc.1". We only compare stable ordering; pre-release handling
// follows semver precedence (a pre-release is older than its release).

type semver struct {
	major, minor, patch int
	pre                 string
}

// ParseSemver parses "v1.2.3[-prerelease][+build]". The leading "v" is
// optional. Build metadata is ignored for precedence per semver spec.
func ParseSemver(s string) (semver, error) {
	s = strings.TrimSpace(s)
	s = strings.TrimPrefix(s, "v")
	if i := strings.IndexByte(s, '+'); i >= 0 {
		s = s[:i]
	}
	pre := ""
	if i := strings.IndexByte(s, '-'); i >= 0 {
		pre = s[i+1:]
		s = s[:i]
	}
	parts := strings.Split(s, ".")
	if len(parts) != 3 {
		return semver{}, fmt.Errorf("invalid semver %q", s)
	}
	var v semver
	var err error
	if v.major, err = strconv.Atoi(parts[0]); err != nil {
		return semver{}, fmt.Errorf("invalid semver %q: %w", s, err)
	}
	if v.minor, err = strconv.Atoi(parts[1]); err != nil {
		return semver{}, fmt.Errorf("invalid semver %q: %w", s, err)
	}
	if v.patch, err = strconv.Atoi(parts[2]); err != nil {
		return semver{}, fmt.Errorf("invalid semver %q: %w", s, err)
	}
	if v.major < 0 || v.minor < 0 || v.patch < 0 {
		return semver{}, fmt.Errorf("invalid semver %q", s)
	}
	v.pre = pre
	return v, nil
}

// CompareSemver returns -1/0/+1 comparing a to b by semver precedence.
func CompareSemver(a, b string) (int, error) {
	va, err := ParseSemver(a)
	if err != nil {
		return 0, err
	}
	vb, err := ParseSemver(b)
	if err != nil {
		return 0, err
	}
	for _, pair := range [][2]int{{va.major, vb.major}, {va.minor, vb.minor}, {va.patch, vb.patch}} {
		if pair[0] != pair[1] {
			if pair[0] < pair[1] {
				return -1, nil
			}
			return 1, nil
		}
	}
	// Pre-release: absence of pre-release > presence; otherwise compare ids.
	if va.pre == vb.pre {
		return 0, nil
	}
	if va.pre == "" {
		return 1, nil
	}
	if vb.pre == "" {
		return -1, nil
	}
	return comparePre(va.pre, vb.pre), nil
}

func comparePre(a, b string) int {
	as, bs := strings.Split(a, "."), strings.Split(b, ".")
	for i := 0; i < len(as) && i < len(bs); i++ {
		an, aerr := strconv.Atoi(as[i])
		bn, berr := strconv.Atoi(bs[i])
		switch {
		case aerr == nil && berr == nil:
			if an != bn {
				if an < bn {
					return -1
				}
				return 1
			}
		case aerr == nil:
			return -1 // numeric < alphanumeric
		case berr == nil:
			return 1
		default:
			if as[i] != bs[i] {
				if as[i] < bs[i] {
					return -1
				}
				return 1
			}
		}
	}
	switch {
	case len(as) < len(bs):
		return -1
	case len(as) > len(bs):
		return 1
	}
	return 0
}

// IsNewerVersion reports whether candidate is a strictly newer semver than
// current. Unparseable or equal versions return false — auto-update never
// downgrades and never installs non-release-looking tags.
func IsNewerVersion(candidate, current string) bool {
	c, err := ParseSemver(candidate)
	if err != nil {
		return false
	}
	// Reject pre-releases of any kind for the stable channel: only plain
	// "vX.Y.Z" tags are install candidates.
	if c.pre != "" {
		return false
	}
	cmp, err := CompareSemver(candidate, current)
	return err == nil && cmp > 0
}
