package update

import "testing"

// /proc/self/cgroup lines carry NO whitespace: "hier:controllers:path"
// (v1) or "0::path" (v2). The path — and the unit inside it — is after
// the second colon.
func TestParseCgroupUnit(t *testing.T) {
	cases := []struct {
		name     string
		content  string
		wantUnit string
		wantUser bool
	}{
		{
			name:     "v2 system service",
			content:  "0::/system.slice/cordloom.service\n",
			wantUnit: "cordloom.service",
		},
		{
			name:     "v1 system service",
			content:  "12:devices:/system.slice/cordloom.service\n1:name=systemd:/system.slice/cordloom.service\n",
			wantUnit: "cordloom.service",
		},
		{
			name:     "v2 user service",
			content:  "0::/user.slice/user-1000.slice/user@1000.service/app.slice/cordloom.service\n",
			wantUnit: "cordloom.service",
			wantUser: true,
		},
		{
			name:     "user session without own service is not supervised",
			content:  "0::/user.slice/user-1000.slice/user@1000.service/session.slice\n",
			wantUnit: "",
			wantUser: true,
		},
		{
			name:     "app slice under user manager only",
			content:  "0::/user.slice/user-1000.slice/user@1000.service/app.slice/app-foo.scope\n",
			wantUnit: "",
			wantUser: true,
		},
		{
			name:     "no service component",
			content:  "0::/docker/3f8a1c\n",
			wantUnit: "",
		},
		{
			name:     "scope inside service still resolves to service",
			content:  "0::/system.slice/cordloom.service/init.scope\n",
			wantUnit: "cordloom.service",
		},
		{
			name:     "empty",
			content:  "",
			wantUnit: "",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			unit, user := parseCgroupUnit(tc.content)
			if unit != tc.wantUnit || user != tc.wantUser {
				t.Fatalf("parseCgroupUnit = (%q,%v), want (%q,%v)", unit, user, tc.wantUnit, tc.wantUser)
			}
		})
	}
}
