package server

import (
	"net/netip"
	"slices"
	"strings"
	"testing"

	pb "github.com/DeploCloud/deplo-agent/gen"
)

func box(name, status, restart, errText, exit, ip, owner string) string {
	return `echo '{"name":"/` + name + `","status":"` + status + `","error":"` + errText + `","exit":` + exit +
		`,"restart":"` + restart + `","ports":{"5432/tcp":[{"HostIp":"` + ip + `","HostPort":"15432"}]},"owner":"` + owner + `"}'` + "\n"
}

func TestAddressUsers_saysWhoIsOnItNow(t *testing.T) {
	const ip = "203.0.113.40"
	dockerOnPath(t, `case "$*" in
"ps -aq"*) echo c1;;
"inspect "*)
`+box("deplo-web", "running", "unless-stopped", "", "0", ip, "prj_web")+
		box("deplo-always", "exited", "always", "", "143", ip, "prj_always")+
		box("deplo-boot", "exited", "unless-stopped", "cannot assign requested address", "128", ip, "prj_boot")+
		box("deplo-crashed", "exited", "on-failure", "", "1", ip, "prj_crashed")+
		box("deplo-stopped", "exited", "unless-stopped", "", "137", ip, "prj_stopped")+
		box("deplo-failstop", "exited", "on-failure", "", "143", ip, "prj_failstop")+
		box("deplo-made", "created", "always", "", "0", ip, "prj_made")+
		box("deplo-everywhere", "running", "always", "", "0", "0.0.0.0", "prj_everywhere")+
		box("deplo-near", "running", "always", "", "0", "203.0.113.4", "prj_near")+`
echo "Error: No such object: c2" >&2; exit 1;;
"network ls"*) echo n1;;
"network inspect"*)
echo '{"name":"deplo-env-a","options":{"com.docker.network.host_ipv4":"203.0.113.40"}}'
echo '{"name":"deplo-env-b","options":{"com.docker.network.host_ipv4":"203.0.113.41"}}'
echo '{"name":"bridge","options":null}';;
esac`)
	s := &Service{dataBase: t.TempDir(), deploys: map[string]*inflight{}}
	s.networkEgress().nets["deplo-env-gone"] = egressAddrs{IPv4: ip}
	for id, req := range map[string]*pb.DeployRequest{
		"on":    {Slug: "api", ProjectId: "prj_api", ComposeYaml: `- "203.0.113.40:8080:80"`},
		"near":  {Slug: "near", ComposeYaml: `- "203.0.113.4:8080:80"`},
		"built": {Slug: "built", BuildOnly: true, ComposeYaml: `- "203.0.113.40:8080:80"`},
		"done":  {Slug: "done", ComposeYaml: `- "203.0.113.40:8080:80"`},
	} {
		f := newInflight(func() {})
		f.of(req)
		f.done = id == "done"
		s.deploys[id] = f
	}
	got, err := s.AddressUsers(t.Context(), &pb.AddressUsersRequest{Address: ip})
	if err != nil {
		t.Fatal(err)
	}
	var on []string
	for _, u := range got.GetContainers() {
		on = append(on, u.GetName()+" "+u.GetOwner())
	}
	if want := []string{"deplo-web prj_web", "deplo-always prj_always", "deplo-boot prj_boot", "deplo-crashed prj_crashed"}; !slices.Equal(on, want) {
		t.Fatalf("containers = %q, want %q", on, want)
	}
	if d := got.GetDeploys(); len(d) != 1 || d[0].GetName() != "deplo-api" || d[0].GetOwner() != "prj_api" {
		t.Fatalf("deploys = %v", d)
	}
	if want := []string{"deplo-env-a", "deplo-env-gone"}; !slices.Equal(got.GetNetworks(), want) {
		t.Fatalf("networks = %q, want %q", got.GetNetworks(), want)
	}
}

func TestAddressUsers_failsWhenDockerDoesNotAnswer(t *testing.T) {
	for _, script := range []string{
		`echo "Cannot connect to the Docker daemon" >&2; exit 1`,
		`case "$1" in ps) echo c1;; *) echo "Cannot connect to the Docker daemon" >&2; exit 1;; esac`,
		`case "$1" in ps) ;; *) echo "Cannot connect to the Docker daemon" >&2; exit 1;; esac`,
	} {
		dockerOnPath(t, script)
		s := &Service{dataBase: t.TempDir()}
		if got, err := s.AddressUsers(t.Context(), &pb.AddressUsersRequest{Address: "203.0.113.40"}); err == nil {
			t.Fatalf("AddressUsers = %v with no answer from docker (%s)", got, script)
		}
	}
}

func TestNames_wantsTheWholeAddress(t *testing.T) {
	for _, c := range []struct {
		text, ip string
		want     bool
	}{
		{`"203.0.113.40:80:80"`, "203.0.113.40", true},
		{"host_ip: 203.0.113.40\n", "203.0.113.40", true},
		{"1203.0.113.40 203.0.113.401 203.0.113.40", "203.0.113.40", true},
		{"1203.0.113.40 203.0.113.401", "203.0.113.40", false},
		{`"[2001:DB8::20]:80:80"`, "2001:db8::20", true},
		{`"[2001:db8::200]:80:80"`, "2001:db8::20", false},
	} {
		if got := names(c.text, netip.MustParseAddr(c.ip)); got != c.want {
			t.Errorf("names(%q, %s) = %v", strings.TrimSpace(c.text), c.ip, got)
		}
	}
}
