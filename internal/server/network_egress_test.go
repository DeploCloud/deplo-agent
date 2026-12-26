package server

import (
	"context"
	"net/netip"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/DeploCloud/deplo-agent/gen"
)

func TestSetNetworkEgress_makesAMissingNetworkWithItsAddresses(t *testing.T) {
	addressHost(t, map[netip.Addr]string{netip.MustParseAddr("203.0.113.20"): "eth0", netip.MustParseAddr("2001:db8::20"): "eth0"})
	argv := dockerOnPath(t, `case "$1 $2" in "network inspect") echo "Error: network deplo-env-a not found" >&2; exit 1;; esac`)
	s := &Service{dataBase: t.TempDir()}
	got, err := s.SetNetworkEgress(t.Context(), &pb.SetNetworkEgressRequest{Network: "deplo-env-a", Ipv4: "203.0.113.20", Ipv6: "2001:db8::20"})
	if err != nil || got.GetRecreated() {
		t.Fatalf("SetNetworkEgress = %v, %v", got, err)
	}
	want := "network create -o com.docker.network.host_ipv4=203.0.113.20 --ipv6 -o com.docker.network.host_ipv6=2001:db8::20 deplo-env-a"
	if !strings.Contains(strings.Join(argv(), "\n"), want) {
		t.Fatalf("docker was asked:\n%s", strings.Join(argv(), "\n"))
	}
	// A deploy that finds it gone makes it the same way.
	if s.networkEgress().nets["deplo-env-a"].IPv4 != "203.0.113.20" {
		t.Fatalf("egress not kept: %v", s.networkEgress().nets)
	}
}

func TestSetNetworkEgress_makesTheNetworkAgainAndPutsItsContainersBack(t *testing.T) {
	addressHost(t, map[netip.Addr]string{netip.MustParseAddr("203.0.113.21"): "eth0"})
	argv := dockerOnPath(t, `case "$1 $2" in
"network inspect") echo '{"com.docker.network.host_ipv4":"203.0.113.20"}|false';;
"ps -a") printf 'deplo-web\ndeplo-traefik\n';;
"inspect --format") case "$4" in deplo-web) echo '["web","deplo-web"]';; *) echo 'null';; esac;;
esac`)
	s := &Service{dataBase: t.TempDir()}
	got, err := s.SetNetworkEgress(t.Context(), &pb.SetNetworkEgressRequest{Network: "deplo-env-a", Ipv4: "203.0.113.21"})
	if err != nil || !got.GetRecreated() || len(got.GetReconnected()) != 2 || len(got.GetFailed()) != 0 {
		t.Fatalf("SetNetworkEgress = %v, %v", got, err)
	}
	log := strings.Join(argv(), "\n")
	order := []string{
		"network disconnect -f deplo-env-a deplo-web",
		"network disconnect -f deplo-env-a deplo-traefik",
		"network rm deplo-env-a",
		"network create -o com.docker.network.host_ipv4=203.0.113.21 deplo-env-a",
		"network connect --alias web --alias deplo-web deplo-env-a deplo-web",
		"network connect deplo-env-a deplo-traefik",
	}
	at := 0
	for _, step := range order {
		i := strings.Index(log[at:], step)
		if i < 0 {
			t.Fatalf("missing or out of order %q in:\n%s", step, log)
		}
		at += i
	}
}

// A deploy swaps containers meanwhile: one goes before it is taken off, one joins before the network does.
func TestSetNetworkEgress_aNetworkItCannotRemoveKeepsItsContainers(t *testing.T) {
	addressHost(t, map[netip.Addr]string{netip.MustParseAddr("203.0.113.21"): "eth0"})
	argv := dockerOnPath(t, `case "$1 $2" in
"network inspect") echo '{"com.docker.network.host_ipv4":"203.0.113.20"}|false';;
"ps -a") printf 'deplo-web\ndeplo-traefik\n';;
"inspect --format") case "$4" in deplo-web) echo '["web"]';; *) echo 'null';; esac;;
"network rm") echo "Error: network deplo-env-a has active endpoints" >&2; exit 1;;
esac`)
	s := &Service{dataBase: t.TempDir()}
	if _, err := s.SetNetworkEgress(t.Context(), &pb.SetNetworkEgressRequest{Network: "deplo-env-a", Ipv4: "203.0.113.21"}); err == nil {
		t.Fatal("a network left as it was passed for changed")
	}
	log := strings.Join(argv(), "\n")
	for _, step := range []string{"network connect --alias web deplo-env-a deplo-web", "network connect deplo-env-a deplo-traefik"} {
		if !strings.Contains(log, step) {
			t.Fatalf("missing %q in:\n%s", step, log)
		}
	}
}

func TestSetNetworkEgress_goesOnWithoutAContainerThatIsGone(t *testing.T) {
	addressHost(t, map[netip.Addr]string{netip.MustParseAddr("203.0.113.21"): "eth0"})
	dockerOnPath(t, `case "$1 $2" in
"network inspect") echo '{"com.docker.network.host_ipv4":"203.0.113.20"}|false';;
"ps -a") printf 'deplo-traefik\ndeplo-old\n';;
"inspect --format") echo 'null';;
*) case "$*" in *deplo-old) echo "Error: No such container: deplo-old" >&2; exit 1;; esac;;
esac`)
	s := &Service{dataBase: t.TempDir()}
	got, err := s.SetNetworkEgress(t.Context(), &pb.SetNetworkEgressRequest{Network: "deplo-env-a", Ipv4: "203.0.113.21"})
	if err != nil || !got.GetRecreated() || !slices.Equal(got.GetReconnected(), []string{"deplo-traefik"}) {
		t.Fatalf("SetNetworkEgress = %v, %v", got, err)
	}
}

func TestSetNetworkEgress_finishesAfterThePanelIsGone(t *testing.T) {
	addressHost(t, map[netip.Addr]string{netip.MustParseAddr("203.0.113.21"): "eth0"})
	argv := dockerOnPath(t, `case "$1 $2" in
"network inspect") echo '{"com.docker.network.host_ipv4":"203.0.113.20"}|false';;
"ps -a") echo deplo-web;;
"inspect --format") echo 'null';;
"network rm") exec sleep 4;;
esac`)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	s := &Service{dataBase: t.TempDir()}
	_, err := s.SetNetworkEgress(ctx, &pb.SetNetworkEgressRequest{Network: "deplo-env-a", Ipv4: "203.0.113.21"})
	if log := strings.Join(argv(), "\n"); err != nil || !strings.Contains(log, "network connect deplo-env-a deplo-web") {
		t.Fatalf("left halfway: %v\n%s", err, log)
	}
}

func TestSetNetworkEgress_leavesAMatchingNetworkAndRefusesAForeignAddress(t *testing.T) {
	addressHost(t, map[netip.Addr]string{netip.MustParseAddr("203.0.113.20"): "eth0"})
	argv := dockerOnPath(t, `case "$1 $2" in "network inspect") echo '{"com.docker.network.host_ipv4":"203.0.113.20"}|false';; esac`)
	s := &Service{dataBase: t.TempDir()}
	got, err := s.SetNetworkEgress(t.Context(), &pb.SetNetworkEgressRequest{Network: "deplo-env-a", Ipv4: "203.0.113.20"})
	if err != nil || got.GetRecreated() || strings.Contains(strings.Join(argv(), "\n"), "network rm") {
		t.Fatalf("a matching network was touched: %v %v\n%s", got, err, strings.Join(argv(), "\n"))
	}
	for _, req := range []*pb.SetNetworkEgressRequest{
		{Network: "deplo-env-a", Ipv4: "198.51.100.1"},
		{Network: "deplo-env-a", Ipv4: "2001:db8::20"},
		{Network: "deplo", Ipv4: "203.0.113.20"},
	} {
		if _, err := s.SetNetworkEgress(t.Context(), req); status.Code(err) == codes.OK {
			t.Fatalf("SetNetworkEgress(%v) passed", req)
		}
	}
}

// Taking an address off a network that is not there must not make it: each one uses up a Docker subnet.
func TestSetNetworkEgress_emptyMakesNoNetwork(t *testing.T) {
	addressHost(t, map[netip.Addr]string{})
	argv := dockerOnPath(t, `echo "Error: network deplo-env-x not found" >&2; exit 1`)
	s := &Service{dataBase: t.TempDir()}
	s.networkEgress().nets["deplo-env-x"] = egressAddrs{IPv4: "203.0.113.40"}
	if _, err := s.SetNetworkEgress(t.Context(), &pb.SetNetworkEgressRequest{Network: "deplo-env-x"}); err != nil {
		t.Fatal(err)
	}
	if log := strings.Join(argv(), "\n"); strings.Contains(log, "network create") {
		t.Fatalf("a network was made:\n%s", log)
	}
	if len(s.networkEgress().nets) != 0 {
		t.Fatalf("egress kept: %v", s.networkEgress().nets)
	}
}

// A container put back without its aliases answers to no name: the App no longer finds its database.
func TestSetNetworkEgress_unknownAliasesLeaveTheNetworkAlone(t *testing.T) {
	addressHost(t, map[netip.Addr]string{netip.MustParseAddr("203.0.113.21"): "eth0"})
	argv := dockerOnPath(t, `case "$1 $2" in
"network inspect") echo '{"com.docker.network.host_ipv4":"203.0.113.20"}|false';;
"ps -a") echo deplo-db;;
"inspect --format") echo "Error response from daemon: context deadline exceeded" >&2; exit 1;;
esac`)
	s := &Service{dataBase: t.TempDir()}
	_, err := s.SetNetworkEgress(t.Context(), &pb.SetNetworkEgressRequest{Network: "deplo-env-a", Ipv4: "203.0.113.21"})
	if log := strings.Join(argv(), "\n"); err == nil || strings.Contains(log, "network disconnect") {
		t.Fatalf("%v\n%s", err, log)
	}
}
