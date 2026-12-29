package server

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"errors"
	"math/big"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	pb "github.com/DeploCloud/deplo-agent/gen"
)

// panelDir is an enrolled agent's directory whose CA is a fresh Deplo's; it answers that Deplo's stamp.
func panelDir(t *testing.T) (string, string) {
	t.Helper()
	dir := t.TempDir()
	_, key, _ := ed25519.GenerateKey(rand.Reader)
	tpl := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "deplo-agent-ca"},
		NotBefore: time.Now(), NotAfter: time.Now().Add(time.Hour), IsCA: true, BasicConstraintsValid: true}
	der, err := x509.CreateCertificate(rand.Reader, tpl, tpl, key.Public(), key)
	if err != nil {
		t.Fatal(err)
	}
	for name, body := range map[string][]byte{
		"ca.crt":    pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		"agent.crt": []byte("x"), "agent.key": []byte("x"),
	} {
		if err := os.WriteFile(filepath.Join(dir, name), body, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return dir, panelOf(dir)
}

func writeJSON(t *testing.T, path string, v any) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(v)
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
}

// stubHost lists these App objects.
func stubHost(t *testing.T, objs []appObject) {
	t.Helper()
	old := listAppObjects
	listAppObjects = func(context.Context) ([]appObject, error) { return objs, nil }
	t.Cleanup(func() { listAppObjects = old })
}

func onlySetAside(t *testing.T, dir string) string {
	t.Helper()
	entries, _ := os.ReadDir(filepath.Join(dir, setAsideRoot))
	if len(entries) != 1 {
		t.Fatalf("want one set-aside folder, got %d", len(entries))
	}
	return filepath.Join(dir, setAsideRoot, entries[0].Name())
}

func TestSettlePanel_anotherDeploWroteItAll(t *testing.T) {
	dir, panel := panelDir(t)
	writeJSON(t, filepath.Join(dir, "link-addresses.json"), map[string]string{"primary": "https://old.example"})
	if err := writeStamp(dir, "another-deplo"); err != nil {
		t.Fatal(err)
	}
	apps := []appObject{{"container", "deplo-notes", "notes"}, {"volume", "deplo-notes-data", "notes"}}
	stubHost(t, apps)

	s := New(t.TempDir(), t.TempDir(), "/", "")
	s.SetAgentDir(dir)
	s.SettlePanel()

	to := onlySetAside(t, dir)
	if exists(filepath.Join(dir, "link-addresses.json")) || !exists(filepath.Join(to, "link-addresses.json")) {
		t.Error("the other Deplo's addresses were not set aside")
	}
	if readStamp(dir) != panel {
		t.Fatal("the agent does not note the Deplo it belongs to now")
	}
	var left []*pb.LeftWorkload
	raw, _ := os.ReadFile(filepath.Join(to, setAsideLeft))
	_ = json.Unmarshal(raw, &left)
	if len(left) != 2 || left[0].GetName() != "deplo-notes" || left[1].GetKind() != "volume" {
		t.Fatalf("the other Deplo's Apps are not listed for the owner: %v", left)
	}

	// A restart sets nothing aside again.
	s2 := New(t.TempDir(), t.TempDir(), "/", "")
	s2.SetAgentDir(dir)
	s2.SettlePanel()
	onlySetAside(t, dir)

	// The claim lists what is left while it is there.
	resp, err := s2.ClaimServer(context.Background(), &pb.ClaimServerRequest{})
	if err != nil || resp.GetRestarting() || resp.GetSetAside() != to || len(resp.GetLeft()) != 2 {
		t.Fatalf("a settled claim: %v %v", resp, err)
	}
	listAppObjects = func(context.Context) ([]appObject, error) { return nil, nil }
	if _, _, left := s2.lastSetAside(context.Background()); len(left) != 0 {
		t.Fatalf("an App the owner removed is still listed: %v", left)
	}
	if got := s2.leftSlugs(); len(got) != 0 {
		t.Fatalf("leftSlugs = %v", got)
	}
}

func TestClaimServer_stampsWithoutRestart(t *testing.T) {
	dir, panel := panelDir(t)
	stubHost(t, nil)
	s := New(t.TempDir(), t.TempDir(), "/", "")
	s.SetAgentDir(dir)
	resp, err := s.ClaimServer(context.Background(), &pb.ClaimServerRequest{})
	if err != nil || resp.GetRestarting() || readStamp(dir) != panel {
		t.Fatalf("resp %v err %v stamp %q", resp, err, readStamp(dir))
	}
	if exists(filepath.Join(dir, setAsideRoot)) {
		t.Fatal("this Deplo's own state was set aside")
	}
}

func TestSettlePanel_freshAgentStampsAtOnce(t *testing.T) {
	dir, panel := panelDir(t)
	s := New(t.TempDir(), t.TempDir(), "/", "")
	s.SetAgentDir(dir)
	s.SettlePanel()
	if readStamp(dir) != panel {
		t.Fatal("a fresh agent waits for a claim it does not need")
	}
	// A reinstall on the same Deplo keeps its state: the CA's key is the same.
	writeJSON(t, filepath.Join(dir, "link-addresses.json"), map[string]string{"primary": "https://deplo.example"})
	s.SettlePanel()
	if !exists(filepath.Join(dir, "link-addresses.json")) || exists(filepath.Join(dir, setAsideRoot)) {
		t.Fatal("the same Deplo's state was set aside")
	}
}

// A claim never stamps over another Deplo's state that a failed start could not set aside: the next start tries again.
func TestClaimServer_waitsForAFailedSetAside(t *testing.T) {
	dir, panel := panelDir(t)
	writeJSON(t, filepath.Join(dir, "link-addresses.json"), map[string]string{"primary": "https://old.example"})
	if err := writeStamp(dir, "another-deplo"); err != nil {
		t.Fatal(err)
	}
	stubHost(t, nil)
	// A file where the set-aside folder goes fails the move, root or not.
	if err := os.WriteFile(filepath.Join(dir, setAsideRoot), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	s := New(t.TempDir(), t.TempDir(), "/", "")
	s.SetAgentDir(dir)
	s.SettlePanel()
	if _, err := s.ClaimServer(context.Background(), &pb.ClaimServerRequest{}); err != nil {
		t.Fatal(err)
	}
	if readStamp(dir) != "another-deplo" {
		t.Fatal("the claim stamped this Deplo over state it never set aside")
	}
	if err := os.Remove(filepath.Join(dir, setAsideRoot)); err != nil {
		t.Fatal(err)
	}
	s.SettlePanel()
	to := onlySetAside(t, dir)
	if readStamp(dir) != panel || !exists(filepath.Join(to, "link-addresses.json")) {
		t.Fatal("the next start did not set the other Deplo's state aside")
	}
}

// Docker slow to start was noted as "nothing left", and the next cleanup took the other Deplo's data for leftovers.
func TestSettlePanel_neverNotesAListItCouldNotRead(t *testing.T) {
	dir, panel := panelDir(t)
	if err := writeStamp(dir, "another-deplo"); err != nil {
		t.Fatal(err)
	}
	stubHost(t, nil)
	was := listAgainAfter
	listAgainAfter = 0
	t.Cleanup(func() { listAgainAfter = was })
	failing := 100
	listAppObjects = func(context.Context) ([]appObject, error) {
		if failing--; failing >= 0 {
			return nil, errors.New("docker is starting")
		}
		return []appObject{{"volume", "deplo-notes_data", "notes"}}, nil
	}
	s := New(t.TempDir(), t.TempDir(), "/", "")
	s.SetAgentDir(dir)
	s.SettlePanel()
	if readStamp(dir) != "another-deplo" {
		t.Fatal("stamped without knowing what the other Deplo left")
	}
	failing = 0
	if got := s.leftSlugs(); !slices.Equal(got, []string{"notes"}) {
		t.Fatalf("a cleanup before the next start keeps %v, want notes", got)
	}
	failing = 2
	s.SettlePanel()
	if readStamp(dir) != panel {
		t.Fatal("a list that came on the third try was not enough")
	}
	if got := s.leftSlugs(); !slices.Equal(got, []string{"notes"}) {
		t.Fatalf("left = %v, want notes", got)
	}
}
