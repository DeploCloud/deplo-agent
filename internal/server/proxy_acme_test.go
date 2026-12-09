package server

import (
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

// One read of the proxy's compose file answers both where its store is and whom each resolver orders from.
func TestReadProxyACME_readsTheStoreAndEachResolversAuthorityInOnePass(t *testing.T) {
	dir := t.TempDir()
	compose := filepath.Join(dir, "docker-compose.yml")
	body := `services:
  traefik:
    command:
      - --certificatesresolvers.letsencrypt.acme.storage=/letsencrypt/acme.json
      - --certificatesresolvers.staging.acme.storage=/letsencrypt/acme.json
      - --certificatesresolvers.staging.acme.caserver=https://acme-staging.example/directory
    volumes:
      - ./letsencrypt:/letsencrypt
  tunnel:
    command: tunnel --no-autoupdate run
`
	if err := os.WriteFile(compose, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	got, err := readProxyACME(compose)
	if err != nil {
		t.Fatal(err)
	}
	if want := filepath.Join(dir, "letsencrypt", "acme.json"); got.Store != want {
		t.Errorf("store = %q, want %q", got.Store, want)
	}
	want := map[string]string{"letsencrypt": letsEncryptDirectory, "staging": "https://acme-staging.example/directory"}
	if !reflect.DeepEqual(got.Authorities, want) {
		t.Errorf("authorities = %v, want %v", got.Authorities, want)
	}
}

func TestReadProxyACME_aStoreKeptInsideTheProxyIsNotOnThisHost(t *testing.T) {
	compose := filepath.Join(t.TempDir(), "docker-compose.yml")
	body := "services:\n  traefik:\n    command: --certificatesresolvers.le.acme.storage=/acme.json\n"
	if err := os.WriteFile(compose, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := readProxyACME(compose); err == nil {
		t.Fatal("found a store the proxy keeps only inside its container")
	}
}
