package server

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"testing"
	"time"

	pb "github.com/DeploCloud/deplo-agent/gen"
)

func mkCA(t *testing.T) (*x509.Certificate, ed25519.PrivateKey, []byte) {
	t.Helper()
	pub, priv, _ := ed25519.GenerateKey(rand.Reader)
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "deplo-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, pub, priv)
	if err != nil {
		t.Fatalf("create CA: %v", err)
	}
	caCert, _ := x509.ParseCertificate(der)
	caPem := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	return caCert, priv, caPem
}

func signLeaf(t *testing.T, caCert *x509.Certificate, caKey ed25519.PrivateKey, csrPem string, serial int64) []byte {
	t.Helper()
	block, _ := pem.Decode([]byte(csrPem))
	if block == nil {
		t.Fatal("csr not PEM")
	}
	csr, err := x509.ParseCertificateRequest(block.Bytes)
	if err != nil {
		t.Fatalf("parse CSR: %v", err)
	}
	if err := csr.CheckSignature(); err != nil {
		t.Fatalf("CSR self-signature invalid: %v", err)
	}
	leaf := &x509.Certificate{
		SerialNumber: big.NewInt(serial),
		Subject:      csr.Subject,
		NotBefore:    time.Now().Add(-time.Minute),
		NotAfter:     time.Now().Add(365 * 24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, leaf, caCert, csr.PublicKey, caKey)
	if err != nil {
		t.Fatalf("sign leaf: %v", err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
}

func leafSerial(t *testing.T, certFile string) *big.Int {
	t.Helper()
	b, _ := os.ReadFile(certFile)
	block, _ := pem.Decode(b)
	c, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		t.Fatalf("parse on-disk cert: %v", err)
	}
	return c.SerialNumber
}

func TestCertRenewal_roundTrip(t *testing.T) {
	dir := t.TempDir()
	certFile := filepath.Join(dir, "agent.crt")
	keyFile := filepath.Join(dir, "agent.key")
	caFile := filepath.Join(dir, "ca.crt")

	caCert, caKey, caPem := mkCA(t)
	if err := os.WriteFile(caFile, caPem, 0o644); err != nil {
		t.Fatal(err)
	}
	_, initPriv, _ := ed25519.GenerateKey(rand.Reader)
	initCSRDER, _ := x509.CreateCertificateRequest(rand.Reader, &x509.CertificateRequest{Subject: pkix.Name{CommonName: "deplo-agent"}}, initPriv)
	initCSR := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE REQUEST", Bytes: initCSRDER})
	initCert := signLeaf(t, caCert, caKey, string(initCSR), 100)
	initKeyDER, _ := x509.MarshalPKCS8PrivateKey(initPriv)
	os.WriteFile(certFile, initCert, 0o644)
	os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: initKeyDER}), 0o600)

	cm, err := NewCertManager(certFile, keyFile, caFile)
	if err != nil {
		t.Fatalf("NewCertManager: %v", err)
	}
	svc := New(dir, dir, dir, dir)
	svc.EnableCertRenewal(cm)

	if got := leafSerial(t, certFile); got.Int64() != 100 {
		t.Fatalf("pre-renewal serial = %d, want 100", got)
	}

	csrResp, err := svc.RenewalCSR(context.Background(), &pb.RenewalCSRRequest{})
	if err != nil {
		t.Fatalf("RenewalCSR: %v", err)
	}
	if csrResp.GetCsrPem() == "" {
		t.Fatal("empty CSR")
	}
	newCert := signLeaf(t, caCert, caKey, csrResp.GetCsrPem(), 200)
	res, err := svc.InstallRenewedCert(context.Background(), &pb.InstallRenewedCertRequest{CertPem: string(newCert)})
	if err != nil {
		t.Fatalf("InstallRenewedCert: %v", err)
	}
	if !res.GetOk() {
		t.Fatalf("install not ok: %s", res.GetError())
	}
	if got := leafSerial(t, certFile); got.Int64() != 200 {
		t.Fatalf("post-renewal on-disk serial = %d, want 200", got)
	}
	if _, err := loadPairForTest(certFile, keyFile); err != nil {
		t.Fatalf("renewed cert/key not a valid pair: %v", err)
	}
	cfg, _ := cm.ServerTLSConfig().GetConfigForClient(nil)
	if cfg.Certificates[0].Leaf == nil {
		leaf, _ := x509.ParseCertificate(cfg.Certificates[0].Certificate[0])
		cfg.Certificates[0].Leaf = leaf
	}
	served, _ := x509.ParseCertificate(cfg.Certificates[0].Certificate[0])
	if served.SerialNumber.Int64() != 200 {
		t.Fatalf("live cert serial = %d, want 200 (hot-swap failed)", served.SerialNumber.Int64())
	}

	if r, _ := svc.InstallRenewedCert(context.Background(), &pb.InstallRenewedCertRequest{CertPem: string(newCert)}); r.GetOk() {
		t.Fatal("replay install unexpectedly succeeded - pending key not consumed")
	}
}

func TestCertRenewal_rejectsMismatchedCert(t *testing.T) {
	dir := t.TempDir()
	certFile := filepath.Join(dir, "agent.crt")
	keyFile := filepath.Join(dir, "agent.key")
	caFile := filepath.Join(dir, "ca.crt")
	caCert, caKey, caPem := mkCA(t)
	os.WriteFile(caFile, caPem, 0o644)
	_, initPriv, _ := ed25519.GenerateKey(rand.Reader)
	initCSRDER, _ := x509.CreateCertificateRequest(rand.Reader, &x509.CertificateRequest{Subject: pkix.Name{CommonName: "deplo-agent"}}, initPriv)
	initCert := signLeaf(t, caCert, caKey, string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE REQUEST", Bytes: initCSRDER})), 1)
	initKeyDER, _ := x509.MarshalPKCS8PrivateKey(initPriv)
	os.WriteFile(certFile, initCert, 0o644)
	os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: initKeyDER}), 0o600)

	cm, _ := NewCertManager(certFile, keyFile, caFile)
	svc := New(dir, dir, dir, dir)
	svc.EnableCertRenewal(cm)

	if _, err := svc.RenewalCSR(context.Background(), &pb.RenewalCSRRequest{}); err != nil {
		t.Fatal(err)
	}
	_, otherPriv, _ := ed25519.GenerateKey(rand.Reader)
	otherCSRDER, _ := x509.CreateCertificateRequest(rand.Reader, &x509.CertificateRequest{Subject: pkix.Name{CommonName: "deplo-agent"}}, otherPriv)
	otherCert := signLeaf(t, caCert, caKey, string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE REQUEST", Bytes: otherCSRDER})), 2)
	res, err := svc.InstallRenewedCert(context.Background(), &pb.InstallRenewedCertRequest{CertPem: string(otherCert)})
	if err != nil {
		t.Fatalf("unexpected rpc error: %v", err)
	}
	if res.GetOk() {
		t.Fatal("install of a cert not matching the pending key succeeded - must be rejected")
	}
	if got := leafSerial(t, certFile); got.Int64() != 1 {
		t.Fatalf("on-disk serial = %d, want 1 (must be untouched on mismatch)", got)
	}
}

func loadPairForTest(certFile, keyFile string) (any, error) {
	c, err := os.ReadFile(certFile)
	if err != nil {
		return nil, err
	}
	k, err := os.ReadFile(keyFile)
	if err != nil {
		return nil, err
	}
	cb, _ := pem.Decode(c)
	kb, _ := pem.Decode(k)
	leaf, err := x509.ParseCertificate(cb.Bytes)
	if err != nil {
		return nil, err
	}
	key, err := x509.ParsePKCS8PrivateKey(kb.Bytes)
	if err != nil {
		return nil, err
	}
	if !leaf.PublicKey.(ed25519.PublicKey).Equal(key.(ed25519.PrivateKey).Public()) {
		return nil, os.ErrInvalid
	}
	return key, nil
}

func seedPair(t *testing.T, dir string, caCert *x509.Certificate, caKey ed25519.PrivateKey, serial int64) (certPEM, keyPEM []byte) {
	t.Helper()
	_, priv, _ := ed25519.GenerateKey(rand.Reader)
	csrDER, _ := x509.CreateCertificateRequest(rand.Reader, &x509.CertificateRequest{Subject: pkix.Name{CommonName: "deplo-agent"}}, priv)
	certPEM = signLeaf(t, caCert, caKey, string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE REQUEST", Bytes: csrDER})), serial)
	keyDER, _ := x509.MarshalPKCS8PrivateKey(priv)
	keyPEM = pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})
	return certPEM, keyPEM
}

// A renewal that cannot write every file (a full disk) changes neither the files nor the pair served.
func TestCertRenewal_failedPersistChangesNothing(t *testing.T) {
	dir := t.TempDir()
	certFile, keyFile, caFile := filepath.Join(dir, "agent.crt"), filepath.Join(dir, "agent.key"), filepath.Join(dir, "ca.crt")
	caCert, caKey, caPem := mkCA(t)
	certPEM, keyPEM := seedPair(t, dir, caCert, caKey, 100)
	for p, b := range map[string][]byte{caFile: caPem, certFile: certPEM, keyFile: keyPEM} {
		if err := os.WriteFile(p, b, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	cm, err := NewCertManager(certFile, keyFile, caFile)
	if err != nil {
		t.Fatal(err)
	}
	cm.caFile = filepath.Join(dir, "gone", "ca.crt")
	svc := New(dir, dir, dir, dir)
	svc.EnableCertRenewal(cm)
	csr, err := svc.RenewalCSR(context.Background(), &pb.RenewalCSRRequest{})
	if err != nil {
		t.Fatal(err)
	}
	res, err := svc.InstallRenewedCert(context.Background(), &pb.InstallRenewedCertRequest{
		CertPem: string(signLeaf(t, caCert, caKey, csr.GetCsrPem(), 200)), CaPem: string(caPem),
	})
	if err != nil || res.GetOk() {
		t.Fatalf("a renewal that could not persist must fail: ok=%v err=%v", res.GetOk(), err)
	}
	if got := leafSerial(t, certFile); got.Int64() != 100 {
		t.Fatalf("on-disk serial = %d, want 100", got)
	}
	if _, err := loadPairForTest(certFile, keyFile); err != nil {
		t.Fatalf("the pair on disk no longer matches: %v", err)
	}
	cfg, _ := cm.ServerTLSConfig().GetConfigForClient(nil)
	if served, _ := x509.ParseCertificate(cfg.Certificates[0].Certificate[0]); served.SerialNumber.Int64() != 100 {
		t.Fatalf("served serial = %d, want 100", served.SerialNumber.Int64())
	}
}

// A start that finds a half-written pair serves the one the renewal kept aside, and puts it back on disk.
func TestNewCertManager_fallsBackToThePreviousPair(t *testing.T) {
	dir := t.TempDir()
	certFile, keyFile, caFile := filepath.Join(dir, "agent.crt"), filepath.Join(dir, "agent.key"), filepath.Join(dir, "ca.crt")
	caCert, caKey, caPem := mkCA(t)
	oldCert, oldKey := seedPair(t, dir, caCert, caKey, 100)
	_, newKey := seedPair(t, dir, caCert, caKey, 200)
	for p, b := range map[string][]byte{caFile: caPem, certFile: oldCert, keyFile: newKey, certFile + ".prev": oldCert, keyFile + ".prev": oldKey} {
		if err := os.WriteFile(p, b, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := NewCertManager(certFile, keyFile, caFile); err != nil {
		t.Fatalf("a kept previous pair must let the agent start: %v", err)
	}
	if _, err := loadPairForTest(certFile, keyFile); err != nil {
		t.Fatalf("the previous pair was not put back: %v", err)
	}
}
