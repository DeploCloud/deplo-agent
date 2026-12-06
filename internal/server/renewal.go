package server

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/DeploCloud/deplo-agent/gen"
)

// CertManager owns the agent's live mTLS server materials and can hot-swap the leaf cert WITHOUT a restart.
type CertManager struct {
	certFile, keyFile, caFile string

	mu   sync.RWMutex
	cert *tls.Certificate
	pool *x509.CertPool
}

// NewCertManager loads the current materials from disk (failing if they are missing/invalid, exactly like the old static load).
func NewCertManager(certFile, keyFile, caFile string) (*CertManager, error) {
	m := &CertManager{certFile: certFile, keyFile: keyFile, caFile: caFile}
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		if cert, err = restorePrevious(certFile, keyFile, err); err != nil {
			return nil, err
		}
	}
	caPem, err := os.ReadFile(caFile)
	if err != nil {
		return nil, fmt.Errorf("read ca: %w", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caPem) {
		return nil, fmt.Errorf("ca file %q contained no certificates", caFile)
	}
	m.cert = &cert
	m.pool = pool
	return m, nil
}

// ServerTLSConfig returns a config whose per-handshake GetConfigForClient reads the CURRENT cert + client-CA pool, so a renewed leaf (and, if the CA rotated, a new pool) is picked up without restarting the listener.
func (m *CertManager) ServerTLSConfig() *tls.Config {
	return &tls.Config{
		ClientAuth: tls.RequireAndVerifyClientCert,
		MinVersion: tls.VersionTLS12,
		GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) {
			m.mu.RLock()
			defer m.mu.RUnlock()
			return &tls.Config{
				Certificates: []tls.Certificate{*m.cert},
				ClientAuth:   tls.RequireAndVerifyClientCert,
				ClientCAs:    m.pool,
				MinVersion:   tls.VersionTLS12,
			}, nil
		},
	}
}

func (m *CertManager) install(certPEM, keyPEM, caPEM []byte) error {
	newCert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		return fmt.Errorf("renewed cert does not match the pending key: %w", err)
	}
	var newPool *x509.CertPool
	if len(caPEM) > 0 {
		newPool = x509.NewCertPool()
		if !newPool.AppendCertsFromPEM(caPEM) {
			return fmt.Errorf("renewed ca pem contained no certificates")
		}
	}
	prevKey, kerr := os.ReadFile(m.keyFile)
	prevCert, cerr := os.ReadFile(m.certFile)
	if kerr != nil || cerr != nil {
		return fmt.Errorf("read the current pair: %w", errors.Join(kerr, cerr))
	}
	// The pair being replaced stays aside, for a start that finds the new one half-written.
	if err := writeFiles(fileBytes{m.keyFile + ".prev", prevKey, 0o600}, fileBytes{m.certFile + ".prev", prevCert, 0o644}); err != nil {
		return fmt.Errorf("keep the current pair: %w", err)
	}
	files := []fileBytes{{m.keyFile, keyPEM, 0o600}, {m.certFile, certPEM, 0o644}}
	if len(caPEM) > 0 {
		files = append(files, fileBytes{m.caFile, caPEM, 0o644})
	}
	if err := writeFiles(files...); err != nil {
		return fmt.Errorf("persist the renewed pair: %w", err)
	}
	// Served only once it is on disk: the panel keeps the old key pinned when this fails.
	m.mu.Lock()
	m.cert = &newCert
	if newPool != nil {
		m.pool = newPool
	}
	m.mu.Unlock()
	return nil
}

// restorePrevious puts back the pair a renewal kept aside, when the current one does not load.
func restorePrevious(certFile, keyFile string, loadErr error) (tls.Certificate, error) {
	c, cerr := os.ReadFile(certFile + ".prev")
	k, kerr := os.ReadFile(keyFile + ".prev")
	if cerr != nil || kerr != nil {
		return tls.Certificate{}, fmt.Errorf("load keypair: %w", loadErr)
	}
	cert, err := tls.X509KeyPair(c, k)
	if err != nil {
		return tls.Certificate{}, fmt.Errorf("load keypair: %w", loadErr)
	}
	// The link reads its fingerprint from the cert file, so the files must hold the pair served.
	if err := writeFiles(fileBytes{keyFile, k, 0o600}, fileBytes{certFile, c, 0o644}); err != nil {
		return tls.Certificate{}, fmt.Errorf("restore the previous keypair: %w", err)
	}
	return cert, nil
}

type fileBytes struct {
	path string
	data []byte
	perm os.FileMode
}

// writeFiles writes every file aside before it replaces any, so a full disk leaves them all as they were.
// ponytail: still one rename per file; a rename after the writes fails only on a broken filesystem.
func writeFiles(fs ...fileBytes) error {
	tmps := make([]string, 0, len(fs))
	defer func() {
		for _, t := range tmps {
			_ = os.Remove(t)
		}
	}()
	for _, f := range fs {
		tmp, err := stageFile(f)
		if err != nil {
			return err
		}
		tmps = append(tmps, tmp)
	}
	for i, f := range fs {
		if err := os.Rename(tmps[i], f.path); err != nil {
			return err
		}
	}
	return nil
}

func stageFile(f fileBytes) (string, error) {
	tmp, err := os.CreateTemp(filepath.Dir(f.path), "."+filepath.Base(f.path)+".tmp-*")
	if err != nil {
		return "", err
	}
	_, err = tmp.Write(f.data)
	if err == nil {
		err = tmp.Chmod(f.perm)
	}
	if err == nil {
		err = tmp.Sync()
	}
	if cerr := tmp.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		_ = os.Remove(tmp.Name())
		return "", err
	}
	return tmp.Name(), nil
}

// EnableCertRenewal wires the (mTLS-only) cert manager into the service so the RenewalCSR / InstallRenewedCert RPCs are live.
func (s *Service) EnableCertRenewal(cm *CertManager) { s.certMgr = cm }

// RenewalCSR generates a FRESH keypair and returns a CSR for it; the new private key is held PENDING in memory (never sent) until InstallRenewedCert confirms the control-plane-signed cert matches it.
func (s *Service) RenewalCSR(ctx context.Context, req *pb.RenewalCSRRequest) (*pb.RenewalCSRResponse, error) {
	if s.certMgr == nil {
		return nil, status.Error(codes.Unimplemented, "cert renewal is not enabled on this agent")
	}
	_, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "generate key: %v", err)
	}
	csrDER, err := x509.CreateCertificateRequest(rand.Reader, &x509.CertificateRequest{
		Subject: pkix.Name{CommonName: "deplo-agent"},
	}, priv)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "create CSR: %v", err)
	}
	s.pendingMu.Lock()
	s.pendingKey = priv
	s.pendingMu.Unlock()
	csrPem := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE REQUEST", Bytes: csrDER})
	return &pb.RenewalCSRResponse{CsrPem: string(csrPem)}, nil
}

// InstallRenewedCert installs the CA-signed leaf produced from the last RenewalCSR: it checks the cert's public key matches the pending private key, then hot-swaps + persists the materials.
func (s *Service) InstallRenewedCert(ctx context.Context, req *pb.InstallRenewedCertRequest) (*pb.StackResult, error) {
	if s.certMgr == nil {
		return nil, status.Error(codes.Unimplemented, "cert renewal is not enabled on this agent")
	}
	s.pendingMu.Lock()
	priv := s.pendingKey
	s.pendingMu.Unlock()
	if priv == nil {
		return &pb.StackResult{Ok: false, Error: "no pending renewal - call RenewalCSR first"}, nil
	}
	block, _ := pem.Decode([]byte(req.GetCertPem()))
	if block == nil {
		return &pb.StackResult{Ok: false, Error: "cert_pem is not valid PEM"}, nil
	}
	leaf, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		return &pb.StackResult{Ok: false, Error: "parse cert: " + err.Error()}, nil
	}
	certPub, ok := leaf.PublicKey.(ed25519.PublicKey)
	if !ok || !certPub.Equal(priv.Public()) {
		return &pb.StackResult{Ok: false, Error: "renewed cert does not match the pending renewal key"}, nil
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(priv)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "marshal key: %v", err)
	}
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})
	if err := s.certMgr.install([]byte(req.GetCertPem()), keyPEM, []byte(req.GetCaPem())); err != nil {
		return &pb.StackResult{Ok: false, Error: err.Error()}, nil
	}
	s.pendingMu.Lock()
	s.pendingKey = nil
	s.pendingMu.Unlock()
	return &pb.StackResult{Ok: true}, nil
}
