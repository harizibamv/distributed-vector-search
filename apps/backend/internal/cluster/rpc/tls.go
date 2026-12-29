// Package rpc connects the processes of the cluster with gRPC over mutual TLS.
package rpc

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/hashicorp/raft"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/peer"
)

// Roles in certificates. Only nodes may replicate data or vote.
const (
	RoleNode   = "node"
	RoleClient = "client"
)

const certValidity = 365 * 24 * time.Hour

// LoadTLS reads ca.crt, tls.crt and tls.key from a directory. Both sides must present a certificate of the same CA.
func LoadTLS(dir string) (*tls.Config, error) {
	ca, err := os.ReadFile(filepath.Join(dir, "ca.crt"))
	if err != nil {
		return nil, fmt.Errorf("rpc: read CA: %w", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(ca) {
		return nil, errors.New("rpc: ca.crt holds no certificate")
	}
	cert, err := tls.LoadX509KeyPair(filepath.Join(dir, "tls.crt"), filepath.Join(dir, "tls.key"))
	if err != nil {
		return nil, fmt.Errorf("rpc: read certificate: %w", err)
	}
	return &tls.Config{
		MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{cert},
		RootCAs: pool, ClientCAs: pool, ClientAuth: tls.RequireAndVerifyClientCert,
	}, nil
}

// Caller returns the name and role in the peer's certificate.
func Caller(ctx context.Context) (name, role string) {
	p, ok := peer.FromContext(ctx)
	if !ok {
		return "", ""
	}
	info, ok := p.AuthInfo.(credentials.TLSInfo)
	if !ok || len(info.State.PeerCertificates) == 0 {
		return "", ""
	}
	s := info.State.PeerCertificates[0].Subject
	if len(s.OrganizationalUnit) == 1 {
		role = s.OrganizationalUnit[0]
	}
	return s.CommonName, role
}

// CreateCerts writes a new CA and one directory for each node and for the clients (API and worker). An existing
// CA in dir is used again, so nodes can be added later.
func CreateCerts(dir string, nodes, extraHosts []string) error {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("rpc: create directory: %w", err)
	}
	ca, key, err := loadOrCreateCA(dir)
	if err != nil {
		return err
	}
	for _, n := range nodes {
		if err := issue(dir, n, RoleNode, append([]string{n}, extraHosts...), ca, key); err != nil {
			return err
		}
	}
	return issue(dir, "client", RoleClient, nil, ca, key)
}

func loadOrCreateCA(dir string) (*x509.Certificate, *ecdsa.PrivateKey, error) {
	certPath, keyPath := filepath.Join(dir, "ca.crt"), filepath.Join(dir, "ca.key")
	if pair, err := tls.LoadX509KeyPair(certPath, keyPath); err == nil {
		key, ok := pair.PrivateKey.(*ecdsa.PrivateKey)
		if !ok {
			return nil, nil, errors.New("rpc: the CA key has an unexpected type")
		}
		return pair.Leaf, key, nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, nil, fmt.Errorf("rpc: read CA: %w", err)
	}
	t := &x509.Certificate{
		Subject: pkix.Name{CommonName: "vectordb cluster CA"}, IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
	}
	key, der, err := sign(t, nil, nil)
	if err != nil {
		return nil, nil, err
	}
	if err := writePair(certPath, keyPath, der, key); err != nil {
		return nil, nil, err
	}
	cert, err := x509.ParseCertificate(der)
	return cert, key, err
}

func issue(dir, name, role string, hosts []string, ca *x509.Certificate, caKey *ecdsa.PrivateKey) error {
	t := &x509.Certificate{
		Subject:  pkix.Name{CommonName: name, OrganizationalUnit: []string{role}},
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	if role == RoleNode {
		t.ExtKeyUsage = append(t.ExtKeyUsage, x509.ExtKeyUsageServerAuth)
		for _, h := range slices.Compact(append(hosts, "localhost", "127.0.0.1")) {
			if ip := net.ParseIP(h); ip != nil {
				t.IPAddresses = append(t.IPAddresses, ip)
			} else {
				t.DNSNames = append(t.DNSNames, h)
			}
		}
	}
	key, der, err := sign(t, ca, caKey)
	if err != nil {
		return err
	}
	out := filepath.Join(dir, name)
	if err := os.MkdirAll(out, 0o700); err != nil {
		return fmt.Errorf("rpc: create directory: %w", err)
	}
	if err := writePEM(filepath.Join(out, "ca.crt"), "CERTIFICATE", ca.Raw); err != nil {
		return err
	}
	return writePair(filepath.Join(out, "tls.crt"), filepath.Join(out, "tls.key"), der, key)
}

func sign(t, parent *x509.Certificate, parentKey *ecdsa.PrivateKey) (*ecdsa.PrivateKey, []byte, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, nil, fmt.Errorf("rpc: create key: %w", err)
	}
	if t.SerialNumber, err = rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 120)); err != nil {
		return nil, nil, fmt.Errorf("rpc: create serial number: %w", err)
	}
	t.NotBefore, t.NotAfter = time.Now().Add(-time.Hour), time.Now().Add(certValidity)
	if parent == nil {
		parent, parentKey = t, key
	}
	der, err := x509.CreateCertificate(rand.Reader, t, parent, &key.PublicKey, parentKey)
	if err != nil {
		return nil, nil, fmt.Errorf("rpc: create certificate: %w", err)
	}
	return key, der, nil
}

func writePair(certPath, keyPath string, der []byte, key *ecdsa.PrivateKey) error {
	k, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return fmt.Errorf("rpc: encode key: %w", err)
	}
	if err := writePEM(keyPath, "PRIVATE KEY", k); err != nil {
		return err
	}
	return writePEM(certPath, "CERTIFICATE", der)
}

func writePEM(path, kind string, der []byte) error {
	if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: der}), 0o600); err != nil {
		return fmt.Errorf("rpc: write %s: %w", filepath.Base(path), err)
	}
	return nil
}

// raftStream carries the metadata group's traffic.
type raftStream struct {
	net.Listener
	advertise net.Addr
	tls       *tls.Config
	dial      Dialer
}

// NewRaftStream listens for the metadata group. Other nodes reach it at advertise.
func NewRaftStream(l net.Listener, advertise net.Addr, c *tls.Config, dial Dialer) raft.StreamLayer {
	if dial == nil {
		dial = dialTCP
	}
	c = c.Clone()
	c.VerifyConnection = func(s tls.ConnectionState) error {
		if ou := s.PeerCertificates[0].Subject.OrganizationalUnit; !slices.Equal(ou, []string{RoleNode}) {
			return errors.New("rpc: only nodes may join the metadata group")
		}
		return nil
	}
	return &raftStream{tls.NewListener(l, c), advertise, c, dial}
}

func (s *raftStream) Addr() net.Addr { return s.advertise }

// Dial implements raft.StreamLayer.
func (s *raftStream) Dial(addr raft.ServerAddress, timeout time.Duration) (net.Conn, error) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	raw, err := s.dial(ctx, string(addr))
	if err != nil {
		return nil, err
	}
	c := s.tls.Clone()
	if c.ServerName, _, err = net.SplitHostPort(string(addr)); err != nil {
		return nil, errors.Join(err, raw.Close())
	}
	conn := tls.Client(raw, c)
	if err := conn.HandshakeContext(ctx); err != nil {
		return nil, errors.Join(err, raw.Close())
	}
	return conn, nil
}
