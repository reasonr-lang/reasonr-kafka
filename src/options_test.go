package kafka

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"math/big"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/reasonr-lang/reasonr-engine/port"
	"github.com/reasonr-lang/reasonr-engine/port/registry"
)

// TestClientOptions: the brokers, TLS and SASL of engine.yaml — a missing
// part, a file that is not there or not PEM, a certificate without its
// key, a mechanism not supported and a password's empty variable are
// errors; a self-signed CA with a client pair and each SASL mechanism make
// a client (compiler plan 0061, C2).
func TestClientOptions(t *testing.T) {
	dir := t.TempDir()
	ca, cert, key := selfSigned(t, dir)
	notPEM := filepath.Join(dir, "x.txt")
	os.WriteFile(notPEM, []byte("not a certificate"), 0o644)
	t.Setenv("REASONR_TEST_KAFKA_PASSWORD", "secret")
	for yaml, want := range map[string]string{
		"{}":                                 "set brokers",
		"{brokers: [b:9092], timeout: soon}": "timeout",
		"{brokers: [b:9092], tls: {colour: red}}":                                                                     "colour",
		"{brokers: [b:9092], tls: {ca_file: /no/such/file}}":                                                          "no such file",
		fmt.Sprintf("{brokers: [b:9092], tls: {ca_file: %q}}", notPEM):                                                "no PEM certificates",
		fmt.Sprintf("{brokers: [b:9092], tls: {cert_file: %q}}", cert):                                                "set together",
		fmt.Sprintf("{brokers: [b:9092], tls: {cert_file: %q, key_file: %q}}", cert, notPEM):                          "tls",
		"{brokers: [b:9092], sasl: {mechanism: plain}}":                                                               "set user and password_env",
		"{brokers: [b:9092], sasl: {mechanism: plain, user: u, password_env: REASONR_TEST_KAFKA_NONE}}":               "is empty",
		"{brokers: [b:9092], sasl: {mechanism: gssapi, user: u, password_env: REASONR_TEST_KAFKA_PASSWORD}}":          "not supported",
		"{brokers: [b:9092], sasl: {mechanism: plain, user: u, password_env: REASONR_TEST_KAFKA_PASSWORD, realm: x}}": "realm",
	} {
		if _, err := newClient(node(t, yaml)); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v, want %q", yaml, err, want)
		}
	}
	for _, yaml := range []string{
		"{brokers: [b:9092], tls: {}}",
		fmt.Sprintf("{brokers: [b:9092], tls: {ca_file: %q, cert_file: %q, key_file: %q}}", ca, cert, key),
		"{brokers: [b:9092], sasl: {mechanism: plain, user: u, password_env: REASONR_TEST_KAFKA_PASSWORD}}",
		"{brokers: [b:9092], sasl: {mechanism: scram-sha-256, user: u, password_env: REASONR_TEST_KAFKA_PASSWORD}}",
		"{brokers: [b:9092], sasl: {mechanism: scram-sha-512, user: u, password_env: REASONR_TEST_KAFKA_PASSWORD}}",
	} {
		c, err := newClient(node(t, yaml))
		if err != nil {
			t.Errorf("%s: %v", yaml, err)
			continue
		}
		c.Close()
	}
}

// TestRequestTopics: the integration transport describes and creates its
// topics for the engine (port.TopicBroker).
func TestRequestTopics(t *testing.T) {
	addr := broker(t)
	tr, err := newRequests(node(t, fmt.Sprintf("type: kafka\nbrokers: [%s]\ntopic: %q\ntimeout: 3s\n", addr, prefix()+".{tenant}.{system}")), registry.Deps{})
	if err != nil {
		t.Fatal(err)
	}
	q := tr.(*Requests)
	defer q.Close()
	name := prefix() + ".made"
	ctx := context.Background()
	if err := q.CreateTopics(ctx, []string{name}, port.TopicSettings{Partitions: 2, Replication: 1}); err != nil {
		t.Fatal(err)
	}
	got, err := q.DescribeTopics(ctx, []string{name, prefix() + ".none"})
	if err != nil || got[name] != 2 || len(got) != 1 {
		t.Errorf("described %v %v", got, err)
	}
}

// selfSigned writes a CA's certificate and a client's certificate and key
// signed by it.
func selfSigned(t *testing.T, dir string) (ca, cert, key string) {
	t.Helper()
	caKey, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "test CA"}, NotBefore: time.Now().Add(-time.Hour),
		NotAfter: time.Now().Add(time.Hour), IsCA: true, KeyUsage: x509.KeyUsageCertSign, BasicConstraintsValid: true}
	caDER, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	clientKey, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	ctmpl := &x509.Certificate{SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: "client"}, NotBefore: time.Now().Add(-time.Hour),
		NotAfter: time.Now().Add(time.Hour), ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}}
	cDER, err := x509.CreateCertificate(rand.Reader, ctmpl, tmpl, &clientKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	kDER, _ := x509.MarshalECPrivateKey(clientKey)
	write := func(name, typ string, der []byte) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, pem.EncodeToMemory(&pem.Block{Type: typ, Bytes: der}), 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	return write("ca.pem", "CERTIFICATE", caDER), write("client.pem", "CERTIFICATE", cDER), write("client.key", "EC PRIVATE KEY", kDER)
}
