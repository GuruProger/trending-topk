package main

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"io"
	"log"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type testPKI struct {
	caFile         string
	serverCertFile string
	serverKeyFile  string
	clientCertFile string
	clientKeyFile  string
}

func writeTestPEM(t *testing.T, path string, block *pem.Block) {
	t.Helper()
	require.NoError(t, os.WriteFile(path, pem.EncodeToMemory(block), 0o600))
}

func generateTestPKI(t *testing.T) testPKI {
	t.Helper()
	dir := t.TempDir()
	now := time.Now()

	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	caTemplate := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "trending-topk-test-ca"},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign | x509.KeyUsageDigitalSignature,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTemplate, caTemplate, &caKey.PublicKey, caKey)
	require.NoError(t, err)
	caCert, err := x509.ParseCertificate(caDER)
	require.NoError(t, err)
	caFile := filepath.Join(dir, "ca.pem")
	writeTestPEM(t, caFile, &pem.Block{Type: "CERTIFICATE", Bytes: caDER})

	makeLeaf := func(name string, serial int64, extKeyUsage x509.ExtKeyUsage, isServer bool) (string, string) {
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		require.NoError(t, err)
		template := &x509.Certificate{
			SerialNumber: big.NewInt(serial),
			Subject:      pkix.Name{CommonName: name},
			NotBefore:    now.Add(-time.Hour),
			NotAfter:     now.Add(time.Hour),
			KeyUsage:     x509.KeyUsageDigitalSignature,
			ExtKeyUsage:  []x509.ExtKeyUsage{extKeyUsage},
		}
		if isServer {
			template.DNSNames = []string{"localhost"}
			template.IPAddresses = []net.IP{net.ParseIP("127.0.0.1")}
		}
		der, err := x509.CreateCertificate(rand.Reader, template, caCert, &key.PublicKey, caKey)
		require.NoError(t, err)
		keyDER, err := x509.MarshalECPrivateKey(key)
		require.NoError(t, err)

		certFile := filepath.Join(dir, name+".crt")
		keyFile := filepath.Join(dir, name+".key")
		writeTestPEM(t, certFile, &pem.Block{Type: "CERTIFICATE", Bytes: der})
		writeTestPEM(t, keyFile, &pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
		return certFile, keyFile
	}

	serverCertFile, serverKeyFile := makeLeaf("server", 2, x509.ExtKeyUsageServerAuth, true)
	clientCertFile, clientKeyFile := makeLeaf("client", 3, x509.ExtKeyUsageClientAuth, false)

	return testPKI{
		caFile:         caFile,
		serverCertFile: serverCertFile,
		serverKeyFile:  serverKeyFile,
		clientCertFile: clientCertFile,
		clientKeyFile:  clientKeyFile,
	}
}

func badPEMFile(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "bad.pem")
	require.NoError(t, os.WriteFile(path, []byte("not a valid pem"), 0o600))
	return path
}

func missingFile(t *testing.T) string {
	t.Helper()
	return filepath.Join(t.TempDir(), "missing.pem")
}

func TestBuildInternalServerTLSConfig_Empty(t *testing.T) {
	cfg, err := buildInternalServerTLSConfig("", "", "")
	require.NoError(t, err)
	assert.Nil(t, cfg)
}

func TestBuildInternalServerTLSConfig_Errors(t *testing.T) {
	pki := generateTestPKI(t)
	badFile := badPEMFile(t)
	missing := missingFile(t)

	cases := []struct {
		name     string
		certFile string
		keyFile  string
		caFile   string
	}{
		{name: "only cert", certFile: pki.serverCertFile},
		{name: "only key", keyFile: pki.serverKeyFile},
		{name: "invalid cert pem", certFile: badFile, keyFile: pki.serverKeyFile},
		{name: "invalid key pem", certFile: pki.serverCertFile, keyFile: badFile},
		{name: "missing cert", certFile: missing, keyFile: pki.serverKeyFile},
		{name: "missing ca", certFile: pki.serverCertFile, keyFile: pki.serverKeyFile, caFile: missing},
		{name: "invalid ca pem", certFile: pki.serverCertFile, keyFile: pki.serverKeyFile, caFile: badFile},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := buildInternalServerTLSConfig(tc.certFile, tc.keyFile, tc.caFile)
			require.Error(t, err)
			assert.Nil(t, cfg)
		})
	}
}

func TestBuildInternalServerTLSConfig_Valid(t *testing.T) {
	pki := generateTestPKI(t)

	t.Run("server tls", func(t *testing.T) {
		cfg, err := buildInternalServerTLSConfig(pki.serverCertFile, pki.serverKeyFile, "")
		require.NoError(t, err)
		require.NotNil(t, cfg)
		assert.Equal(t, uint16(tls.VersionTLS12), cfg.MinVersion)
		require.Len(t, cfg.Certificates, 1)
		assert.Nil(t, cfg.ClientCAs)
		assert.Equal(t, tls.NoClientCert, cfg.ClientAuth)
	})

	t.Run("mtls", func(t *testing.T) {
		cfg, err := buildInternalServerTLSConfig(pki.serverCertFile, pki.serverKeyFile, pki.caFile)
		require.NoError(t, err)
		require.NotNil(t, cfg)
		assert.Equal(t, uint16(tls.VersionTLS12), cfg.MinVersion)
		require.Len(t, cfg.Certificates, 1)
		assert.Equal(t, tls.RequireAndVerifyClientCert, cfg.ClientAuth)
		assert.NotNil(t, cfg.ClientCAs)
	})
}

func TestBuildPeerHTTPClient_NoTLS(t *testing.T) {
	client, err := buildPeerHTTPClient("", "", "", 3*time.Second)
	require.NoError(t, err)
	require.NotNil(t, client)
	assert.Equal(t, 3*time.Second, client.Timeout)
	if tr, ok := client.Transport.(*http.Transport); ok {
		assert.Nil(t, tr.TLSClientConfig)
		assert.GreaterOrEqual(t, tr.MaxIdleConnsPerHost, 100)
		assert.GreaterOrEqual(t, tr.MaxIdleConns, 200)
	} else {
		t.Fatal("ожидался *http.Transport с настроенным пулом соединений")
	}
}

func TestBuildPeerHTTPClient_Errors(t *testing.T) {
	pki := generateTestPKI(t)
	badFile := badPEMFile(t)
	missing := missingFile(t)

	cases := []struct {
		name     string
		certFile string
		keyFile  string
		caFile   string
	}{
		{name: "cert without key", certFile: pki.clientCertFile},
		{name: "key without cert", keyFile: pki.clientKeyFile},
		{name: "invalid client cert", certFile: badFile, keyFile: pki.clientKeyFile},
		{name: "invalid client key", certFile: pki.clientCertFile, keyFile: badFile},
		{name: "missing ca", caFile: missing},
		{name: "invalid ca pem", caFile: badFile},
		{name: "client cert with missing ca", certFile: pki.clientCertFile, keyFile: pki.clientKeyFile, caFile: missing},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			client, err := buildPeerHTTPClient(tc.certFile, tc.keyFile, tc.caFile, time.Second)
			require.Error(t, err)
			assert.Nil(t, client)
		})
	}
}

func TestBuildPeerHTTPClient_WithTLS(t *testing.T) {
	pki := generateTestPKI(t)

	client, err := buildPeerHTTPClient(pki.clientCertFile, pki.clientKeyFile, pki.caFile, 2*time.Second)
	require.NoError(t, err)
	require.NotNil(t, client)
	assert.Equal(t, 2*time.Second, client.Timeout)

	tr, ok := client.Transport.(*http.Transport)
	require.True(t, ok)
	require.NotNil(t, tr.TLSClientConfig)
	assert.Equal(t, uint16(tls.VersionTLS12), tr.TLSClientConfig.MinVersion)
	require.Len(t, tr.TLSClientConfig.Certificates, 1)
	assert.NotNil(t, tr.TLSClientConfig.RootCAs)
	tr.CloseIdleConnections()
}

func TestPeerHTTPClient_RealMTLSRequest(t *testing.T) {
	pki := generateTestPKI(t)
	serverTLS, err := buildInternalServerTLSConfig(pki.serverCertFile, pki.serverKeyFile, pki.caFile)
	require.NoError(t, err)

	ts := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	}))
	ts.Config.ErrorLog = log.New(io.Discard, "", 0)
	ts.TLS = serverTLS
	ts.StartTLS()
	t.Cleanup(ts.Close)

	t.Run("success with client certificate", func(t *testing.T) {
		client, err := buildPeerHTTPClient(pki.clientCertFile, pki.clientKeyFile, pki.caFile, 2*time.Second)
		require.NoError(t, err)
		t.Cleanup(client.CloseIdleConnections)

		resp, err := client.Get(ts.URL + "/health")
		require.NoError(t, err)
		defer resp.Body.Close()
		body, err := io.ReadAll(resp.Body)
		require.NoError(t, err)
		assert.Equal(t, http.StatusOK, resp.StatusCode)
		assert.Equal(t, "ok", string(body))
	})

	t.Run("fails without client certificate", func(t *testing.T) {
		client, err := buildPeerHTTPClient("", "", pki.caFile, 2*time.Second)
		require.NoError(t, err)
		t.Cleanup(client.CloseIdleConnections)

		resp, err := client.Get(ts.URL + "/health")
		if err == nil {
			_ = resp.Body.Close()
			t.Fatal("ожидалась ошибка mTLS handshake без клиентского сертификата")
		}
	})

	t.Run("fails with untrusted ca", func(t *testing.T) {
		otherPKI := generateTestPKI(t)
		client, err := buildPeerHTTPClient(otherPKI.clientCertFile, otherPKI.clientKeyFile, otherPKI.caFile, 2*time.Second)
		require.NoError(t, err)
		t.Cleanup(client.CloseIdleConnections)

		resp, err := client.Get(ts.URL + "/health")
		if err == nil {
			_ = resp.Body.Close()
			t.Fatal("ожидалась ошибка проверки сертификата сервера с чужим CA")
		}
	})
}
