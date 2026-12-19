package main

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net/http"
	"os"
	"time"
)

// buildInternalServerTLSConfig собирает TLS-конфиг для отдельного internal-listener.
// Если задан clientCA, включается mTLS (RequireAndVerifyClientCert).
func buildInternalServerTLSConfig(certFile, keyFile, clientCAFile string) (*tls.Config, error) {
	if certFile == "" && keyFile == "" {
		return nil, nil
	}
	if certFile == "" || keyFile == "" {
		return nil, fmt.Errorf("internal TLS требует одновременно cert и key")
	}
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, fmt.Errorf("загрузка TLS-сертификата internal-listener: %w", err)
	}
	tlsCfg := &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{cert},
	}
	if clientCAFile != "" {
		pool, err := loadCertPool(clientCAFile)
		if err != nil {
			return nil, err
		}
		tlsCfg.ClientCAs = pool
		tlsCfg.ClientAuth = tls.RequireAndVerifyClientCert
	}
	return tlsCfg, nil
}

// buildPeerHTTPClient создаёт HTTP-клиент для запросов к /internal/top пиров.
// При заданных cert/key клиент предъявляет свой сертификат (mTLS), а CA
// используется для проверки сертификата сервера-пира.
func buildPeerHTTPClient(certFile, keyFile, caFile string, timeout time.Duration) (*http.Client, error) {
	if certFile == "" && keyFile == "" && caFile == "" {
		transport := http.DefaultTransport.(*http.Transport).Clone()
		transport.TLSClientConfig = nil
		return newPeerHTTPClient(transport, timeout), nil
	}
	tlsCfg := &tls.Config{MinVersion: tls.VersionTLS12}
	if certFile != "" || keyFile != "" {
		if certFile == "" || keyFile == "" {
			return nil, fmt.Errorf("TLS клиента требует одновременно cert и key")
		}
		cert, err := tls.LoadX509KeyPair(certFile, keyFile)
		if err != nil {
			return nil, fmt.Errorf("загрузка клиентского TLS-сертификата: %w", err)
		}
		tlsCfg.Certificates = []tls.Certificate{cert}
	}
	if caFile != "" {
		pool, err := loadCertPool(caFile)
		if err != nil {
			return nil, err
		}
		tlsCfg.RootCAs = pool
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.TLSClientConfig = tlsCfg
	return newPeerHTTPClient(transport, timeout), nil
}

// newPeerHTTPClient создаёт HTTP-клиент Merger с пулом keep-alive соединений,
// достаточным для высокой конкурентности публичного API: без этого дефолтный
// MaxIdleConnsPerHost=2 приводил к пересозданию соединений на каждом запросе.
func newPeerHTTPClient(transport *http.Transport, timeout time.Duration) *http.Client {
	if transport == nil {
		transport = http.DefaultTransport.(*http.Transport).Clone()
	}
	transport.MaxIdleConns = 200
	transport.MaxIdleConnsPerHost = 100
	transport.IdleConnTimeout = 90 * time.Second
	return &http.Client{Timeout: timeout, Transport: transport}
}

func loadCertPool(caFile string) (*x509.CertPool, error) {
	pemData, err := os.ReadFile(caFile)
	if err != nil {
		return nil, fmt.Errorf("чтение CA-файла %s: %w", caFile, err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pemData) {
		return nil, fmt.Errorf("CA-файл %s не содержит валидных PEM-сертификатов", caFile)
	}
	return pool, nil
}
