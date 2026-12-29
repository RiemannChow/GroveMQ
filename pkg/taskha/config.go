package taskha

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net/url"
	"os"
	"strings"

	v3 "go.etcd.io/etcd/client/v3"
)

// Dial uses the system trust store unless a private CA is specified.
// All members must use the same transport.
func Dial(endpoints, ca, cert, key string) (*v3.Client, error) {
	cfg := v3.Config{DialTimeout: timeout, MaxCallSendMsgSize: 8 << 20, MaxCallRecvMsgSize: 68 << 20}
	scheme := ""
	for _, address := range strings.Split(endpoints, ",") {
		address = strings.TrimSpace(address)
		u, err := url.Parse(address)
		if err != nil || u.Hostname() == "" || u.User != nil || u.Path != "" || u.RawQuery != "" || u.Fragment != "" || (u.Scheme != "https" && u.Scheme != "http") || (scheme != "" && scheme != u.Scheme) {
			return nil, errors.New("invalid or mixed task etcd endpoints")
		}
		scheme = u.Scheme
		cfg.Endpoints = append(cfg.Endpoints, address)
	}
	if scheme == "https" {
		conf := &tls.Config{MinVersion: tls.VersionTLS12}
		if ca != "" {
			roots := x509.NewCertPool()
			pem, err := os.ReadFile(ca)
			if err != nil {
				return nil, err
			}
			if !roots.AppendCertsFromPEM(pem) {
				return nil, errors.New("invalid etcd CA")
			}
			conf.RootCAs = roots
		}
		if cert != "" || key != "" {
			pair, err := tls.LoadX509KeyPair(cert, key)
			if err != nil {
				return nil, err
			}
			conf.Certificates = []tls.Certificate{pair}
		}
		cfg.TLS = conf
	} else if ca != "" || cert != "" || key != "" {
		return nil, errors.New("task etcd certificates require https")
	}
	return v3.New(cfg)
}
