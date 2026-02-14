package executors

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const (
	maxResponseBody = 10 << 20
	fetchTimeout    = 30 * time.Second
)

type fetchURLPayload struct {
	URL string `json:"url"`
}

type fetchURLResult struct {
	StatusCode int    `json:"status_code"`
	Bytes      int64  `json:"bytes"`
	SHA256     string `json:"sha256"`
}

// FetchURL performs an HTTP GET and returns the response status, body size, and SHA-256 hash.
func FetchURL(ctx context.Context, payload json.RawMessage) (json.RawMessage, error) {
	var p fetchURLPayload
	if err := json.Unmarshal(payload, &p); err != nil {
		return nil, fmt.Errorf("fetch_url: invalid payload: %w", err)
	}

	if err := validateURL(p.URL); err != nil {
		return nil, fmt.Errorf("fetch_url: %w", err)
	}

	// Use a fallback timeout if context has no deadline.
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, fetchTimeout)
		defer cancel()
	}

	client := &http.Client{
		Transport: &http.Transport{
			DialContext: safeDialContext,
		},
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, p.URL, nil)
	if err != nil {
		return nil, fmt.Errorf("fetch_url: build request: %w", err)
	}

	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("fetch_url: do request: %w", err)
	}
	defer resp.Body.Close()

	hasher := sha256.New()
	limited := io.LimitReader(resp.Body, maxResponseBody+1) // +1 to detect overflow
	n, err := io.Copy(hasher, limited)
	if err != nil {
		return nil, fmt.Errorf("fetch_url: read body: %w", err)
	}
	if n > maxResponseBody {
		return nil, fmt.Errorf("fetch_url: response body exceeds %d bytes", maxResponseBody)
	}

	result := fetchURLResult{
		StatusCode: resp.StatusCode,
		Bytes:      n,
		SHA256:     hex.EncodeToString(hasher.Sum(nil)),
	}

	data, err := json.Marshal(result)
	if err != nil {
		return nil, fmt.Errorf("fetch_url: marshal result: %w", err)
	}
	return data, nil
}

func validateURL(raw string) error {
	if raw == "" {
		return errors.New("url is required")
	}
	u, err := url.Parse(raw)
	if err != nil {
		return fmt.Errorf("invalid url: %w", err)
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "http" && scheme != "https" {
		return fmt.Errorf("unsupported scheme %q (only http and https)", u.Scheme)
	}
	if u.Host == "" {
		return errors.New("url has no host")
	}
	return nil
}

// safeDialContext prevents SSRF by blocking connections to private and loopback addresses.
func safeDialContext(ctx context.Context, network, addr string) (net.Conn, error) {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return nil, fmt.Errorf("fetch_url: invalid address %q: %w", addr, err)
	}

	ips, err := net.DefaultResolver.LookupIPAddr(ctx, host)
	if err != nil {
		return nil, fmt.Errorf("fetch_url: resolve %q: %w", host, err)
	}

	for _, ip := range ips {
		if isPrivateIP(ip.IP) {
			return nil, fmt.Errorf("fetch_url: blocked connection to private address %s", ip.IP)
		}
	}

	// Dial only the resolved IPs to prevent TOCTOU issues.
	var dialer net.Dialer
	for _, ip := range ips {
		target := net.JoinHostPort(ip.IP.String(), port)
		conn, dialErr := dialer.DialContext(ctx, network, target)
		if dialErr == nil {
			return conn, nil
		}
		err = dialErr
	}
	return nil, err
}

func isPrivateIP(ip net.IP) bool {
	return ip.IsLoopback() ||
		ip.IsPrivate() ||
		ip.IsLinkLocalUnicast() ||
		ip.IsLinkLocalMulticast() ||
		ip.IsUnspecified()
}
