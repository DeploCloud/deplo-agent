package server

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/DeploCloud/deplo-agent/internal/netguard"
)

const gitRefsPath = "/info/refs"

var errRefusedRedirect = errors.New("refused redirect")

// followGitRedirects is where git really has to fetch cloneURL from, and the credential to send there.
// The control plane vetted cloneURL's own host; any other host a redirect names must be a public address.
func followGitRedirects(ctx context.Context, cloneURL, authHeader string) (string, string, error) {
	origin, err := url.Parse(cloneURL)
	if err != nil || (origin.Scheme != "https" && origin.Scheme != "http") {
		return cloneURL, authHeader, nil
	}
	refs := *origin
	refs.Path = strings.TrimSuffix(origin.Path, "/") + gitRefsPath
	refs.RawPath = ""
	refs.RawQuery = "service=git-upload-pack"

	keepsAuth := func(to *url.URL) bool {
		return strings.EqualFold(to.Hostname(), origin.Hostname()) && (to.Scheme == "https" || origin.Scheme == "http")
	}
	var trusted sync.Map
	trusted.Store(strings.ToLower(origin.Hostname()), true)
	dialer := &net.Dialer{Timeout: 10 * time.Second}
	client := &http.Client{
		Timeout: 30 * time.Second,
		Transport: &http.Transport{
			DisableKeepAlives: true,
			// The server's own outbound proxy dials for us, and it may sit on a private address.
			Proxy: func(r *http.Request) (*url.URL, error) {
				p, err := http.ProxyFromEnvironment(r)
				if p != nil {
					trusted.Store(strings.ToLower(p.Hostname()), true)
				}
				return p, err
			},
			DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
				host, port, err := net.SplitHostPort(addr)
				if err != nil {
					return nil, err
				}
				if _, ok := trusted.Load(strings.ToLower(host)); ok {
					return dialer.DialContext(ctx, network, addr)
				}
				ips, err := netguard.AllowedIPs(ctx, host)
				if err != nil {
					return nil, fmt.Errorf("%w: %v", errRefusedRedirect, err)
				}
				return dialer.DialContext(ctx, network, net.JoinHostPort(ips[0].String(), port))
			},
		},
		CheckRedirect: func(r *http.Request, via []*http.Request) error {
			if len(via) >= 10 {
				return errors.New("too many redirects")
			}
			if !keepsAuth(r.URL) {
				r.Header.Del("Authorization")
			}
			return nil
		},
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, refs.String(), nil)
	if err != nil {
		return cloneURL, authHeader, nil
	}
	// Some servers answer a browser with their web page instead of the repository.
	req.Header.Set("User-Agent", "git/2.0 (deplo-agent)")
	if v, ok := strings.CutPrefix(authHeader, "Authorization: "); ok {
		req.Header.Set("Authorization", v)
	}
	res, err := client.Do(req)
	if errors.Is(err, errRefusedRedirect) {
		return "", "", errors.New("the git server redirects to a private or unknown address, so nothing was cloned: use the repository's final address instead")
	}
	if err != nil {
		// Git runs into the same failure and explains it better.
		return cloneURL, authHeader, nil
	}
	_ = res.Body.Close()
	final := *res.Request.URL
	path, ok := strings.CutSuffix(final.Path, gitRefsPath)
	if !ok || final.String() == refs.String() {
		return cloneURL, authHeader, nil
	}
	final.Path, final.RawPath, final.RawQuery, final.Fragment, final.User = path, "", "", "", nil
	if !keepsAuth(&final) {
		authHeader = ""
	}
	return final.String(), authHeader, nil
}
