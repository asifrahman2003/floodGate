// File: internal/gateway/clientip_test.go
// Author: Asifur Rahman
// Purpose: Tests client-IP resolution against spoofing: untrusted peers, X-Forwarded-For, bad values, IPv6.

package gateway

import (
	"net/http/httptest"
	"net/netip"
	"testing"

	"github.com/asifrahman2003/floodGate/internal/config"
)

func resolver(header string, proxies ...string) ipResolver {
	c := config.ClientIP{TrustedHeader: header, IPv6Prefix: 64}
	for _, p := range proxies {
		c.Proxies = append(c.Proxies, netip.MustParsePrefix(p))
	}
	return newIPResolver(c)
}

func TestClientAddr(t *testing.T) {
	cf := resolver("CF-Connecting-IP", "10.0.0.0/8")
	none := resolver("")

	cases := []struct {
		name         string
		r            ipResolver
		peer         string
		headers      map[string][]string
		want, reason string
	}{
		{"no header configured: the connection address", none, "203.0.113.9:5000",
			map[string][]string{"Cf-Connecting-Ip": {"1.2.3.4"}, "X-Forwarded-For": {"5.6.7.8"}}, "203.0.113.9", ""},
		{"trusted peer: the header", cf, "10.1.2.3:5000",
			map[string][]string{"Cf-Connecting-Ip": {"1.2.3.4"}}, "1.2.3.4", ""},
		{"untrusted peer sending the header: ignored", cf, "203.0.113.9:5000",
			map[string][]string{"Cf-Connecting-Ip": {"1.2.3.4"}}, "203.0.113.9", fallbackUntrustedPeer},
		{"untrusted peer without the header: no fallback to report", cf, "203.0.113.9:5000",
			nil, "203.0.113.9", ""},
		{"X-Forwarded-For is never read, even from a trusted peer", cf, "10.1.2.3:5000",
			map[string][]string{"X-Forwarded-For": {"1.2.3.4"}}, "10.1.2.3", fallbackMissing},
		{"header sent twice", cf, "10.1.2.3:5000",
			map[string][]string{"Cf-Connecting-Ip": {"1.2.3.4", "5.6.7.8"}}, "10.1.2.3", fallbackRepeated},
		{"a list is not one address", cf, "10.1.2.3:5000",
			map[string][]string{"Cf-Connecting-Ip": {"1.2.3.4, 5.6.7.8"}}, "10.1.2.3", fallbackInvalid},
		{"not an address", cf, "10.1.2.3:5000",
			map[string][]string{"Cf-Connecting-Ip": {"<script>"}}, "10.1.2.3", fallbackInvalid},
		{"spaces around the value are fine", cf, "10.1.2.3:5000",
			map[string][]string{"Cf-Connecting-Ip": {" 1.2.3.4 "}}, "1.2.3.4", ""},
		{"IPv4-mapped IPv6 counts as the IPv4 address", cf, "10.1.2.3:5000",
			map[string][]string{"Cf-Connecting-Ip": {"::ffff:1.2.3.4"}}, "1.2.3.4", ""},
		{"IPv4-mapped peer is checked as IPv4", cf, "[::ffff:10.1.2.3]:5000",
			map[string][]string{"Cf-Connecting-Ip": {"1.2.3.4"}}, "1.2.3.4", ""},
		{"IPv6 header value", cf, "10.1.2.3:5000",
			map[string][]string{"Cf-Connecting-Ip": {"2001:db8::1"}}, "2001:db8::1", ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			req := httptest.NewRequest("GET", "/", nil)
			req.RemoteAddr = c.peer
			for k, vs := range c.headers {
				req.Header[k] = vs
			}
			got, reason := c.r.clientAddr(req)
			if got.String() != c.want || reason != c.reason {
				t.Fatalf("got %s (fallback %q), want %s (fallback %q)", got, reason, c.want, c.reason)
			}
		})
	}
}

func TestKeyGroupsIPv6ByPrefix(t *testing.T) {
	r := resolver("")
	key := func(s string) string { return r.key(netip.MustParseAddr(s)) }

	if a, b := key("2001:db8:1:2::1"), key("2001:db8:1:2:ffff:ffff:ffff:ffff"); a != b {
		t.Errorf("same /64 gave different keys: %s, %s", a, b)
	}
	if a, b := key("2001:db8:1:2::1"), key("2001:db8:1:3::1"); a == b {
		t.Errorf("different /64s gave the same key %s", a)
	}
	if got := key("192.0.2.7"); got != "192.0.2.7" {
		t.Errorf("IPv4 key = %s, want the address itself", got)
	}
}

func TestPeerAddrWithoutTCP(t *testing.T) {
	req := httptest.NewRequest("GET", "/", nil)
	req.RemoteAddr = "pipe"
	if a := peerAddr(req); a.IsValid() {
		t.Fatalf("peerAddr(%q) = %s, want the invalid address", req.RemoteAddr, a)
	}
}
