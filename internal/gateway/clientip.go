// File: internal/gateway/clientip.go
// Author: Asifur Rahman
// Purpose: Works out the caller's IP: a trusted proxy header only from trusted peers, else the connection.

package gateway

import (
	"net/http"
	"net/netip"
	"strings"

	"github.com/asifrahman2003/floodGate/internal/config"
)

// Reasons the trusted header was not used, for the fallback metric.
const (
	fallbackUntrustedPeer = "untrusted_peer" // header sent by a peer not in trusted_proxies
	fallbackMissing       = "missing"        // trusted peer, no header
	fallbackRepeated      = "repeated"       // the header appears more than once
	fallbackInvalid       = "invalid"        // the value is not an IP address
)

// ipResolver finds the address that identifies a caller.
//
// X-Forwarded-For is never read: anyone can send it, and each proxy appends
// to it, so picking the right entry depends on knowing every hop. A single
// header that the edge proxy overwrites, such as CF-Connecting-IP, read only
// from peers known to be that proxy, has neither problem.
type ipResolver struct {
	header  string // canonical form; empty means use the connection address
	proxies []netip.Prefix
	v6Bits  int
}

func newIPResolver(c config.ClientIP) ipResolver {
	return ipResolver{
		header:  http.CanonicalHeaderKey(c.TrustedHeader),
		proxies: c.Proxies,
		v6Bits:  c.IPv6Prefix,
	}
}

// clientAddr returns the caller's address and, if the trusted header was
// configured but not used, why not.
func (r ipResolver) clientAddr(req *http.Request) (addr netip.Addr, fallback string) {
	peer := peerAddr(req)
	if r.header == "" {
		return peer, ""
	}
	values := req.Header[r.header]
	if !r.trusted(peer) {
		if len(values) > 0 {
			return peer, fallbackUntrustedPeer
		}
		return peer, ""
	}
	switch len(values) {
	case 0:
		return peer, fallbackMissing
	case 1:
	default:
		return peer, fallbackRepeated
	}
	a, err := netip.ParseAddr(strings.TrimSpace(values[0]))
	if err != nil {
		return peer, fallbackInvalid
	}
	return a.Unmap().WithZone(""), ""
}

func (r ipResolver) trusted(peer netip.Addr) bool {
	for _, p := range r.proxies {
		if p.Contains(peer) {
			return true
		}
	}
	return false
}

// key turns an address into a limiter key. IPv6 addresses are cut to their
// network prefix (a /64 by default), since one caller usually holds a whole
// prefix and could otherwise rotate addresses to dodge the limit.
func (r ipResolver) key(a netip.Addr) string {
	if a.Is6() {
		if p, err := a.Prefix(r.v6Bits); err == nil {
			return p.String()
		}
	}
	return a.String()
}

// peerAddr is the address of whoever opened the TCP connection, which a
// client cannot fake.
func peerAddr(req *http.Request) netip.Addr {
	ap, err := netip.ParseAddrPort(req.RemoteAddr)
	if err != nil {
		// Only possible for requests that did not come off a TCP listener,
		// such as some tests. An invalid address still makes a stable key.
		return netip.Addr{}
	}
	return ap.Addr().Unmap().WithZone("")
}
