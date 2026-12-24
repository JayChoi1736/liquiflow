package fanout

import (
	"math"
	"net"
	"net/http"
	"net/netip"
	"slices"
	"strings"
	"time"

	"github.com/gobwas/ws"
)

// attemptSpan is the time over which Options.ConnectLimit counts.
const attemptSpan = 5 * time.Minute

// window counts events in time spans of a fixed length. The first event after
// the end of a span starts the next one.
type window struct {
	start time.Duration
	n     int
}

// wait returns how long an event at t has to wait for room, 0 if there is room.
func (w window) wait(t, span time.Duration, limit int) time.Duration {
	if limit <= 0 || w.n < limit || t >= w.start+span {
		return 0
	}
	return w.start + span - t
}

func (w *window) add(t, span time.Duration) {
	if w.n == 0 || t >= w.start+span {
		*w = window{start: t}
	}
	w.n++
}

// attempts counts the connection attempts of each client.
type attempts struct {
	clients map[netip.Addr]window
	swept   time.Duration
}

func (a *attempts) add(client netip.Addr, t time.Duration) {
	if t >= a.swept+attemptSpan {
		for ip, w := range a.clients {
			if t >= w.start+attemptSpan {
				delete(a.clients, ip)
			}
		}
		a.swept = t
	}
	w := a.clients[client]
	w.add(t, attemptSpan)
	a.clients[client] = w
}

// refusal says why Accept did not upgrade a request.
type refusal struct {
	status     int
	retryAfter time.Duration
	reason     string
}

func (r *refusal) Error() string { return r.reason }

// retrySeconds is the value of the Retry-After header, which has no fractions.
func (r *refusal) retrySeconds() int { return int(math.Ceil(r.retryAfter.Seconds())) }

// checkHandshake refuses what the upgrader would refuse. The upgrader answers
// in plain text, and only after it has taken the socket from net/http.
func checkHandshake(req *http.Request) *refusal {
	h := req.Header
	version := h.Get("Sec-WebSocket-Version")
	upgrade := slices.ContainsFunc(strings.Split(h.Get("Connection"), ","), func(option string) bool {
		return strings.EqualFold(strings.TrimSpace(option), "upgrade")
	})
	switch {
	case !req.ProtoAtLeast(1, 1):
		return &refusal{http.StatusHTTPVersionNotSupported, 0, ws.ErrHandshakeBadProtocol.Error()}
	case req.Method != http.MethodGet || req.Host == "" || !upgrade || !strings.EqualFold(h.Get("Upgrade"), "websocket") ||
		len(h.Get("Sec-WebSocket-Key")) != 24 || version == "":
		return &refusal{http.StatusBadRequest, 0, "the request is not a WebSocket handshake"}
	case version != "13":
		return &refusal{http.StatusUpgradeRequired, 0, ws.ErrHandshakeUpgradeRequired.Error()}
	}
	return nil
}

// ClientIP returns the address that the limits for each client count. It
// believes X-Forwarded-For only if the request comes from a trusted proxy. An
// IPv6 client stands for its /64 network, because one client can use all of it.
func ClientIP(req *http.Request, trusted []netip.Prefix) netip.Addr {
	host, _, err := net.SplitHostPort(req.RemoteAddr)
	if err != nil {
		host = req.RemoteAddr
	}
	ip := parseIP(host)
	hops := strings.Join(req.Header.Values("X-Forwarded-For"), ",")
	for hops != "" && contains(trusted, ip) {
		i := strings.LastIndexByte(hops, ',')
		hop := parseIP(strings.TrimSpace(hops[i+1:]))
		if !hop.IsValid() {
			break
		}
		ip, hops = hop, hops[:max(i, 0)]
	}
	if ip.Is6() {
		return netip.PrefixFrom(ip, 64).Masked().Addr()
	}
	return ip
}

// parseIP returns the zero Addr for text that is no address.
func parseIP(s string) netip.Addr {
	ip, _ := netip.ParseAddr(s)
	return ip.Unmap().WithZone("")
}

func contains(networks []netip.Prefix, ip netip.Addr) bool {
	for _, n := range networks {
		if n.Contains(ip) {
			return true
		}
	}
	return false
}
