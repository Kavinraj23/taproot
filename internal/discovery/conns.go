package discovery

import (
	"encoding/hex"
	"io/fs"
	"net/netip"
	"path"
	"slices"
	"strconv"
	"strings"
	"time"

	"taproot/internal/docker"
	"taproot/internal/model"
)

// Connection edges (M5 task 2, docs/decisions/0009): which containers have TCP connections open
// to which, found by matching both ends of each connection in /proc.
//
// Every container has its own network namespace, and /proc/<pid>/net/tcp lists the sockets of
// the namespace that pid is in. Inside one Docker VM both ends of a connection between two
// containers are visible: the client's row reads local C, remote S; the server's reads local S,
// remote C. The server end is the one whose local port is a port its namespace listens on.

// ConnectionMetric is the metric the agent sends one point of per (client, server, port) on each
// scan, valued at the number of open connections.
const ConnectionMetric = "tcp_connections"

const tcpEstablished = "01"

// Conn is one or more open TCP connections from a client namespace to a server namespace's port.
type Conn struct {
	ClientNetns string
	ServerNetns string
	Port        int // the server's listening port
	Count       int // open connections between the two on that port
}

// tcpConnRow is one row of /proc/net/tcp or tcp6 with both addresses decoded. Addresses are
// "ip:port" (IPv6 as "[ip]:port"), and v4-mapped IPv6 addresses are written as IPv4, so a row
// from tcp6 and one from tcp name the same endpoint the same way.
type tcpConnRow struct {
	Local, Remote string
	LocalPort     int
	Listen        bool // LISTEN, otherwise ESTABLISHED; other states are dropped
}

// parseNetTCPConns reads /proc/net/tcp or tcp6 text and returns its LISTEN and ESTABLISHED rows.
// Malformed rows are skipped.
func parseNetTCPConns(text string) []tcpConnRow {
	var out []tcpConnRow
	lines := strings.Split(text, "\n")
	for _, line := range lines[min(1, len(lines)):] { // first line is the header
		f := strings.Fields(line)
		// sl local rem st ...
		if len(f) < 4 || (f[3] != tcpEstablished && f[3] != tcpListen) {
			continue
		}
		local, ok := decodeAddrPort(f[1])
		if !ok {
			continue
		}
		remote, ok := decodeAddrPort(f[2])
		if !ok {
			continue
		}
		out = append(out, tcpConnRow{
			Local: local.String(), Remote: remote.String(),
			LocalPort: int(local.Port()), Listen: f[3] == tcpListen,
		})
	}
	return out
}

// decodeAddrPort decodes "0100007F:1538" (IPv4) or a 32-digit IPv6 address with its port. The
// kernel prints the address as 32-bit words in host byte order (little-endian on x86 and arm64),
// so each word's bytes are reversed; the port is plain big-endian hex.
func decodeAddrPort(s string) (netip.AddrPort, bool) {
	addrHex, portHex, ok := strings.Cut(s, ":")
	if !ok || (len(addrHex) != 8 && len(addrHex) != 32) {
		return netip.AddrPort{}, false
	}
	raw, err := hex.DecodeString(addrHex)
	if err != nil {
		return netip.AddrPort{}, false
	}
	port, err := strconv.ParseUint(portHex, 16, 16)
	if err != nil {
		return netip.AddrPort{}, false
	}
	for w := 0; w < len(raw); w += 4 {
		raw[w], raw[w+1], raw[w+2], raw[w+3] = raw[w+3], raw[w+2], raw[w+1], raw[w]
	}
	var addr netip.Addr
	if len(raw) == 4 {
		addr = netip.AddrFrom4([4]byte(raw))
	} else {
		addr = netip.AddrFrom16([16]byte(raw)).Unmap()
	}
	return netip.AddrPortFrom(addr, uint16(port)), true
}

// Connections pairs the client and server ends of every open TCP connection between the network
// namespaces of procs (as Scan returns them), reading each namespace's tables once. A client
// whose server isn't in any of the namespaces (somewhere outside the VM) gives nothing. The
// result is sorted by client, server and port.
func Connections(fsys fs.FS, procs []Process) []Conn {
	var order []string
	pids := map[string][]int{}
	for _, p := range procs {
		if p.Netns == "" {
			continue
		}
		if _, ok := pids[p.Netns]; !ok {
			order = append(order, p.Netns)
		}
		pids[p.Netns] = append(pids[p.Netns], p.PID)
	}

	type clientEnd struct {
		netns, local, remote string
		port                 int
	}
	servers := map[string]string{} // "local|remote" of a server end -> its namespace
	var clients []clientEnd
	for _, ns := range order {
		rows, ok := readNetns(fsys, pids[ns])
		if !ok {
			continue
		}
		listening := map[int]bool{}
		for _, r := range rows {
			if r.Listen {
				listening[r.LocalPort] = true
			}
		}
		for _, r := range rows {
			switch {
			case r.Listen:
			case listening[r.LocalPort]:
				servers[r.Local+"|"+r.Remote] = ns
			default:
				if ap, err := netip.ParseAddrPort(r.Remote); err == nil {
					clients = append(clients, clientEnd{ns, r.Local, r.Remote, int(ap.Port())})
				}
			}
		}
	}

	counts := map[Conn]int{}
	for _, c := range clients {
		if srv, ok := servers[c.remote+"|"+c.local]; ok {
			counts[Conn{ClientNetns: c.netns, ServerNetns: srv, Port: c.port}]++
		}
	}
	out := make([]Conn, 0, len(counts))
	for k, n := range counts {
		k.Count = n
		out = append(out, k)
	}
	slices.SortFunc(out, func(a, b Conn) int {
		if c := strings.Compare(a.ClientNetns, b.ClientNetns); c != 0 {
			return c
		}
		if c := strings.Compare(a.ServerNetns, b.ServerNetns); c != 0 {
			return c
		}
		return a.Port - b.Port
	})
	return out
}

// readNetns reads tcp and tcp6 of the first of pids that can still be read (one may have exited).
func readNetns(fsys fs.FS, pids []int) ([]tcpConnRow, bool) {
	for _, pid := range pids {
		dir := strconv.Itoa(pid)
		var rows []tcpConnRow
		read := false
		for _, name := range []string{"tcp", "tcp6"} {
			b, err := fs.ReadFile(fsys, path.Join(dir, "net", name))
			if err != nil {
				continue
			}
			read = true
			rows = append(rows, parseNetTCPConns(string(b))...)
		}
		if read {
			return rows, true
		}
	}
	return nil, false
}

// ConnectionPoints turns connections into tcp_connections points, one per (source, target,
// port), labelled with the host and the server's kind, at time at. Each end is named after its
// container's compose service (the container name without one), the names spans use too.
//
// Left out: an end with no container or one Docker doesn't list (nothing to name it by); either
// end in the agent's own compose project ownProject (Taproot doesn't map itself); either end
// running an OpenTelemetry collector (telemetry leaving the shop isn't a dependency, and would
// make the collector look shared by every service); and a container talking to itself.
//
// target_kind uses the graph's node kinds (graph.KindQueue, ...), from what the server's
// namespace runs: Postgres is a database, Valkey a cache, Kafka a queue, the rest services.
func ConnectionPoints(conns []Conn, procs []Process, containers []docker.Container, ownProject, host string, at time.Time) []model.Point {
	byID := make(map[string]docker.Container, len(containers))
	for _, c := range containers {
		byID[c.ID] = c
	}
	nsProcs := map[string][]Process{}
	for _, p := range procs {
		if p.Netns != "" {
			nsProcs[p.Netns] = append(nsProcs[p.Netns], p)
		}
	}

	type end struct {
		name, project, kind string
		collector           bool
	}
	ends := map[string]*end{}
	lookup := func(ns string) *end {
		if e, ok := ends[ns]; ok {
			return e
		}
		var e *end
		ps := nsProcs[ns]
		for _, p := range ps {
			c, ok := byID[p.ContainerID]
			if p.ContainerID == "" || !ok {
				continue
			}
			e = &end{name: ContainerName(c), project: c.Project, kind: nodeKind(ps)}
			for _, q := range ps {
				if strings.HasPrefix(q.Name, "otelcol") {
					e.collector = true
				}
			}
			break
		}
		ends[ns] = e
		return e
	}

	type key struct{ source, target, port, kind string }
	sums := map[key]int{}
	for _, c := range conns {
		src, dst := lookup(c.ClientNetns), lookup(c.ServerNetns)
		switch {
		case src == nil || dst == nil:
		case ownProject != "" && (src.project == ownProject || dst.project == ownProject):
		case src.collector || dst.collector:
		case src.name == dst.name:
		default:
			sums[key{src.name, dst.name, strconv.Itoa(c.Port), dst.kind}] += c.Count
		}
	}

	keys := make([]key, 0, len(sums))
	for k := range sums {
		keys = append(keys, k)
	}
	slices.SortFunc(keys, func(a, b key) int {
		return strings.Compare(a.source+"\x00"+a.target+"\x00"+a.port, b.source+"\x00"+b.target+"\x00"+b.port)
	})
	out := make([]model.Point, 0, len(keys))
	for _, k := range keys {
		out = append(out, model.Point{
			Metric:    ConnectionMetric,
			Labels:    map[string]string{"host": host, "source": k.source, "target": k.target, "port": k.port, "target_kind": k.kind},
			Timestamp: at,
			Value:     float64(sums[k]),
		})
	}
	return out
}

// ContainerName is the name Taproot gives a container everywhere it names one as a component:
// graph nodes, connection points, per-container metrics. It's the compose service, or the
// container name without one, which is also what the demo's spans call the service.
func ContainerName(c docker.Container) string {
	if c.ComposeService != "" {
		return c.ComposeService
	}
	return c.Name
}

// nodeKind is what a namespace's processes make it in the graph (graph.Kind* values).
func nodeKind(procs []Process) string {
	for _, s := range Identify(procs) {
		switch s.Kind {
		case "postgres":
			return "database"
		case "valkey":
			return "cache"
		case "kafka":
			return "queue"
		}
	}
	return "service"
}
