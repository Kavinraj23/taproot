package discovery

import (
	"fmt"
	"net/netip"
	"reflect"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	"taproot/internal/docker"
	"taproot/internal/model"
)

// hex4 encodes an IPv4 address and port the way /proc/net/tcp shows them: the address as one
// little-endian 32-bit word, the port big-endian, both in uppercase hex.
func hex4(ip string, port int) string {
	a := netip.MustParseAddr(ip).As4()
	return fmt.Sprintf("%02X%02X%02X%02X:%04X", a[3], a[2], a[1], a[0], port)
}

// hex6 encodes an IPv6 address (or an IPv4 one, as v4-mapped) the way /proc/net/tcp6 does:
// four 32-bit words, each little-endian.
func hex6(ip string, port int) string {
	addr := netip.MustParseAddr(ip)
	if addr.Is4() {
		addr = netip.AddrFrom16(addr.As16())
	}
	a := addr.As16()
	var b strings.Builder
	for w := 0; w < 4; w++ {
		for i := 3; i >= 0; i-- {
			fmt.Fprintf(&b, "%02X", a[w*4+i])
		}
	}
	fmt.Fprintf(&b, ":%04X", port)
	return b.String()
}

// connRow builds one /proc/net/tcp-format row with both addresses.
func connRow(local, remote, state string) string {
	return "   0: " + local + " " + remote + " " + state + " 00000000:00000000 00:00000000 00000000   999        0 12345 1 0000000000000000 100 0 0 10 0\n"
}

const established, listening = "01", "0A"

// C1, C2: established and listening rows are kept with decoded addresses; v4-mapped v6
// addresses read the same as plain v4.
func TestParseNetTCPConns(t *testing.T) {
	text := tcpHeader +
		connRow(hex4("10.0.0.2", 40000), hex4("10.0.0.3", 8080), established) +
		connRow(hex4("0.0.0.0", 8080), hex4("0.0.0.0", 0), listening) +
		connRow(hex4("10.0.0.2", 40001), hex4("10.0.0.3", 8080), "06") + // TIME_WAIT: skipped
		"   0: 0A000002:9C40 0A000003 01\n" + // malformed remote: skipped
		connRow(hex6("10.0.0.4", 9092), hex6("10.0.0.5", 51000), established) +
		connRow(hex6("fd00::1", 443), hex6("fd00::2", 50000), established)
	got := parseNetTCPConns(text)
	want := []tcpConnRow{
		{Local: "10.0.0.2:40000", Remote: "10.0.0.3:8080", LocalPort: 40000, Listen: false},
		{Local: "0.0.0.0:8080", Remote: "0.0.0.0:0", LocalPort: 8080, Listen: true},
		{Local: "10.0.0.4:9092", Remote: "10.0.0.5:51000", LocalPort: 9092, Listen: false},
		{Local: "[fd00::1]:443", Remote: "[fd00::2]:50000", LocalPort: 443, Listen: false},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("parseNetTCPConns:\n got  %+v\n want %+v", got, want)
	}
}

// addNetns adds one process in a network namespace with the given tcp and tcp6 tables.
func addNetns(fsys fstest.MapFS, pid, comm, netns, containerID, tcp, tcp6 string) {
	addProc(fsys, pid, comm, comm+"\x00", "", netns)
	if containerID != "" {
		fsys[pid+"/cgroup"] = file("0::/docker/" + containerID + "\n")
	}
	fsys[pid+"/net/tcp"] = file(tcpHeader + tcp)
	fsys[pid+"/net/tcp6"] = file(tcpHeader + tcp6)
}

func connsOf(t *testing.T, fsys fstest.MapFS) []Conn {
	t.Helper()
	procs, err := Scan(fsys)
	if err != nil {
		t.Fatalf("Scan: %v", err)
	}
	return Connections(fsys, procs)
}

// C3: a client end and its mirrored server end make one connection; two sockets count 2.
func TestConnectionsPairsEnds(t *testing.T) {
	fsys := fstest.MapFS{}
	addNetns(fsys, "100", "frontend", "net:[1]", "",
		connRow(hex4("10.0.0.2", 40000), hex4("10.0.0.3", 8080), established)+
			connRow(hex4("10.0.0.2", 40001), hex4("10.0.0.3", 8080), established), "")
	addNetns(fsys, "200", "cart", "net:[2]", "",
		connRow(hex4("0.0.0.0", 8080), hex4("0.0.0.0", 0), listening)+
			connRow(hex4("10.0.0.3", 8080), hex4("10.0.0.2", 40000), established)+
			connRow(hex4("10.0.0.3", 8080), hex4("10.0.0.2", 40001), established), "")
	want := []Conn{{ClientNetns: "net:[1]", ServerNetns: "net:[2]", Port: 8080, Count: 2}}
	if got := connsOf(t, fsys); !reflect.DeepEqual(got, want) {
		t.Errorf("Connections = %+v, want %+v", got, want)
	}
}

// C4: a client whose server isn't on this machine has no mirror, so no connection.
func TestConnectionsNoMirror(t *testing.T) {
	fsys := fstest.MapFS{}
	addNetns(fsys, "100", "frontend", "net:[1]", "",
		connRow(hex4("10.0.0.2", 40000), hex4("142.250.1.1", 443), established), "")
	if got := connsOf(t, fsys); len(got) != 0 {
		t.Errorf("Connections = %+v, want none", got)
	}
}

// C5: a server listening on tcp6 (::) sees an IPv4 client as v4-mapped, and still pairs.
func TestConnectionsV4MappedServer(t *testing.T) {
	fsys := fstest.MapFS{}
	addNetns(fsys, "100", "fraud-detection", "net:[1]", "",
		connRow(hex4("10.0.0.2", 50000), hex4("10.0.0.9", 9092), established), "")
	addNetns(fsys, "200", "java", "net:[2]", "", "",
		connRow(hex6("::", 9092), hex6("::", 0), listening)+
			connRow(hex6("10.0.0.9", 9092), hex6("10.0.0.2", 50000), established))
	want := []Conn{{ClientNetns: "net:[1]", ServerNetns: "net:[2]", Port: 9092, Count: 1}}
	if got := connsOf(t, fsys); !reflect.DeepEqual(got, want) {
		t.Errorf("Connections = %+v, want %+v", got, want)
	}
}

// C6: several processes in one namespace see the same table; it is read once.
func TestConnectionsNamespaceReadOnce(t *testing.T) {
	fsys := fstest.MapFS{}
	client := connRow(hex4("10.0.0.2", 40000), hex4("10.0.0.3", 8080), established)
	addNetns(fsys, "100", "frontend", "net:[1]", "", client, "")
	addNetns(fsys, "101", "frontend", "net:[1]", "", client, "")
	server := connRow(hex4("0.0.0.0", 8080), hex4("0.0.0.0", 0), listening) +
		connRow(hex4("10.0.0.3", 8080), hex4("10.0.0.2", 40000), established)
	addNetns(fsys, "200", "cart", "net:[2]", "", server, "")
	addNetns(fsys, "201", "cart", "net:[2]", "", server, "")
	want := []Conn{{ClientNetns: "net:[1]", ServerNetns: "net:[2]", Port: 8080, Count: 1}}
	if got := connsOf(t, fsys); !reflect.DeepEqual(got, want) {
		t.Errorf("Connections = %+v, want %+v", got, want)
	}
}

// C7: Scan records each process's network namespace.
func TestScanReadsNetns(t *testing.T) {
	fsys := fstest.MapFS{}
	addProc(fsys, "100", "cart", "cart\x00", "", "net:[4026532606]")
	if got := scanByPID(t, fsys)[100].Netns; got != "net:[4026532606]" {
		t.Errorf("Netns = %q, want net:[4026532606]", got)
	}
}

// --- ConnectionPoints ---

func cidOf(n int) string { return fmt.Sprintf("%064x", n) }

var at = time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)

// world is a small Docker VM: a process per namespace, each in its own container.
type world struct {
	procs      []Process
	containers []docker.Container
}

func (w *world) add(n int, name string, proc Process, project, composeService string) string {
	ns := fmt.Sprintf("net:[%d]", n)
	proc.PID, proc.Netns, proc.ContainerID = n, ns, cidOf(n)
	if proc.Name == "" {
		proc.Name = name
	}
	w.procs = append(w.procs, proc)
	w.containers = append(w.containers, docker.Container{ID: cidOf(n), Name: name, Project: project, ComposeService: composeService})
	return ns
}

func point(source, target, port, kind string, n float64) model.Point {
	return model.Point{Metric: ConnectionMetric, Timestamp: at, Value: n, Labels: map[string]string{
		"host": "docker-vm", "source": source, "target": target, "port": port, "target_kind": kind}}
}

func pointsOf(t *testing.T, w world, own string, conns []Conn) []model.Point {
	t.Helper()
	return ConnectionPoints(conns, w.procs, w.containers, own, "docker-vm", at)
}

// P1: ends are named by compose service (container name without one); value is the count.
func TestConnectionPointsNames(t *testing.T) {
	var w world
	fe := w.add(1, "opentelemetry-demo-frontend-1", Process{}, "demo", "frontend")
	cart := w.add(2, "cart-standalone", Process{}, "", "")
	got := pointsOf(t, w, "", []Conn{{ClientNetns: fe, ServerNetns: cart, Port: 8080, Count: 3}})
	want := []model.Point{point("frontend", "cart-standalone", "8080", "service", 3)}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("points:\n got  %+v\n want %+v", got, want)
	}
}

// P2, P3, P4, P6: what's left out.
func TestConnectionPointsDropped(t *testing.T) {
	var w world
	fe := w.add(1, "frontend", Process{}, "demo", "frontend")
	cart := w.add(2, "cart", Process{}, "demo", "cart")
	agent := w.add(3, "agent", Process{}, "taproot", "agent")
	col := w.add(4, "otel-collector", Process{Name: "otelcol-contrib"}, "demo", "otel-collector")
	// A namespace whose process has no container, and one whose container Docker doesn't list.
	w.procs = append(w.procs, Process{PID: 5, Name: "sshd", Netns: "net:[5]"})
	w.procs = append(w.procs, Process{PID: 6, Name: "ghost", Netns: "net:[6]", ContainerID: cidOf(6)})

	conns := []Conn{
		{ClientNetns: agent, ServerNetns: cart, Port: 6379, Count: 1},     // P2: own project, client
		{ClientNetns: fe, ServerNetns: agent, Port: 4318, Count: 1},       // P2: own project, server
		{ClientNetns: fe, ServerNetns: col, Port: 4318, Count: 1},         // P3: to the collector
		{ClientNetns: col, ServerNetns: cart, Port: 6379, Count: 1},       // P3: from the collector
		{ClientNetns: cart, ServerNetns: cart, Port: 9093, Count: 1},      // P4: itself
		{ClientNetns: "net:[5]", ServerNetns: cart, Port: 8080, Count: 1}, // P6: no container
		{ClientNetns: fe, ServerNetns: "net:[6]", Port: 8080, Count: 1},   // P6: not listed
		{ClientNetns: fe, ServerNetns: "net:[99]", Port: 8080, Count: 1},  // P6: unknown namespace
		{ClientNetns: fe, ServerNetns: cart, Port: 8080, Count: 1},        // kept
	}
	want := []model.Point{point("frontend", "cart", "8080", "service", 1)}
	if got := pointsOf(t, w, "taproot", conns); !reflect.DeepEqual(got, want) {
		t.Errorf("points:\n got  %+v\n want %+v", got, want)
	}
}

// P5: the server's kind comes from what its namespace runs.
func TestConnectionPointsTargetKind(t *testing.T) {
	var w world
	app := w.add(1, "accounting", Process{}, "demo", "accounting")
	pg := w.add(2, "astronomy-db", Process{Name: "postgres", Cmdline: []string{"postgres"}}, "demo", "astronomy-db")
	vk := w.add(3, "valkey-cart", Process{Name: "valkey-server", Cmdline: []string{"valkey-server"}}, "demo", "valkey-cart")
	kf := w.add(4, "kafka", Process{Name: "java", Cmdline: []string{"java", "kafka.Kafka"}}, "demo", "kafka")
	jv := w.add(5, "ad", Process{Name: "java", Cmdline: []string{"java", "-jar", "ad.jar"}}, "demo", "ad")
	conns := []Conn{
		{ClientNetns: app, ServerNetns: pg, Port: 5432, Count: 1},
		{ClientNetns: app, ServerNetns: vk, Port: 6379, Count: 1},
		{ClientNetns: app, ServerNetns: kf, Port: 9092, Count: 1},
		{ClientNetns: app, ServerNetns: jv, Port: 9555, Count: 1},
	}
	want := []model.Point{
		point("accounting", "ad", "9555", "service", 1),
		point("accounting", "astronomy-db", "5432", "database", 1),
		point("accounting", "kafka", "9092", "queue", 1),
		point("accounting", "valkey-cart", "6379", "cache", 1),
	}
	if got := pointsOf(t, w, "", conns); !reflect.DeepEqual(got, want) {
		t.Errorf("points:\n got  %+v\n want %+v", got, want)
	}
}

// Two replicas of one service connecting to the same target add up to one point.
func TestConnectionPointsSumsReplicas(t *testing.T) {
	var w world
	a := w.add(1, "demo-frontend-1", Process{}, "demo", "frontend")
	b := w.add(2, "demo-frontend-2", Process{}, "demo", "frontend")
	cart := w.add(3, "cart", Process{}, "demo", "cart")
	conns := []Conn{
		{ClientNetns: a, ServerNetns: cart, Port: 8080, Count: 2},
		{ClientNetns: b, ServerNetns: cart, Port: 8080, Count: 1},
	}
	want := []model.Point{point("frontend", "cart", "8080", "service", 3)}
	if got := pointsOf(t, w, "", conns); !reflect.DeepEqual(got, want) {
		t.Errorf("points:\n got  %+v\n want %+v", got, want)
	}
}
