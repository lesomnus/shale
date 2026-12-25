// Package hostnet is a machine's network interfaces as a host reports them
// (§34.10): which are networks it can be reached on, which are tunnels an
// operator may reach it by, and which are the plumbing of its own
// containers and virtual machines.
package hostnet

import (
	"bufio"
	"math"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/lesomnus/shale/api"
)

// most bounds a report as the CP does: so many interfaces, and so many
// addresses to one. A machine with more (kube-ipvs0 holds one address a
// service) reports the first of them rather than being refused.
const most = 64

// Interface is one interface as the operating system lists it.
type Interface struct {
	Name     string
	MAC      string
	Up       bool
	Loopback bool
	Addrs    []netip.Prefix
}

// System is where the facts are read from; the zero one is this machine.
type System struct {
	// Root is what /sys and /proc are under; "/" when empty.
	Root string
	// List are the interfaces, in the operating system's order.
	List func() ([]Interface, error)
	// Outbound is the address this machine would call the world from, asked
	// where there is no /proc/net to read its routes from.
	Outbound func() netip.Addr
}

// All is every interface that is up with an address that is not
// link-local, loopback and containers' included, each with its kind: what
// a node, a relay and a satellite report, whose list the address resolver
// chooses from.
func All() []*api.HostInterface { return System{}.All() }

// Reachable is those of All this machine can be reached on from another:
// the kinds LAN and VPN. It is what every other kind of host reports.
func Reachable() []*api.HostInterface { return System{}.Reachable() }

func (s System) Reachable() []*api.HostInterface {
	return bounded(slices.DeleteFunc(s.all(), func(v *api.HostInterface) bool {
		k := v.GetKind()

		return k != api.HostInterfaceKind_HOST_INTERFACE_KIND_LAN && k != api.HostInterfaceKind_HOST_INTERFACE_KIND_VPN
	}))
}

func (s System) All() []*api.HostInterface { return bounded(s.all()) }

func bounded(vs []*api.HostInterface) []*api.HostInterface { return vs[:min(len(vs), most)] }

func (s System) all() []*api.HostInterface {
	list := s.List
	if list == nil {
		list = system
	}
	ifs, err := list()
	if err != nil {
		return nil
	}
	routes, primary := s.defaultRoutes(ifs)
	var out []*api.HostInterface
	for _, i := range ifs {
		if !i.Up {
			continue
		}
		var addrs []string
		for _, a := range i.Addrs {
			if !a.Addr().IsLinkLocalUnicast() && len(addrs) < most {
				addrs = append(addrs, a.String())
			}
		}
		if len(addrs) == 0 {
			continue
		}
		out = append(out, api.HostInterface_builder{
			Name:         i.Name,
			Addresses:    addrs,
			Mac:          i.MAC,
			Kind:         s.kind(i, routes[i.Name]),
			DefaultRoute: primary != "" && i.Name == primary,
		}.Build())
	}

	return out
}

// system lists this machine's interfaces.
func system() ([]Interface, error) {
	ifs, err := net.Interfaces()
	if err != nil {
		return nil, err
	}
	var out []Interface
	for _, i := range ifs {
		v := Interface{Name: i.Name, MAC: i.HardwareAddr.String(), Up: i.Flags&net.FlagUp != 0, Loopback: i.Flags&net.FlagLoopback != 0}
		addrs, err := i.Addrs()
		if err != nil {
			continue
		}
		for _, a := range addrs {
			n, ok := a.(*net.IPNet)
			if !ok {
				continue
			}
			ip, ok := netip.AddrFromSlice(n.IP)
			if !ok {
				continue
			}
			ones, bits := n.Mask.Size()
			if ip.Is4In6() && bits == 128 {
				ones -= 96
			}
			v.Addrs = append(v.Addrs, netip.PrefixFrom(ip.Unmap(), ones))
		}
		out = append(out, v)
	}

	return out, nil
}

// kind says what an interface is. The kernel's word is taken over the
// name's: the name decides only where there is no /sys, and between two
// tunnels, which the kernel does not tell apart.
func (s System) kind(i Interface, routed bool) api.HostInterfaceKind {
	if i.Loopback {
		return api.HostInterfaceKind_HOST_INTERFACE_KIND_LOOPBACK
	}
	if !exists(s.sys(i.Name)) {
		k := named(i.Name)
		if routed && k == api.HostInterfaceKind_HOST_INTERFACE_KIND_CONTAINER {
			k = api.HostInterfaceKind_HOST_INTERFACE_KIND_LAN
		}

		return k
	}
	switch {
	case s.tunnel(i.Name):
		// A tap in a bridge is a virtual machine's, and Calico and Cilium
		// have WireGuard and IPIP tunnels of their own between nodes.
		if exists(s.sys(i.Name, "master")) || named(i.Name) == api.HostInterfaceKind_HOST_INTERFACE_KIND_CONTAINER {
			return api.HostInterfaceKind_HOST_INTERFACE_KIND_CONTAINER
		}

		return api.HostInterfaceKind_HOST_INTERFACE_KIND_VPN
	case routed, s.wired(i.Name, 0):
		// What carries the default route is how the machine is reached,
		// whatever it is made of: a bridge the machine's own port is in, or
		// the veth a container has for an eth0.
		return api.HostInterfaceKind_HOST_INTERFACE_KIND_LAN
	default:
		return api.HostInterfaceKind_HOST_INTERFACE_KIND_CONTAINER
	}
}

func (s System) path(elem ...string) string {
	root := s.Root
	if root == "" {
		root = "/"
	}

	return filepath.Join(append([]string{root}, elem...)...)
}

func (s System) sys(name string, elem ...string) string {
	return s.path(append([]string{"sys/class/net", name}, elem...)...)
}

func exists(path string) bool {
	_, err := os.Stat(path)

	return err == nil
}

// devtype is what the driver calls the device: bridge, vlan, wireguard.
func (s System) devtype(name string) string {
	b, _ := os.ReadFile(s.sys(name, "uevent"))
	for _, l := range strings.Split(string(b), "\n") {
		if v, ok := strings.CutPrefix(l, "DEVTYPE="); ok {
			return strings.TrimSpace(v)
		}
	}

	return ""
}

// tunnel says whether the interface is a point the machine's packets are
// wrapped at: TUN and TAP, WireGuard, PPP, IP in IP, SIT, GRE.
func (s System) tunnel(name string) bool {
	if exists(s.sys(name, "tun_flags")) {
		return true
	}
	switch s.devtype(name) {
	case "wireguard", "ppp":
		return true
	}
	b, _ := os.ReadFile(s.sys(name, "type"))
	switch strings.TrimSpace(string(b)) {
	case "512", "768", "769", "776", "778", "823": // ARPHRD_PPP, TUNNEL, TUNNEL6, SIT, IPGRE, IP6GRE
		return true
	}

	return false
}

// wired says whether the interface is a device of the machine's, or stands
// on one: a bond, a VLAN, a bridge a port of the machine is in. Docker's
// bridge stands on nothing but its containers' veths. An overlay (VXLAN,
// Geneve) names the device it goes out by as one it stands on, and is a
// network of its own all the same.
func (s System) wired(name string, depth int) bool {
	to, err := os.Readlink(s.sys(name))
	if err != nil || depth > 8 {
		return false
	}
	if !strings.Contains(filepath.ToSlash(to), "devices/virtual/") {
		return true
	}
	switch s.devtype(name) {
	case "vxlan", "geneve":
		return false
	}
	es, _ := os.ReadDir(s.sys(name))
	for _, e := range es {
		if lower, ok := strings.CutPrefix(e.Name(), "lower_"); ok && s.wired(lower, depth+1) {
			return true
		}
	}

	return false
}

// dockerBridge is a bridge of a Docker network of the user's own; `br-lan`
// is somebody's LAN.
var dockerBridge = regexp.MustCompile(`^br-[0-9a-f]{12}$`)

var (
	plumbing = []string{
		"docker", "veth", "cni", "flannel", "cali", "tunl", "wireguard.cali", "wg-v6.cali", "vxlan", "cilium", "lxc", "lxd",
		"virbr", "vnet", "kube-", "nodelocaldns", "podman", "weave",
		// macOS: its virtual machines', and Wi-Fi's to its neighbours.
		"bridge", "vmenet", "vmnet", "awdl", "llw", "anpi",
	}
	tunnels = []string{"wg", "tailscale", "tun", "tap", "utun", "zt", "ppp", "ipsec", "nebula", "netbird"}
)

// named is an interface's kind by its name alone.
func named(name string) api.HostInterfaceKind {
	has := func(vs []string) bool {
		return slices.ContainsFunc(vs, func(v string) bool { return strings.HasPrefix(name, v) })
	}
	switch {
	case name == "lo":
		return api.HostInterfaceKind_HOST_INTERFACE_KIND_LOOPBACK
	case has(plumbing), dockerBridge.MatchString(name):
		return api.HostInterfaceKind_HOST_INTERFACE_KIND_CONTAINER
	case has(tunnels):
		return api.HostInterfaceKind_HOST_INTERFACE_KIND_VPN
	default:
		return api.HostInterfaceKind_HOST_INTERFACE_KIND_LAN
	}
}

// defaultRoutes are the interfaces with a default route, and the one of
// them the kernel takes first: IPv4's by its metric, or IPv6's where there
// is none for IPv4.
func (s System) defaultRoutes(ifs []Interface) (map[string]bool, string) {
	out := map[string]bool{}
	if !exists(s.path("proc/net/route")) {
		outbound := s.Outbound
		if outbound == nil {
			outbound = dialed
		}
		from := outbound()
		for _, i := range ifs {
			if from.IsValid() && slices.ContainsFunc(i.Addrs, func(p netip.Prefix) bool { return p.Addr() == from }) {
				return map[string]bool{i.Name: true}, i.Name
			}
		}

		return out, ""
	}
	const up, reject = 0x1, 0x200
	var primary string
	best := uint64(math.MaxUint64)
	take := func(name string, flags, metric uint64) {
		if flags&up == 0 || flags&reject != 0 || name == "lo" {
			return
		}
		out[name] = true
		if metric < best {
			primary, best = name, metric
		}
	}
	// Iface Destination Gateway Flags RefCnt Use Metric Mask ...
	for _, f := range rows(s.path("proc/net/route")) {
		if len(f) >= 8 && f[1] == "00000000" && f[7] == "00000000" {
			flags, err := strconv.ParseUint(f[3], 16, 64)
			metric, err2 := strconv.ParseUint(f[6], 10, 64)
			if err == nil && err2 == nil {
				take(f[0], flags, metric)
			}
		}
	}
	if primary != "" {
		best = 0 // An IPv6 route is not taken over it.
	}
	// destination length source length next-hop metric refcnt use flags iface
	for _, f := range rows(s.path("proc/net/ipv6_route")) {
		if len(f) >= 10 && strings.Trim(f[0], "0") == "" && f[1] == "00" {
			metric, err := strconv.ParseUint(f[5], 16, 64)
			flags, err2 := strconv.ParseUint(f[8], 16, 64)
			if err == nil && err2 == nil {
				take(f[9], flags, metric)
			}
		}
	}

	return out, primary
}

func rows(path string) [][]string {
	f, err := os.Open(path)
	if err != nil {
		return nil
	}
	defer f.Close()
	var out [][]string
	for sc := bufio.NewScanner(f); sc.Scan(); {
		out = append(out, strings.Fields(sc.Text()))
	}

	return out
}

// dialed asks the operating system by connecting a UDP socket to an address
// of documentation's, which sends nothing.
func dialed() netip.Addr {
	for _, to := range []string{"192.0.2.1:9", "[2001:db8::1]:9"} {
		c, err := net.Dial("udp", to)
		if err != nil {
			continue
		}
		a, ok := c.LocalAddr().(*net.UDPAddr)
		c.Close()
		if ok {
			return a.AddrPort().Addr().Unmap().WithZone("")
		}
	}

	return netip.Addr{}
}

// Locate is where to try to reach a host that reported these (HostNetwork):
// the one address to try first, and every one as `interface=address`, in
// the same order. That is the interface with the default route, then the
// other LANs, then the VPNs, and IPv4 before IPv6 in each. A host that does
// not say the kinds of its interfaces is taken by their names.
func Locate(ifs []*api.HostInterface) (address string, addresses string) {
	type entry struct {
		name string
		addr netip.Addr
		rank int
	}
	var all []entry
	for _, i := range ifs {
		k := i.GetKind()
		if k == api.HostInterfaceKind_HOST_INTERFACE_KIND_UNSPECIFIED {
			k = named(i.GetName())
		}
		rank := 2
		switch k {
		case api.HostInterfaceKind_HOST_INTERFACE_KIND_LAN:
		case api.HostInterfaceKind_HOST_INTERFACE_KIND_VPN:
			rank = 4
		default:
			continue
		}
		if i.GetDefaultRoute() && rank == 2 {
			rank = 0
		}
		for _, v := range i.GetAddresses() {
			ip, _, _ := strings.Cut(v, "/")
			a, err := netip.ParseAddr(ip)
			if err != nil {
				continue
			}
			a = a.Unmap().WithZone("")
			if a.IsLoopback() || a.IsUnspecified() || a.IsLinkLocalUnicast() || a.IsMulticast() {
				continue
			}
			r := rank
			if a.Is6() {
				r++
			}
			all = append(all, entry{i.GetName(), a, r})
		}
	}
	if len(all) == 0 {
		return "", ""
	}
	slices.SortStableFunc(all, func(a, b entry) int { return a.rank - b.rank })
	vs := make([]string, len(all))
	for i, e := range all {
		vs[i] = e.name + "=" + e.addr.String()
	}

	return all[0].addr.String(), strings.Join(vs, " ")
}
