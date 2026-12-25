package hostnet

import (
	"fmt"
	"net/netip"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lesomnus/shale/api"
)

const (
	lan       = api.HostInterfaceKind_HOST_INTERFACE_KIND_LAN
	vpn       = api.HostInterfaceKind_HOST_INTERFACE_KIND_VPN
	container = api.HostInterfaceKind_HOST_INTERFACE_KIND_CONTAINER
	loopback  = api.HostInterfaceKind_HOST_INTERFACE_KIND_LOOPBACK
)

// device is an interface as /sys shows it.
type device struct {
	name     string
	physical bool
	devtype  string
	arphrd   string
	// has are other entries of its directory: tun_flags, master, bridge,
	// lower_eth0.
	has []string
}

// fake writes a /sys and a /proc with the devices and the routes.
func fake(t *testing.T, devices []device, routes, routes6 string) string {
	t.Helper()
	root := t.TempDir()
	put := func(path, text string) {
		require.NoError(t, os.MkdirAll(filepath.Dir(filepath.Join(root, path)), 0o755))
		require.NoError(t, os.WriteFile(filepath.Join(root, path), []byte(text), 0o644))
	}
	require.NoError(t, os.MkdirAll(filepath.Join(root, "sys/class/net"), 0o755))
	for _, d := range devices {
		dir := "devices/virtual/net/" + d.name
		if d.physical {
			dir = "devices/pci0000:00/0000:00:01.2/net/" + d.name
		}
		uevent := "INTERFACE=" + d.name + "\n"
		if d.devtype != "" {
			uevent = "DEVTYPE=" + d.devtype + "\n" + uevent
		}
		put("sys/"+dir+"/uevent", uevent)
		arphrd := d.arphrd
		if arphrd == "" {
			arphrd = "1"
		}
		put("sys/"+dir+"/type", arphrd+"\n")
		for _, f := range d.has {
			put("sys/"+dir+"/"+f, "")
		}
		require.NoError(t, os.Symlink("../../"+dir, filepath.Join(root, "sys/class/net", d.name)))
	}
	put("proc/net/route", "Iface\tDestination\tGateway \tFlags\tRefCnt\tUse\tMetric\tMask\t\tMTU\tWindow\tIRTT\n"+routes)
	put("proc/net/ipv6_route", routes6)

	return root
}

func route(name string, metric int) string {
	return fmt.Sprintf("%s\t00000000\t0102010A\t0003\t0\t0\t%d\t00000000\t0\t0\t0\n", name, metric)
}

func route6(name, flags string) string {
	const zero = "00000000000000000000000000000000"

	return fmt.Sprintf("%s 00 %s 00 fe800000000000000000000000000001 00000400 00000001 00000000 %s %8s\n", zero, zero, flags, name)
}

func up(name string, addrs ...string) Interface {
	v := Interface{Name: name, Up: true, Loopback: name == "lo", MAC: "02:00:00:00:00:01"}
	for _, a := range addrs {
		v.Addrs = append(v.Addrs, netip.MustParsePrefix(a))
	}

	return v
}

// TestKinds is what each interface is, by what the kernel says of it: its
// name decides only between tunnels.
func TestKinds(t *testing.T) {
	const addr = "10.0.0.1/24"
	eth0 := device{name: "eth0", physical: true}
	cases := []struct {
		what    string
		devices []device
		routes  string
		want    api.HostInterfaceKind // Of the first device.
	}{
		{"loopback", []device{{name: "lo", arphrd: "772"}}, "", loopback},
		{"a port", []device{eth0}, "", lan},
		{"a port named as Docker names its bridge", []device{{name: "docker0", physical: true}}, "", lan},
		{"Wi-Fi", []device{{name: "wlp3s0", physical: true, devtype: "wlan"}}, "", lan},
		{"Docker's bridge", []device{{name: "docker0", devtype: "bridge", has: []string{"bridge", "lower_veth1"}}, {name: "veth1"}}, "", container},
		{"a bridge of no known name over containers", []device{{name: "lab", devtype: "bridge", has: []string{"bridge", "lower_veth1"}}, {name: "veth1"}}, "", container},
		{"a bridge the port is in", []device{{name: "br0", devtype: "bridge", has: []string{"bridge", "lower_eth0", "lower_veth1"}}, eth0, {name: "veth1"}}, "", lan},
		{"a bridge named as Docker's with the port in it", []device{{name: "br-0123456789ab", devtype: "bridge", has: []string{"lower_eth0"}}, eth0}, "", lan},
		{"a VLAN", []device{{name: "eth0.10", devtype: "vlan", has: []string{"lower_eth0"}}, eth0}, "", lan},
		{"a VLAN on a bond", []device{{name: "bond0.10", devtype: "vlan", has: []string{"lower_bond0"}}, {name: "bond0", devtype: "bond", has: []string{"lower_eth0"}}, eth0}, "", lan},
		{"an overlay over the port", []device{{name: "flannel.1", devtype: "vxlan", has: []string{"lower_eth0"}}, eth0}, "", container},
		{"a veth", []device{{name: "veth12ab"}}, "", container},
		{"the veth a container has for eth0", []device{{name: "eth0"}}, route("eth0", 0), lan},
		{"kube-proxy's dummy", []device{{name: "kube-ipvs0"}}, "", container},
		{"Podman's bridge", []device{{name: "podman0", devtype: "bridge"}}, "", container},
		{"WireGuard", []device{{name: "office", devtype: "wireguard", arphrd: "65534"}}, "", vpn},
		{"Tailscale", []device{{name: "tailscale0", arphrd: "65534", has: []string{"tun_flags"}}}, "", vpn},
		{"a VPN with the default route", []device{{name: "tun0", arphrd: "65534", has: []string{"tun_flags"}}}, route("tun0", 0), vpn},
		{"Calico's WireGuard", []device{{name: "wireguard.cali", devtype: "wireguard"}}, "", container},
		{"Calico's IPIP", []device{{name: "tunl0", arphrd: "768"}}, "", container},
		{"a virtual machine's tap", []device{{name: "tap3", has: []string{"tun_flags", "master"}}}, "", container},
		{"a loop of devices", []device{{name: "a0", has: []string{"lower_b0"}}, {name: "b0", has: []string{"lower_a0"}}}, "", container},
	}
	for _, c := range cases {
		t.Run(c.what, func(t *testing.T) {
			s := System{
				Root: fake(t, c.devices, c.routes, ""),
				List: func() ([]Interface, error) { return []Interface{up(c.devices[0].name, addr)}, nil },
			}
			all := s.All()
			require.Len(t, all, 1, "a node reports it whatever it is")
			require.Equal(t, c.want, all[0].GetKind())
			if c.want == lan || c.want == vpn {
				require.Len(t, s.Reachable(), 1)
			} else {
				require.Empty(t, s.Reachable())
			}
		})
	}
}

// TestReport is a whole machine: what is left out for every host, what for
// a producer, and which interface has the default route.
func TestReport(t *testing.T) {
	down := up("eth1", "10.9.0.1/24")
	down.Up = false
	s := System{
		Root: fake(t, []device{
			{name: "lo", arphrd: "772"}, {name: "docker0", devtype: "bridge"}, {name: "eth0", physical: true}, {name: "eth1", physical: true},
			{name: "wlan0", physical: true}, {name: "wg0", devtype: "wireguard"}, {name: "usb0", physical: true},
		}, route("wlan0", 600)+route("eth0", 100), ""),
		List: func() ([]Interface, error) {
			return []Interface{
				up("lo", "127.0.0.1/8", "::1/128"), up("docker0", "172.17.0.1/16"), up("eth0", "10.1.2.80/24", "2001:db8::80/64", "fe80::1/64"),
				down, up("wlan0", "10.12.1.5/24"), up("wg0", "10.99.0.2/32"), up("usb0", "169.254.3.4/16"),
			}, nil
		},
	}
	names := func(vs []*api.HostInterface) (out []string) {
		for _, v := range vs {
			out = append(out, v.GetName())
		}

		return out
	}
	// The resolver takes the first that fits, so the order is the system's.
	require.Equal(t, []string{"lo", "docker0", "eth0", "wlan0", "wg0"}, names(s.All()))
	got := s.Reachable()
	require.Equal(t, []string{"eth0", "wlan0", "wg0"}, names(got))
	require.Equal(t, []string{"10.1.2.80/24", "2001:db8::80/64"}, got[0].GetAddresses())
	require.Equal(t, "02:00:00:00:00:01", got[0].GetMac())
	require.True(t, got[0].GetDefaultRoute())
	require.False(t, got[1].GetDefaultRoute(), "its metric is higher")

	address, addresses := Locate(s.All())
	require.Equal(t, "10.1.2.80", address)
	require.Equal(t, "eth0=10.1.2.80 eth0=2001:db8::80 wlan0=10.12.1.5 wg0=10.99.0.2", addresses)
}

func TestDefaultRoute(t *testing.T) {
	primary := func(s System, ifs ...Interface) string {
		_, v := s.defaultRoutes(ifs)

		return v
	}
	t.Run("IPv6 alone", func(t *testing.T) {
		require.Equal(t, "eth1", primary(System{Root: fake(t, nil, "", route6("lo", "00200200")+route6("eth1", "00000003"))}))
	})
	t.Run("IPv4 before IPv6", func(t *testing.T) {
		require.Equal(t, "eth0", primary(System{Root: fake(t, nil, route("eth0", 5000), route6("eth1", "00000003"))}))
	})
	t.Run("none", func(t *testing.T) {
		require.Empty(t, primary(System{Root: fake(t, nil, "eth0\t0002010A\t00000000\t0001\t0\t0\t100\t00FFFFFF\t0\t0\t0\n", "")}))
	})
	t.Run("without /proc, by the address it calls from", func(t *testing.T) {
		s := System{Root: t.TempDir(), Outbound: func() netip.Addr { return netip.MustParseAddr("192.168.1.7") }}
		require.Equal(t, "en0", primary(s, up("en1", "10.0.0.1/8"), up("en0", "192.168.1.7/24")))
	})
}

// TestWithoutSys is a system with no /sys: macOS, by its names.
func TestWithoutSys(t *testing.T) {
	s := System{
		Root:     t.TempDir(),
		Outbound: func() netip.Addr { return netip.MustParseAddr("192.168.1.7") },
		List: func() ([]Interface, error) {
			return []Interface{up("lo0", "10.0.0.9/8"), up("bridge100", "192.168.64.1/24"), up("en0", "192.168.1.7/24"), up("utun4", "100.64.0.3/32")}, nil
		},
	}
	address, addresses := Locate(s.Reachable())
	require.Equal(t, "192.168.1.7", address)
	require.Contains(t, addresses, "utun4=100.64.0.3")
	require.NotContains(t, addresses, "bridge100")
}

func TestBounded(t *testing.T) {
	var ifs []Interface
	for i := range 70 {
		v := up(fmt.Sprintf("eth%d", i))
		for j := range 70 {
			v.Addrs = append(v.Addrs, netip.PrefixFrom(netip.AddrFrom4([4]byte{10, 0, byte(i), byte(j)}), 24))
		}
		ifs = append(ifs, v)
	}
	got := System{Root: t.TempDir(), Outbound: func() netip.Addr { return netip.Addr{} }, List: func() ([]Interface, error) { return ifs, nil }}.All()
	require.Len(t, got, 64)
	require.Len(t, got[0].GetAddresses(), 64)
}

// TestLocate is what the CP makes of a report, an older node's with bare
// names and addresses included.
func TestLocate(t *testing.T) {
	v := func(name string, kind api.HostInterfaceKind, addrs ...string) *api.HostInterface {
		return api.HostInterface_builder{Name: name, Kind: kind, Addresses: addrs}.Build()
	}
	const unsaid = api.HostInterfaceKind_HOST_INTERFACE_KIND_UNSPECIFIED
	for _, c := range []struct {
		what string
		ifs  []*api.HostInterface
		want string
	}{
		{"nothing", nil, ""},
		{"an older node", []*api.HostInterface{v("lo", unsaid, "127.0.0.1", "::1"), v("docker0", unsaid, "172.17.0.1"), v("eth0", unsaid, "10.1.2.80")}, "10.1.2.80"},
		{"a VPN after a LAN", []*api.HostInterface{v("wg0", vpn, "10.99.0.2/32"), v("eth0", lan, "10.1.2.80/24")}, "10.1.2.80"},
		{"a VPN alone", []*api.HostInterface{v("docker0", container, "172.17.0.1/16"), v("wg0", vpn, "10.99.0.2/32")}, "10.99.0.2"},
		{"IPv4 before IPv6", []*api.HostInterface{v("eth0", lan, "2001:db8::1/64", "10.1.2.80/24")}, "10.1.2.80"},
		{"only plumbing", []*api.HostInterface{v("docker0", container, "172.17.0.1/16"), v("lo", loopback, "127.0.0.1/8")}, ""},
	} {
		t.Run(c.what, func(t *testing.T) {
			got, _ := Locate(c.ifs)
			require.Equal(t, c.want, got)
		})
	}
}

// TestThisMachine reads the real thing: whatever it has, no loopback.
func TestThisMachine(t *testing.T) {
	for _, v := range Reachable() {
		require.NotEqual(t, "lo", v.GetName())
		require.NotEmpty(t, v.GetAddresses())
	}
	t.Log(Locate(All()))
}
