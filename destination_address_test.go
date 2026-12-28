package mux

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"github.com/sagernet/sing/common/buf"
	"github.com/sagernet/sing/common/bufio"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
)

type destinationTestConn struct {
	reader  *bytes.Reader
	written bytes.Buffer
}

func (c *destinationTestConn) Read(p []byte) (int, error)       { return c.reader.Read(p) }
func (c *destinationTestConn) Write(p []byte) (int, error)      { return c.written.Write(p) }
func (c *destinationTestConn) Close() error                     { return nil }
func (c *destinationTestConn) LocalAddr() net.Addr              { return &net.TCPAddr{} }
func (c *destinationTestConn) RemoteAddr() net.Addr             { return &net.TCPAddr{} }
func (c *destinationTestConn) SetDeadline(time.Time) error      { return nil }
func (c *destinationTestConn) SetReadDeadline(time.Time) error  { return nil }
func (c *destinationTestConn) SetWriteDeadline(time.Time) error { return nil }

var destinationTestAddresses = []struct {
	name        string
	destination M.Socksaddr
}{
	{name: "domain", destination: M.ParseSocksaddr("example.com:53")},
	{name: "ipv4", destination: M.ParseSocksaddr("203.0.113.7:5353")},
	{name: "ipv6", destination: M.ParseSocksaddr("[2001:db8::7]:8053")},
}

const destinationTestPayload = "configured-destination-payload"

func destinationTestStream(payload []byte, response bool) []byte {
	stream := make([]byte, 0, 1+2+len(payload))
	if response {
		stream = append(stream, statusSuccess)
	}
	var length [2]byte
	binary.BigEndian.PutUint16(length[:], uint16(len(payload)))
	stream = append(stream, length[:]...)
	return append(stream, payload...)
}

func newDestinationTestConn(stream []byte) N.ExtendedConn {
	return bufio.NewExtendedConn(&destinationTestConn{reader: bytes.NewReader(stream)})
}

func requireDestinationTestAddr(t *testing.T, destination M.Socksaddr, addr net.Addr) {
	t.Helper()
	if addr == nil {
		t.Fatalf("address is nil, want configured destination %v", destination)
	}
	if destination.IsDomain() {
		if addr.String() != destination.String() {
			t.Fatalf("address = %v, want domain destination %v", addr, destination)
		}
		return
	}
	udpAddr, ok := addr.(*net.UDPAddr)
	if !ok {
		t.Fatalf("address type = %T, want *net.UDPAddr for IP destination %v", addr, destination)
	}
	want := destination.UDPAddr()
	if !udpAddr.IP.Equal(want.IP) || udpAddr.Port != want.Port || udpAddr.Zone != want.Zone {
		t.Fatalf("address = %v, want IP destination %v", udpAddr, want)
	}
}

func TestClientPacketReadFromReturnsConfiguredDestination(t *testing.T) {
	for _, test := range destinationTestAddresses {
		t.Run(test.name, func(t *testing.T) {
			conn := newDestinationTestConn(destinationTestStream([]byte(destinationTestPayload), true))
			packetConn := &clientPacketConn{
				AbstractConn: conn,
				conn:         conn,
				destination:  test.destination,
			}
			target := make([]byte, len(destinationTestPayload)+32)
			n, addr, err := packetConn.ReadFrom(target)
			if err != nil {
				t.Fatalf("ReadFrom: %v", err)
			}
			if n != len(destinationTestPayload) || string(target[:n]) != destinationTestPayload {
				t.Fatalf("ReadFrom payload = %q (n=%d), want %q", target[:n], n, destinationTestPayload)
			}
			requireDestinationTestAddr(t, test.destination, addr)
		})
	}
}

func TestClientPacketReadPacketReturnsConfiguredDestination(t *testing.T) {
	for _, test := range destinationTestAddresses {
		t.Run(test.name, func(t *testing.T) {
			conn := newDestinationTestConn(destinationTestStream([]byte(destinationTestPayload), true))
			packetConn := &clientPacketConn{
				AbstractConn: conn,
				conn:         conn,
				destination:  test.destination,
			}
			packet := buf.NewSize(1024)
			defer packet.Release()
			destination, err := packetConn.ReadPacket(packet)
			if err != nil {
				t.Fatalf("ReadPacket: %v", err)
			}
			if string(packet.Bytes()) != destinationTestPayload {
				t.Fatalf("ReadPacket payload = %q, want %q", packet.Bytes(), destinationTestPayload)
			}
			if destination != test.destination {
				t.Fatalf("ReadPacket destination = %v, want configured destination %v", destination, test.destination)
			}
		})
	}
}

func TestClientPacketWaitReadPacketReturnsConfiguredDestination(t *testing.T) {
	for _, test := range destinationTestAddresses {
		t.Run(test.name, func(t *testing.T) {
			conn := newDestinationTestConn(destinationTestStream([]byte(destinationTestPayload), true))
			packetConn := &clientPacketConn{
				AbstractConn: conn,
				conn:         conn,
				destination:  test.destination,
			}
			packetConn.InitializeReadWaiter(N.ReadWaitOptions{})
			packet, destination, err := packetConn.WaitReadPacket()
			if err != nil {
				t.Fatalf("WaitReadPacket: %v", err)
			}
			if packet == nil {
				t.Fatal("WaitReadPacket returned a nil buffer")
			}
			defer packet.Release()
			if string(packet.Bytes()) != destinationTestPayload {
				t.Fatalf("WaitReadPacket payload = %q, want %q", packet.Bytes(), destinationTestPayload)
			}
			if destination != test.destination {
				t.Fatalf("WaitReadPacket destination = %v, want configured destination %v", destination, test.destination)
			}
		})
	}
}

func TestServerPacketReadFromReturnsConfiguredDestination(t *testing.T) {
	for _, test := range destinationTestAddresses {
		t.Run(test.name, func(t *testing.T) {
			conn := newDestinationTestConn(destinationTestStream([]byte(destinationTestPayload), false))
			packetConn := &serverPacketConn{
				ExtendedConn: conn,
				destination:  test.destination,
			}
			target := make([]byte, len(destinationTestPayload)+32)
			n, addr, err := packetConn.ReadFrom(target)
			if err != nil {
				t.Fatalf("ReadFrom: %v", err)
			}
			if n != len(destinationTestPayload) || string(target[:n]) != destinationTestPayload {
				t.Fatalf("ReadFrom payload = %q (n=%d), want %q", target[:n], n, destinationTestPayload)
			}
			requireDestinationTestAddr(t, test.destination, addr)
		})
	}
}

func TestDestinationAddressErrorPathsRemainZero(t *testing.T) {
	destination := M.ParseSocksaddr("203.0.113.7:5353")
	truncated := destinationTestStream([]byte(destinationTestPayload), true)
	truncated = truncated[:len(truncated)-1]

	t.Run("client ReadFrom short buffer", func(t *testing.T) {
		conn := newDestinationTestConn(destinationTestStream([]byte(destinationTestPayload), true))
		packetConn := &clientPacketConn{AbstractConn: conn, conn: conn, destination: destination}
		n, addr, err := packetConn.ReadFrom(make([]byte, 2))
		if n != 0 || addr != nil || !errors.Is(err, io.ErrShortBuffer) {
			t.Fatalf("ReadFrom short buffer = (%d, %v, %v), want (0, nil, io.ErrShortBuffer)", n, addr, err)
		}
	})
	t.Run("client ReadFrom truncated payload", func(t *testing.T) {
		conn := newDestinationTestConn(truncated)
		packetConn := &clientPacketConn{AbstractConn: conn, conn: conn, destination: destination}
		n, addr, err := packetConn.ReadFrom(make([]byte, len(destinationTestPayload)))
		if n != len(destinationTestPayload)-1 || addr != nil || !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("ReadFrom truncated = (%d, %v, %v), want (%d, nil, io.ErrUnexpectedEOF)", n, addr, err, len(destinationTestPayload)-1)
		}
	})
	t.Run("client ReadPacket truncated payload", func(t *testing.T) {
		conn := newDestinationTestConn(truncated)
		packetConn := &clientPacketConn{AbstractConn: conn, conn: conn, destination: destination}
		packet := buf.NewSize(1024)
		defer packet.Release()
		gotDestination, err := packetConn.ReadPacket(packet)
		if !errors.Is(err, io.ErrUnexpectedEOF) || gotDestination.IsValid() {
			t.Fatalf("ReadPacket truncated = (%v, %v), want invalid destination and io.ErrUnexpectedEOF", gotDestination, err)
		}
	})
	t.Run("client WaitReadPacket truncated payload", func(t *testing.T) {
		conn := newDestinationTestConn(truncated)
		packetConn := &clientPacketConn{AbstractConn: conn, conn: conn, destination: destination}
		packetConn.InitializeReadWaiter(N.ReadWaitOptions{})
		packet, gotDestination, err := packetConn.WaitReadPacket()
		if packet != nil || gotDestination.IsValid() || !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("WaitReadPacket truncated = (%v, %v, %v), want nil, invalid destination, io.ErrUnexpectedEOF", packet, gotDestination, err)
		}
	})
	t.Run("server ReadFrom short buffer", func(t *testing.T) {
		conn := newDestinationTestConn(destinationTestStream([]byte(destinationTestPayload), false))
		packetConn := &serverPacketConn{ExtendedConn: conn, destination: destination}
		n, addr, err := packetConn.ReadFrom(make([]byte, 2))
		if n != 0 || addr != nil || !errors.Is(err, io.ErrShortBuffer) {
			t.Fatalf("ReadFrom short buffer = (%d, %v, %v), want (0, nil, io.ErrShortBuffer)", n, addr, err)
		}
	})
	t.Run("server ReadFrom truncated payload", func(t *testing.T) {
		conn := newDestinationTestConn(destinationTestStream([]byte(destinationTestPayload), false)[:2+len(destinationTestPayload)-1])
		packetConn := &serverPacketConn{ExtendedConn: conn, destination: destination}
		n, addr, err := packetConn.ReadFrom(make([]byte, len(destinationTestPayload)))
		if n != len(destinationTestPayload)-1 || addr != nil || !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("ReadFrom truncated = (%d, %v, %v), want (%d, nil, io.ErrUnexpectedEOF)", n, addr, err, len(destinationTestPayload)-1)
		}
	})
}
