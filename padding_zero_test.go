package mux

import (
	"bytes"
	"encoding/binary"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/sagernet/sing/common/buf"
	"github.com/sagernet/sing/common/bufio"
)

const stalePaddingByte = 0xA5

// staleBufferAllocator hands out storage pre-filled with 0xA5. Any padding
// byte that is only exposed by Extend, instead of being explicitly zeroed,
// is therefore deterministic and directly observable in the encoded output.
type staleBufferAllocator struct{}

func (staleBufferAllocator) Get(size int) []byte {
	if size <= 0 {
		return nil
	}
	data := make([]byte, size)
	for i := range data {
		data[i] = stalePaddingByte
	}
	return data
}

func (staleBufferAllocator) Put([]byte) error { return nil }

func installStaleBufferAllocator(t *testing.T) {
	t.Helper()
	previous := buf.DefaultAllocator
	buf.DefaultAllocator = staleBufferAllocator{}
	t.Cleanup(func() { buf.DefaultAllocator = previous })
}

type paddingTestAddr string

func (a paddingTestAddr) Network() string { return "test" }
func (a paddingTestAddr) String() string  { return string(a) }

// paddingCaptureConn is a write-only net.Conn that is neither an extended
// writer nor a vectorised writer, so it exercises the plain padding paths.
type paddingCaptureConn struct {
	mu   sync.Mutex
	data []byte
}

func (c *paddingCaptureConn) Read([]byte) (int, error) { return 0, io.EOF }

func (c *paddingCaptureConn) Write(p []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.data = append(c.data, p...)
	return len(p), nil
}

func (c *paddingCaptureConn) Close() error                     { return nil }
func (c *paddingCaptureConn) LocalAddr() net.Addr              { return paddingTestAddr("local") }
func (c *paddingCaptureConn) RemoteAddr() net.Addr             { return paddingTestAddr("remote") }
func (c *paddingCaptureConn) SetDeadline(time.Time) error      { return nil }
func (c *paddingCaptureConn) SetReadDeadline(time.Time) error  { return nil }
func (c *paddingCaptureConn) SetWriteDeadline(time.Time) error { return nil }

func (c *paddingCaptureConn) bytes() []byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]byte(nil), c.data...)
}

func newPlainPaddingConn() (*paddingConn, *paddingCaptureConn) {
	conn := &paddingCaptureConn{}
	writer := bufio.NewVectorisedWriter(conn)
	return &paddingConn{
		ExtendedConn: bufio.NewExtendedConn(conn),
		writer:       writer,
	}, conn
}

func newVectorisedPaddingConn() (*vectorisedPaddingConn, *paddingCaptureConn) {
	conn := &paddingCaptureConn{}
	writer := bufio.NewVectorisedWriter(conn)
	return &vectorisedPaddingConn{
		paddingConn: paddingConn{
			ExtendedConn: bufio.NewExtendedConn(conn),
			writer:       writer,
		},
		writer: writer,
	}, conn
}

func paddingTestPayload(size int) []byte {
	payload := make([]byte, size)
	for i := range payload {
		payload[i] = byte(i*31 + 7)
	}
	return payload
}

// checkPaddedFrame validates one paddingConn frame:
// [data length uint16][padding length uint16][payload][padding].
func checkPaddedFrame(t *testing.T, raw, wantPayload []byte) {
	t.Helper()
	if len(raw) < 4 {
		t.Fatalf("padded frame has %d bytes, want at least 4", len(raw))
	}
	dataLen := int(binary.BigEndian.Uint16(raw[0:2]))
	paddingLen := int(binary.BigEndian.Uint16(raw[2:4]))
	if dataLen != len(wantPayload) {
		t.Fatalf("frame header data length = %d, want %d", dataLen, len(wantPayload))
	}
	if paddingLen < 256 || paddingLen > 767 {
		t.Fatalf("frame padding length = %d, want [256,767]", paddingLen)
	}
	if len(raw) != 4+dataLen+paddingLen {
		t.Fatalf("frame has %d bytes, want 4+%d+%d=%d", len(raw), dataLen, paddingLen, 4+dataLen+paddingLen)
	}
	if !bytes.Equal(raw[4:4+dataLen], wantPayload) {
		t.Fatalf("frame payload altered: got %x want %x", raw[4:4+dataLen], wantPayload)
	}
	for i, b := range raw[4+dataLen:] {
		if b != 0 {
			t.Fatalf("frame padding byte %d of %d = 0x%02x, want 0x00 (data length %d)", i, paddingLen, b, dataLen)
		}
	}
}

// checkPaddedRequest validates a Version1 padded request:
// [version][protocol][padding flag][padding length uint16][padding][payload].
func checkPaddedRequest(t *testing.T, raw, wantPayload []byte) {
	t.Helper()
	if len(raw) < 5 {
		t.Fatalf("padded request has %d bytes, want at least 5", len(raw))
	}
	if raw[0] != Version1 || raw[1] != ProtocolSmux || raw[2] != 1 {
		t.Fatalf("request header = % x, want [01 00 01]", raw[:3])
	}
	paddingLen := int(binary.BigEndian.Uint16(raw[3:5]))
	if paddingLen < 256 || paddingLen > 767 {
		t.Fatalf("request padding length = %d, want [256,767]", paddingLen)
	}
	if len(raw) != 5+paddingLen+len(wantPayload) {
		t.Fatalf("request has %d bytes, want 5+%d+%d=%d", len(raw), paddingLen, len(wantPayload), 5+paddingLen+len(wantPayload))
	}
	for i, b := range raw[5 : 5+paddingLen] {
		if b != 0 {
			t.Fatalf("request padding byte %d of %d = 0x%02x, want 0x00", i, paddingLen, b)
		}
	}
	if !bytes.Equal(raw[5+paddingLen:], wantPayload) {
		t.Fatalf("request payload altered: got %x want %x", raw[5+paddingLen:], wantPayload)
	}
}

func TestEncodeRequestPaddingZeroedWithStaleBuffers(t *testing.T) {
	installStaleBufferAllocator(t)
	for _, tc := range []struct {
		name       string
		payloadLen int
	}{
		{"zero-length-payload", 0},
		{"small-payload", 1},
		{"regular-payload", 512},
		{"max-uint16-payload", 65535},
	} {
		t.Run(tc.name, func(t *testing.T) {
			payload := paddingTestPayload(tc.payloadLen)
			encoded := EncodeRequest(Request{Version: Version1, Protocol: ProtocolSmux, Padding: true}, payload)
			raw := append([]byte(nil), encoded.Bytes()...)
			encoded.Release()
			checkPaddedRequest(t, raw, payload)

			reader := bytes.NewReader(raw)
			request, err := ReadRequest(reader)
			if err != nil {
				t.Fatalf("ReadRequest: %v", err)
			}
			if request.Version != Version1 || request.Protocol != ProtocolSmux || !request.Padding {
				t.Fatalf("decoded request = %+v", *request)
			}
			rest, err := io.ReadAll(reader)
			if err != nil {
				t.Fatalf("reading request payload: %v", err)
			}
			if !bytes.Equal(rest, payload) {
				t.Fatalf("payload after padded request altered: got %x want %x", rest, payload)
			}
		})
	}
}

func TestEncodeRequestZeroPaddingBoundaries(t *testing.T) {
	installStaleBufferAllocator(t)
	for _, tc := range []struct {
		name    string
		request Request
		prefix  []byte
	}{
		{"v1-padding-disabled", Request{Version: Version1, Protocol: ProtocolSmux}, []byte{Version1, ProtocolSmux, 0}},
		{"v0-has-no-padding-field", Request{Version: Version0, Protocol: ProtocolSmux}, []byte{Version0, ProtocolSmux}},
	} {
		for _, payloadLen := range []int{0, 7} {
			payload := paddingTestPayload(payloadLen)
			encoded := EncodeRequest(tc.request, payload)
			raw := append([]byte(nil), encoded.Bytes()...)
			encoded.Release()
			expected := append(append([]byte(nil), tc.prefix...), payload...)
			if !bytes.Equal(raw, expected) {
				t.Fatalf("%s payload=%d: request = %x, want unframed %x", tc.name, payloadLen, raw, expected)
			}
		}
	}
}

func TestPaddingConnWriteZeroesPoisonedPadding(t *testing.T) {
	installStaleBufferAllocator(t)
	for _, payloadLen := range []int{1, 512, 65535} {
		conn := &paddingCaptureConn{}
		pc := &paddingConn{
			ExtendedConn: bufio.NewExtendedConn(conn),
			writer:       bufio.NewVectorisedWriter(conn),
		}
		payload := paddingTestPayload(payloadLen)
		n, err := pc.Write(payload)
		if err != nil {
			t.Fatalf("payload=%d: Write: %v", payloadLen, err)
		}
		if n != len(payload) {
			t.Fatalf("payload=%d: Write returned %d bytes, want %d", payloadLen, n, len(payload))
		}
		checkPaddedFrame(t, conn.bytes(), payload)
	}
}

func TestPaddingConnZeroPaddingAfterFirstPaddings(t *testing.T) {
	installStaleBufferAllocator(t)
	pc, conn := newPlainPaddingConn()
	payload := paddingTestPayload(32)
	offset := 0
	for i := 0; i < kFirstPaddings+1; i++ {
		n, err := pc.Write(payload)
		if err != nil {
			t.Fatalf("write %d: %v", i+1, err)
		}
		if n != len(payload) {
			t.Fatalf("write %d returned %d bytes, want %d", i+1, n, len(payload))
		}
		raw := conn.bytes()
		frame := raw[offset:]
		offset = len(raw)
		if i < kFirstPaddings {
			checkPaddedFrame(t, frame, payload)
			continue
		}
		// The (kFirstPaddings+1)-th write has zero padding and no frame header.
		if !bytes.Equal(frame, payload) {
			t.Fatalf("write %d after padded prefix = %x, want raw payload %x", i+1, frame, payload)
		}
	}
}

func newHeadroomBuffer(payload []byte, extra int) *buf.Buffer {
	buffer := buf.NewSize(4 + len(payload) + extra)
	buffer.Advance(4)
	if len(payload) > 0 {
		if _, err := buffer.Write(payload); err != nil {
			panic(err)
		}
	}
	return buffer
}

func TestPaddingConnWriteBufferZeroesPoisonedPadding(t *testing.T) {
	installStaleBufferAllocator(t)
	for _, payloadLen := range []int{0, 1, 512, 4096} {
		pc, conn := newPlainPaddingConn()
		payload := paddingTestPayload(payloadLen)
		buffer := newHeadroomBuffer(payload, 1024)
		if err := pc.WriteBuffer(buffer); err != nil {
			t.Fatalf("payload=%d: WriteBuffer: %v", payloadLen, err)
		}
		checkPaddedFrame(t, conn.bytes(), payload)
	}
}

// TestPaddingConnWriteBufferShortenedReusedBuffer shortens a 0xA5-filled
// buffer after it was used for a larger write. Its new padding region overlaps
// the old data, so a plain Extend would leak 0xA5 bytes on the wire.
func TestPaddingConnWriteBufferShortenedReusedBuffer(t *testing.T) {
	installStaleBufferAllocator(t)
	for _, tc := range []struct {
		name    string
		keep    int
		payload []byte
	}{
		{"shortened-to-three-bytes", 3, []byte("abc")},
		{"shortened-to-zero", 0, []byte{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pc, conn := newPlainPaddingConn()
			const originalLen = 1024
			buffer := buf.NewSize(4 + originalLen + 1024)
			buffer.Advance(4)
			stale := bytes.Repeat([]byte{stalePaddingByte}, originalLen)
			if n, err := buffer.Write(stale); err != nil || n != len(stale) {
				t.Fatalf("seeding reused buffer: n=%d err=%v", n, err)
			}
			buffer.Truncate(tc.keep)
			copy(buffer.Bytes(), tc.payload)
			if err := pc.WriteBuffer(buffer); err != nil {
				t.Fatalf("WriteBuffer: %v", err)
			}
			checkPaddedFrame(t, conn.bytes(), tc.payload)
		})
	}
}

func TestVectorisedPaddingConnWriteVectorisedZeroesPoisonedPadding(t *testing.T) {
	installStaleBufferAllocator(t)
	for _, payloadLen := range []int{0, 1, 512, 4096} {
		conn := &paddingCaptureConn{}
		vc := &vectorisedPaddingConn{
			paddingConn: paddingConn{
				ExtendedConn: bufio.NewExtendedConn(conn),
				writer:       bufio.NewVectorisedWriter(conn),
			},
			writer: bufio.NewVectorisedWriter(conn),
		}
		payload := paddingTestPayload(payloadLen)
		if err := vc.WriteVectorised([]*buf.Buffer{buf.As(payload)}); err != nil {
			t.Fatalf("payload=%d: WriteVectorised: %v", payloadLen, err)
		}
		checkPaddedFrame(t, conn.bytes(), payload)
	}
}
