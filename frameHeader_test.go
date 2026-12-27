package http2

import (
	"bufio"
	"bytes"
	"io"
	"testing"

	"github.com/dgrr/http2/http2utils"
)

const (
	testStr = "make fasthttp great again"
)

func TestFrameWrite(t *testing.T) {
	fr := AcquireFrameHeader()
	defer ReleaseFrameHeader(fr)

	data := AcquireFrame(FrameData).(*Data)

	fr.SetBody(data)

	n, err := io.WriteString(data, testStr)
	if err != nil {
		t.Fatal(err)
	}
	if nn := len(testStr); n != nn {
		t.Fatalf("unexpected size %d<>%d", n, nn)
	}

	var bf = bytes.NewBuffer(nil)
	var bw = bufio.NewWriter(bf)
	fr.WriteTo(bw)
	bw.Flush()

	b := bf.Bytes()
	if str := string(b[9:]); str != testStr {
		t.Fatalf("mismatch %s<>%s", str, testStr)
	}
}

func TestFrameRead(t *testing.T) {
	var h [9]byte
	bf := bytes.NewBuffer(nil)
	br := bufio.NewReader(bf)

	http2utils.Uint24ToBytes(h[:3], uint32(len(testStr)))

	n, err := bf.Write(h[:9])
	if err != nil {
		t.Fatal(err)
	}
	if n != 9 {
		t.Fatalf("unexpected written bytes %d<>9", n)
	}

	n, err = io.WriteString(bf, testStr)
	if err != nil {
		t.Fatal(err)
	}
	if n != len(testStr) {
		t.Fatalf("unexpected written bytes %d<>%d", n, len(testStr))
	}

	fr := AcquireFrameHeader()
	defer ReleaseFrameHeader(fr)

	nn, err := fr.ReadFrom(br)
	if err != nil {
		t.Fatal(err)
	}
	n = int(nn)
	if n != len(testStr)+9 {
		t.Fatalf("unexpected read bytes %d<>%d", n, len(testStr)+9)
	}

	if fr.Type() != FrameData {
		t.Fatalf("unexpected frame type: %s. Expected Data", fr.Type())
	}

	data := fr.Body().(*Data)

	if str := string(data.Data()); str != testStr {
		t.Fatalf("mismatch %s<>%s", str, testStr)
	}
}

// TODO: continue

// A DATA frame cut mid-payload (a client that loses its connection in the
// middle of an upload) returns its frame to the pool once. Before, readFrom
// released it and left it on the header, and ReadFrameFromWithSize released
// it again: the pool then gave the same frame to two connections, and one
// connection's bytes were read into another's request body.
func TestFrameCutMidPayloadIsReleasedOnce(t *testing.T) {
	var raw [DefaultFrameSize]byte
	raw[2] = 100 // length 100
	raw[3] = byte(FrameData)
	raw[8] = 1                                 // stream 1
	cut := append(raw[:], make([]byte, 40)...) // 40 of the 100 payload bytes

	fh := AcquireFrameHeader()
	if _, err := fh.readFrom(bufio.NewReader(bytes.NewReader(cut))); err == nil {
		t.Fatal("a cut payload read without an error")
	}
	if fh.Body() != nil {
		t.Fatal("the frame was released and left on the header: the caller releases it a second time")
	}
	frameHeaderPool.Put(fh)

	fr, err := ReadFrameFromWithSize(bufio.NewReader(bytes.NewReader(cut)), 0)
	if err == nil || fr != nil {
		t.Fatalf("ReadFrameFromWithSize on a cut payload = %v, %v", fr, err)
	}
}
