package http2

import (
	"sync"
	"time"

	"github.com/valyala/fasthttp"
)

type StreamState int8

const (
	StreamStateIdle StreamState = iota
	StreamStateReserved
	StreamStateOpen
	StreamStateHalfClosed
	StreamStateClosed
)

func (ss StreamState) String() string {
	switch ss {
	case StreamStateIdle:
		return "Idle"
	case StreamStateReserved:
		return "Reserved"
	case StreamStateOpen:
		return "Open"
	case StreamStateHalfClosed:
		return "HalfClosed"
	case StreamStateClosed:
		return "Closed"
	}

	return "IDK"
}

type Stream struct {
	id                  uint32
	window              int64
	state               StreamState
	ctx                 *fasthttp.RequestCtx
	scheme              []byte
	previousHeaderBytes []byte

	// headerListSize is what the header block being received has decoded
	// to, counted as serverConn.handleHeaderFrame counts it.
	headerListSize int64
	// headerListCost is headerListSize with what fasthttp stores of a
	// cookie or trailer field beyond its bytes (splitItemSize): what
	// storing the block costs.
	headerListCost int64
	// headerBytes is what the request holds of its header blocks, the
	// cost of each field stored in it, counted against the connection's
	// ServerConfig.MaxConnHeaderBytes.
	headerBytes int64
	// trailerRoom is the most the request's trailers may cost and be
	// stored: ServerConfig.MaxConnHeaderBytes less what the connection's
	// open requests held as they arrived. Set by handleStreams while the
	// handler has not started.
	trailerRoom int64
	// headersTooLarge is set once a header block of the request cost more
	// than the server's SETTINGS_MAX_HEADER_LIST_SIZE, or its trailers
	// more than trailerRoom: the request is answered 431 and its body
	// dropped.
	headersTooLarge bool

	// original type
	origType        FrameType
	startedAt       time.Time
	headersFinished bool

	// endStreamPending is the END_STREAM of a HEADERS frame whose header
	// block continues in CONTINUATION frames.
	endStreamPending bool

	// readTimeout overrides the server's ReadTimeout for this one request
	// (fasthttp.Server.HeaderReceived); 0 keeps the server's.
	readTimeout time.Duration

	// processing is true while the request handler runs in its own
	// goroutine. Owned by the handleStreams loop.
	processing bool

	// sendQuota tracks send flow-control credit relative to the client's
	// SETTINGS_INITIAL_WINDOW_SIZE: WINDOW_UPDATEs add, DATA sends subtract.
	// Available window = initialStreamWin + sendQuota. Guarded by
	// serverConn.fcMu.
	sendQuota int64

	// cancelled tells the handler goroutine to stop writing (stream was
	// reset or the connection is closing). Guarded by serverConn.fcMu.
	cancelled bool

	// body streams the request body to a handler that runs while it
	// arrives (fasthttp.Server.StreamRequestBody); nil when the body is
	// buffered. Owned by the handleStreams loop.
	body *requestBody

	// slotFreed is set (atomically) once the stream stopped counting
	// against MaxConcurrentStreams; see serverConn.freeSlot.
	slotFreed uint32
}

var streamPool = sync.Pool{
	New: func() interface{} {
		return &Stream{}
	},
}

func NewStream(id uint32, win int32) *Stream {
	strm := streamPool.Get().(*Stream)
	strm.id = id
	strm.window = int64(win)
	strm.state = StreamStateIdle
	strm.headersFinished = false
	strm.endStreamPending = false
	strm.startedAt = time.Time{}
	strm.readTimeout = 0
	strm.previousHeaderBytes = strm.previousHeaderBytes[:0]
	strm.ctx = nil
	strm.scheme = []byte("https")
	strm.origType = 0
	strm.headerListSize = 0
	strm.headerListCost = 0
	strm.headerBytes = 0
	strm.trailerRoom = 0
	strm.headersTooLarge = false
	strm.processing = false
	strm.sendQuota = 0
	strm.cancelled = false
	strm.body = nil
	strm.slotFreed = 0

	return strm
}

func (s *Stream) ID() uint32 {
	return s.id
}

func (s *Stream) SetID(id uint32) {
	s.id = id
}

func (s *Stream) State() StreamState {
	return s.state
}

func (s *Stream) SetState(state StreamState) {
	s.state = state
}

func (s *Stream) Window() int32 {
	return int32(s.window)
}

func (s *Stream) SetWindow(win int32) {
	s.window = int64(win)
}

func (s *Stream) IncrWindow(win int32) {
	s.window += int64(win)
}

func (s *Stream) Ctx() *fasthttp.RequestCtx {
	return s.ctx
}

func (s *Stream) SetData(ctx *fasthttp.RequestCtx) {
	s.ctx = ctx
}
