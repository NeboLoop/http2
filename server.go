package http2

import (
	"bufio"
	"errors"
	"math"
	"net"
	"time"

	"github.com/valyala/fasthttp"
)

// ServerConfig ...
type ServerConfig struct {
	// PingInterval is the interval at which the server will send a
	// ping message to a client.
	//
	// To disable pings set the PingInterval to a negative value.
	PingInterval time.Duration

	// MaxConcurrentStreams caps the request streams one client may have
	// open at once on a connection. It is advertised as
	// SETTINGS_MAX_CONCURRENT_STREAMS and a stream opened past it is
	// refused (REFUSED_STREAM). When ConfigForConn gives a connection a
	// lower limit than the server's own, its streams are held to the
	// server's own until the client has acknowledged the SETTINGS and
	// opened a stream under the connection's limit: before, the client may
	// still be sending streams it committed to before it knew the limit.
	// Defaults to 1024.
	MaxConcurrentStreams int

	// MaxWindowSize is the receive window the server gives each stream
	// (advertised as SETTINGS_INITIAL_WINDOW_SIZE) and what the
	// handshake's WINDOW_UPDATE adds to the connection's 65,535. With
	// StreamRequestBody it is also about the most request body one
	// connection holds unread (65,535 + MaxWindowSize), however many
	// streams carry it and whatever the size of its uploads. Defaults to
	// 1 MiB; at most 2^31-1 (RFC 9113 §6.9.1).
	MaxWindowSize int32

	// MaxHeaderListSize caps the header list of one header block, a
	// request's headers or its trailers, counted as RFC 7541 §4.1 counts a
	// dynamic-table entry: each field's name and value and 32. A cookie
	// field is also charged 64 for each of its ';'-separated pairs, and a
	// trailer field 64 for each of its ','-separated names, which fasthttp
	// stores one by one. It is advertised as
	// SETTINGS_MAX_HEADER_LIST_SIZE. A request past it is answered 431
	// (Request Header Fields Too Large), and a header block that runs past
	// twice it, counted as RFC 7541 counts it, closes the connection with a
	// GOAWAY (PROTOCOL_ERROR). Defaults to 64 KiB.
	MaxHeaderListSize uint32

	// MaxConnHeaderBytes caps what the requests open on one connection
	// hold of their header blocks, each counted as MaxHeaderListSize
	// counts it: while they hold this much or more, a new stream is
	// refused (REFUSED_STREAM, which clients retry). A request counts
	// until its response has ended, and its trailers count with its
	// headers: trailers that would take the open requests past this are
	// not stored, and their request is answered 431. A stream taken under
	// it may still bring a whole header list, so the headers of a
	// connection's open requests count at most this plus
	// MaxHeaderListSize. That is a count, not the heap: fasthttp keeps
	// each field it stores in a structure of its own, so a header list of
	// many small fields takes up to about 2.2 times what it counts.
	// Defaults to 1 MiB.
	MaxConnHeaderBytes int

	// ConfigForConn, when set, picks the config each new connection is
	// served with, before the server's SETTINGS go out: the one it returns
	// (its own ConfigForConn is not called), or this one when it returns
	// nil. A TLS connection's ConnectionState().ServerName lets one server
	// give each name its own stream limit and window, as crypto/tls's
	// GetConfigForClient does for certificates.
	ConfigForConn func(c net.Conn) *ServerConfig

	// Debug is a flag that will allow the library to print debugging information.
	Debug bool
}

func (sc *ServerConfig) defaults() {
	if sc.PingInterval == 0 {
		sc.PingInterval = time.Second * 10
	}

	if sc.MaxConcurrentStreams <= 0 {
		sc.MaxConcurrentStreams = 1024
	}

	if sc.MaxWindowSize <= 0 {
		sc.MaxWindowSize = 1 << 20
	}

	if sc.MaxHeaderListSize == 0 {
		sc.MaxHeaderListSize = defaultMaxHeaderListSize
	}

	if sc.MaxConnHeaderBytes <= 0 {
		sc.MaxConnHeaderBytes = defaultMaxConnHeaderBytes
	}
}

// defaultMaxHeaderListSize is ServerConfig.MaxHeaderListSize when unset:
// 64 KiB, what a fasthttp.Server with a 64 KiB ReadBufferSize takes of a
// request's headers over HTTP/1.1, so a request's headers are held to
// about the same over HTTP/2.
const defaultMaxHeaderListSize = 64 << 10

// defaultMaxConnHeaderBytes is ServerConfig.MaxConnHeaderBytes when unset:
// 1 MiB, 16 requests at the default MaxHeaderListSize, and about the most
// streamed request body a connection holds unread at the default
// MaxWindowSize.
const defaultMaxConnHeaderBytes = 1 << 20

// configFor is the config c is served with (ServerConfig.ConfigForConn),
// with the defaults for what it leaves unset, however the server was set up
// (ConfigureServerAndConfig takes no ServerConfig).
func (s *Server) configFor(c net.Conn) ServerConfig {
	cnf := s.cnf
	if s.cnf.ConfigForConn != nil {
		if picked := s.cnf.ConfigForConn(c); picked != nil {
			cnf = *picked
		}
	}
	cnf.defaults()

	return cnf
}

// Server defines an HTTP/2 entity that can handle HTTP/2 connections.
type Server struct {
	s *fasthttp.Server

	cnf ServerConfig
}

// ServeConn starts serving a net.Conn as HTTP/2.
//
// This function will fail if the connection does not support the HTTP/2 protocol.
func (s *Server) ServeConn(c net.Conn) error {
	defer func() { _ = c.Close() }()

	if !ReadPreface(c) {
		return errors.New("wrong preface")
	}

	cnf := s.configFor(c)

	sc := &serverConn{
		c:              c,
		h:              s.s.Handler,
		br:             bufio.NewReader(c),
		bw:             bufio.NewWriterSize(c, 1<<14*10),
		lastID:         0,
		writer:         make(chan *FrameHeader, 128),
		reader:         make(chan *FrameHeader, 128),
		maxRequestTime: s.s.ReadTimeout,
		headerReceived: s.s.HeaderReceived,
		maxIdleTime:    s.s.IdleTimeout,
		maxBodySize:    s.s.MaxRequestBodySize,
		maxConnHeaders: int64(cnf.MaxConnHeaderBytes),
		streamBodies:   s.s.StreamRequestBody,
		pingInterval:   cnf.PingInterval,
		logger:         s.s.Logger,
		debug:          cnf.Debug,
	}

	if sc.logger == nil {
		sc.logger = logger
	}

	sc.enc.Reset()
	sc.dec.Reset()

	// The receive window, per stream and per connection. With streamed
	// request bodies it is also the most body a connection holds unread,
	// whatever the size of its uploads.
	sc.maxWindow = cnf.MaxWindowSize
	// The connection window starts at the protocol default and the
	// handshake's WINDOW_UPDATE adds maxWindow to it.
	sc.connRecvWindow = int64(defaultWindowSize) + int64(sc.maxWindow)

	sc.st.Reset()
	sc.st.SetMaxWindowSize(uint32(sc.maxWindow))
	sc.st.SetMaxConcurrentStreams(uint32(cnf.MaxConcurrentStreams))
	sc.st.SetMaxHeaderListSize(cnf.MaxHeaderListSize)

	// Until the client has these SETTINGS it may hold to the server's own
	// stream limit, not one ConfigForConn lowered for this connection (see
	// serverConn.limitHolds).
	base := s.cnf
	base.defaults()
	sc.preAckStreams = uint32(base.MaxConcurrentStreams)
	if uint32(cnf.MaxConcurrentStreams) > sc.preAckStreams {
		sc.preAckStreams = uint32(cnf.MaxConcurrentStreams)
	}
	sc.ackedFrom = math.MaxUint32

	// RFC 9113 §6.5.2: a setting the client never sends keeps its initial
	// value (initial window 65,535, max frame size 16,384, ...).
	sc.clientS.Reset()

	if err := sc.Handshake(); err != nil {
		return err
	}

	return sc.Serve()
}
