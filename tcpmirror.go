package main

import (
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"strings"
	"sync"
	"time"
)

const (
	Version = "1.0.0"

	// mirrorChanBuf is how many chunks we buffer per mirror before dropping.
	mirrorChanBuf = 256

	// mirrorWriteTimeout is the per-write deadline applied to mirror connections.
	mirrorWriteTimeout = 500 * time.Millisecond

	// primaryDialTimeout is how long we wait when connecting to the primary.
	primaryDialTimeout = 5 * time.Second

	// mirrorDialTimeout is how long we wait when connecting to each mirror.
	// Kept short so a dead mirror does not delay new client connection setup.
	mirrorDialTimeout = 1 * time.Second
)

var (
	listenPtr = flag.String("l", "localhost:8080",
		"Listen on `host:port` for incoming traffic to be duplicated")
	primaryPtr = flag.String("p", "localhost:9090",
		"Relay traffic to primary `host:port` and establish a two-way TCP connection")
	mirrorPtr = flag.String("m", "localhost:9091",
		"Mirror incoming traffic to `host:port[,host:port]...`. Multiple addresses separated by commas. E.g. localhost:9091,localhost:9092")
	debugPtr = flag.Bool("d", false, "Print debug information on stdout")
)

func debugf(format string, args ...interface{}) {
	if *debugPtr {
		fmt.Printf("[debug] "+format+"\n", args...)
	}
}

// mirrorWriter decouples mirror writes from the primary path using a buffered
// channel. Writes never block: if the channel is full the chunk is dropped.
// A write deadline is applied to each mirror write so a slow-reading mirror
// cannot stall the goroutine that drains the channel.
//
// m.ch is never closed. Shutdown is signalled exclusively via m.done so there
// is no risk of a send-on-closed-channel panic racing between Write and Close.
type mirrorWriter struct {
	ch   chan []byte
	done chan struct{}
	once sync.Once
}

func newMirrorWriter(conn net.Conn) *mirrorWriter {
	mw := &mirrorWriter{
		ch:   make(chan []byte, mirrorChanBuf),
		done: make(chan struct{}),
	}
	go func() {
		defer conn.Close()
		for {
			select {
			case <-mw.done:
				return
			case buf := <-mw.ch:
				_ = conn.SetWriteDeadline(time.Now().Add(mirrorWriteTimeout))
				if _, err := conn.Write(buf); err != nil {
					debugf("mirror %s write error: %s", conn.RemoteAddr(), err)
					// Signal close so further Writes are dropped rather than
					// continuing to allocate into a dead mirror's buffer.
					mw.Close()
					return
				}
			}
		}
	}()
	return mw
}

// Write copies p into a fresh buffer and enqueues it. It always returns a nil
// error so it is safe to use on the primary data path. If the writer has been
// closed (including self-close on mirror error), the write is silently dropped
// without allocating. Note: the channel send uses a default case so it will
// not block, but the function does allocate and copy when the mirror is alive.
func (m *mirrorWriter) Write(p []byte) (int, error) {
	// Fast path: avoid allocating if the mirror is already closed.
	select {
	case <-m.done:
		return len(p), nil
	default:
	}

	buf := make([]byte, len(p))
	copy(buf, p)

	select {
	case <-m.done:
		// Lost the race; mirror closed between the pre-check and here. Drop.
	case m.ch <- buf:
	default:
		debugf("mirror channel full, dropping %d bytes", len(p))
	}
	return len(p), nil
}

// Close signals the drain goroutine to stop. Safe to call multiple times and
// from multiple goroutines.
func (m *mirrorWriter) Close() {
	m.once.Do(func() { close(m.done) })
}

// bestEffortWriter fans out writes to multiple mirrorWriters. It always
// succeeds from the caller's perspective — mirror errors are logged and
// ignored.
type bestEffortWriter struct {
	mirrors []*mirrorWriter
}

func (b *bestEffortWriter) Write(p []byte) (int, error) {
	for _, m := range b.mirrors {
		m.Write(p) // nolint: errors intentionally dropped
	}
	return len(p), nil
}

func (b *bestEffortWriter) Close() {
	for _, m := range b.mirrors {
		m.Close()
	}
}

func handleConn(in net.Conn, primaryAddr string, mirrorAddrs []string) {
	defer in.Close()

	debugf("handling connection from %s", in.RemoteAddr())

	primary, err := net.DialTimeout("tcp", primaryAddr, primaryDialTimeout)
	if err != nil {
		fmt.Fprintf(os.Stderr, "error connecting to primary %s: %s\n", primaryAddr, err)
		return
	}
	defer primary.Close()

	bew := &bestEffortWriter{}
	for _, addr := range mirrorAddrs {
		addr = strings.TrimSpace(addr)
		if addr == "" {
			continue
		}
		m, err := net.DialTimeout("tcp", addr, mirrorDialTimeout)
		if err != nil {
			fmt.Fprintf(os.Stderr, "warning: could not connect to mirror %s: %s\n", addr, err)
			continue // mirror failure must not affect primary traffic
		}
		debugf("connected to mirror %s", addr)
		bew.mirrors = append(bew.mirrors, newMirrorWriter(m))
	}
	defer bew.Close()

	// clientToPrimary tees every byte from the client into the mirror writers
	// before forwarding to primary. Because bestEffortWriter only enqueues
	// mirror writes and drops when full, mirror network latency does not block
	// the primary write path. Note: bew.Write() does perform a memory copy per
	// mirror, so it is not entirely free — just not network-bound.
	clientToPrimary := io.TeeReader(in, bew)

	done := make(chan struct{}, 2)

	// client → primary (+ mirror tee)
	go func() {
		if _, err := io.Copy(primary, clientToPrimary); err != nil {
			debugf("client→primary copy error: %s", err)
		}
		// Signal EOF to primary so it knows the client is done sending.
		if tc, ok := primary.(*net.TCPConn); ok {
			_ = tc.CloseWrite()
		}
		done <- struct{}{}
	}()

	// primary → client (response path; not mirrored)
	go func() {
		if _, err := io.Copy(in, primary); err != nil {
			debugf("primary→client copy error: %s", err)
		}
		// Signal EOF to client.
		if tc, ok := in.(*net.TCPConn); ok {
			_ = tc.CloseWrite()
		}
		done <- struct{}{}
	}()

	// Wait for either direction to finish, then close both conns to unblock
	// the other goroutine. This avoids hanging if one side never cleanly
	// closes (e.g. a client that stops sending but never sends FIN).
	<-done
	_ = in.Close()
	_ = primary.Close()
	<-done // wait for second goroutine before deferred bew.Close() runs
	debugf("connection from %s closed", in.RemoteAddr())
}

// TODO production extras:
//   - counters for dropped mirror bytes, mirror dial failures, active connections
//   - optional full-duplex mirroring mode (also tee primary→client responses)
//   - configurable timeouts and buffer size via flags (currently compile-time constants)
//   - graceful shutdown on SIGINT/SIGTERM

func main() {
	flag.Usage = usage
	flag.Parse()

	mirrorAddrs := strings.Split(*mirrorPtr, ",")

	fmt.Printf("Listening on                    %s\n", *listenPtr)
	fmt.Printf("Connecting in primary mode to   %s\n", *primaryPtr)
	fmt.Printf("Configured mirror targets       %s\n", *mirrorPtr)

	l, err := net.Listen("tcp", *listenPtr)
	if err != nil {
		fmt.Fprintf(os.Stderr, "error listening: %s\n", err)
		os.Exit(1)
	}
	defer l.Close()

	for {
		in, err := l.Accept()
		if err != nil {
			fmt.Fprintf(os.Stderr, "accept error: %s\n", err)
			continue // keep listening; do not exit on a single bad accept
		}
		fmt.Printf("Incoming connection from %s\n", in.RemoteAddr())
		go handleConn(in, *primaryPtr, mirrorAddrs)
	}
}

func usage() {
	fmt.Fprintf(os.Stderr, "tcpmirror version %s\n", Version)
	fmt.Fprintf(os.Stderr, "Mirrors client→primary TCP traffic to one or more mirror addresses (request mirror only; responses are not duplicated).\n")
	fmt.Fprintf(os.Stderr, "Usage:   $ tcpmirror -l <listen_addr> -p <primary_addr> -m <mirror_addrs>\n")
	fmt.Fprintf(os.Stderr, "Example: $ tcpmirror -l localhost:8080 -p localhost:9090 -m localhost:9091,localhost:9092\n")
	fmt.Fprintf(os.Stderr, "-----------------------\nFlags:\n")
	flag.PrintDefaults()
}
