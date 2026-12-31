package nsqlookupd

import (
	"io"
	"net"
	"sync"

	"github.com/nsqio/nsq/internal/protocol"
)

type tcpServer struct {
	nsqlookupd *NSQLookupd
	conns      sync.Map
}

func (p *tcpServer) Handle(conn net.Conn) {
	p.nsqlookupd.logger.Info("new TCP client", "client", conn.RemoteAddr().String())

	// The client should initialize itself by sending a 4 byte sequence indicating
	// the version of the protocol that it intends to communicate, this will allow us
	// to gracefully upgrade the protocol away from text/line oriented to whatever...
	buf := make([]byte, 4)
	_, err := io.ReadFull(conn, buf)
	if err != nil {
		p.nsqlookupd.logger.Error("failed to read protocol version", "client", conn.RemoteAddr().String(), "error", err)
		_ = conn.Close()
		return
	}
	protocolMagic := string(buf)

	p.nsqlookupd.logger.Info("desired protocol magic", "client", conn.RemoteAddr().String(), "magic", protocolMagic)

	var prot protocol.Protocol
	switch protocolMagic {
	case "  V1":
		prot = &LookupProtocolV1{nsqlookupd: p.nsqlookupd}
	default:
		if _, err := protocol.SendResponse(conn, []byte("E_BAD_PROTOCOL")); err != nil {
			p.nsqlookupd.logger.Error("failed to send bad protocol response", "client", conn.RemoteAddr().String(), "error", err)
		}
		if err := conn.Close(); err != nil {
			p.nsqlookupd.logger.Error("failed to close client connection", "client", conn.RemoteAddr().String(), "error", err)
		}
		p.nsqlookupd.logger.Error("bad protocol magic", "client", conn.RemoteAddr().String(), "magic", protocolMagic)
		return
	}

	client := prot.NewClient(conn)
	p.conns.Store(conn.RemoteAddr(), client)

	err = prot.IOLoop(client)
	if err != nil {
		p.nsqlookupd.logger.Error("client error", "client", conn.RemoteAddr().String(), "error", err)
	}

	p.conns.Delete(conn.RemoteAddr())
	if err := client.Close(); err != nil {
		p.nsqlookupd.logger.Error("failed to close client", "client", conn.RemoteAddr().String(), "error", err)
	}
}

func (p *tcpServer) Close() {
	p.conns.Range(func(k, v interface{}) bool {
		if err := v.(protocol.Client).Close(); err != nil {
			p.nsqlookupd.logger.Error("failed to close client", "client", k.(net.Addr).String(), "error", err)
		}
		return true
	})
}
