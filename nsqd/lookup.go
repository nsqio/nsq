package nsqd

import (
	"bytes"
	"encoding/json"
	"net"
	"os"
	"strconv"
	"time"

	"github.com/nsqio/go-nsq"
	"github.com/nsqio/nsq/internal/lg"
	"github.com/nsqio/nsq/internal/version"
)

func connectCallback(n *NSQD, hostname string) func(*lookupPeer) {
	return func(lp *lookupPeer) {
		ci := make(map[string]interface{})
		ci["version"] = version.Binary
		ci["tcp_port"] = n.getOpts().BroadcastTCPPort
		ci["http_port"] = n.getOpts().BroadcastHTTPPort
		ci["hostname"] = hostname
		ci["broadcast_address"] = n.getOpts().BroadcastAddress
		ci["topology_zone"] = n.getOpts().TopologyZone
		ci["topology_region"] = n.getOpts().TopologyRegion

		cmd, err := nsq.Identify(ci)
		if err != nil {
			_ = lp.Close()
			return
		}

		resp, err := lp.Command(cmd)
		if err != nil {
			n.logger.Error("lookupd command failed",
				"lookupd", lp.String(), "command", cmd.String(), "error", err)
			return
		} else if bytes.Equal(resp, []byte("E_INVALID")) {
			n.logger.Info("lookupd returned an error", "lookupd", lp.String(), "response", string(resp))
			_ = lp.Close()
			return
		}

		err = json.Unmarshal(resp, &lp.Info)
		if err != nil {
			n.logger.Error("failed to parse lookupd response", "lookupd", lp.String(), "response", string(resp))
			_ = lp.Close()
			return
		}
		n.logger.Info("lookupd peer info", "lookupd", lp.String(), "info", lp.Info)
		if lp.Info.BroadcastAddress == "" {
			n.logger.Error("lookupd has no broadcast address", "lookupd", lp.String())
		}

		// build all the commands first so we exit the lock(s) as fast as possible
		var commands []*nsq.Command
		n.RLock()
		for _, topic := range n.topicMap {
			topic.RLock()
			if len(topic.channelMap) == 0 {
				commands = append(commands, nsq.Register(topic.name, ""))
			} else {
				for _, channel := range topic.channelMap {
					commands = append(commands, nsq.Register(channel.topicName, channel.name))
				}
			}
			topic.RUnlock()
		}
		n.RUnlock()

		for _, cmd := range commands {
			n.logger.Info("sending lookupd command", "lookupd", lp.String(), "command", cmd.String())
			_, err := lp.Command(cmd)
			if err != nil {
				n.logger.Error("lookupd command failed",
					"lookupd", lp.String(), "command", cmd.String(), "error", err)
				return
			}
		}
	}
}

func (n *NSQD) lookupLoop() {
	var lookupPeers []*lookupPeer
	var lookupAddrs []string
	connect := true

	hostname, err := os.Hostname()
	if err != nil {
		lg.Fatal(n.logger, "failed to get hostname", "error", err)
	}

	// for announcements, lookupd determines the host automatically
	ticker := time.NewTicker(15 * time.Second)
	defer ticker.Stop()
	for {
		if connect {
			for _, host := range n.getOpts().NSQLookupdTCPAddresses {
				if in(host, lookupAddrs) {
					continue
				}
				n.logger.Info("adding lookupd peer", "lookupd", host)
				lookupPeer := newLookupPeer(host, n.getOpts().MaxBodySize, n.logger,
					connectCallback(n, hostname))
				// Keep the peer when the dial fails. Command reconnects lazily on the
				// next heartbeat or REGISTER; the address is recorded to avoid a duplicate.
				if _, err := lookupPeer.Command(nil); err != nil { // start the connection
					n.logger.Error("failed to connect to lookupd", "lookupd", host, "error", err)
					_ = lookupPeer.Close()
				}
				lookupPeers = append(lookupPeers, lookupPeer)
				lookupAddrs = append(lookupAddrs, host)
			}
			n.lookupPeers.Store(lookupPeers)
			connect = false
		}

		select {
		case <-ticker.C:
			// send a heartbeat and read a response (read detects closed conns)
			for _, lookupPeer := range lookupPeers {
				n.logger.Debug("sending heartbeat", "lookupd", lookupPeer.String())
				cmd := nsq.Ping()
				_, err := lookupPeer.Command(cmd)
				if err != nil {
					n.logger.Error("lookupd command failed",
						"lookupd", lookupPeer.String(), "command", cmd.String(), "error", err)
				}
			}
		case val := <-n.notifyChan:
			var cmd *nsq.Command
			var branch string

			switch val := val.(type) {
			case *Channel:
				// notify all nsqlookupds that a new channel exists, or that it's removed
				branch = "channel"
				channel := val
				if channel.Exiting() {
					cmd = nsq.UnRegister(channel.topicName, channel.name)
				} else {
					cmd = nsq.Register(channel.topicName, channel.name)
				}
			case *Topic:
				// notify all nsqlookupds that a new topic exists, or that it's removed
				branch = "topic"
				topic := val
				if topic.Exiting() {
					cmd = nsq.UnRegister(topic.name, "")
				} else {
					cmd = nsq.Register(topic.name, "")
				}
			}

			for _, lookupPeer := range lookupPeers {
				n.logger.Info("sending lookupd command",
					"lookupd", lookupPeer.String(), "update", branch, "command", cmd.String())
				_, err := lookupPeer.Command(cmd)
				if err != nil {
					n.logger.Error("lookupd command failed",
						"lookupd", lookupPeer.String(), "command", cmd.String(), "error", err)
				}
			}
		case <-n.optsNotificationChan:
			var tmpPeers []*lookupPeer
			var tmpAddrs []string
			for _, lp := range lookupPeers {
				if in(lp.addr, n.getOpts().NSQLookupdTCPAddresses) {
					tmpPeers = append(tmpPeers, lp)
					tmpAddrs = append(tmpAddrs, lp.addr)
					continue
				}
				n.logger.Info("removing lookupd peer", "lookupd", lp.String())
				_ = lp.Close()
			}
			lookupPeers = tmpPeers
			lookupAddrs = tmpAddrs
			connect = true
		case <-n.exitChan:
			goto exit
		}
	}

exit:
	n.logger.Info("closing lookup loop")
}

func in(s string, lst []string) bool {
	for _, v := range lst {
		if s == v {
			return true
		}
	}
	return false
}

func (n *NSQD) lookupdHTTPAddrs() []string {
	var lookupHTTPAddrs []string
	lookupPeers := n.lookupPeers.Load()
	if lookupPeers == nil {
		return nil
	}
	for _, lp := range lookupPeers.([]*lookupPeer) {
		if len(lp.Info.BroadcastAddress) <= 0 {
			continue
		}
		addr := net.JoinHostPort(lp.Info.BroadcastAddress, strconv.Itoa(lp.Info.HTTPPort))
		lookupHTTPAddrs = append(lookupHTTPAddrs, addr)
	}
	return lookupHTTPAddrs
}
