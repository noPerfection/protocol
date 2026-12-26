package handler

import (
	"fmt"

	"github.com/ara-foundation/log"
	"github.com/ara-foundation/protocol/message"
	zmq "github.com/pebbe/zmq4"
)

// Control is the control ROUTER socket for a handler.
type PublisherControl struct {
	*Control
	*Autocontext
}

var _ Interface = (*PublisherControl)(nil)

// NewPublisherControl creates a publisher control.
// Its identical to Control, but it sets the autocontext for the publishing commands
func NewPublisherControl(parent ...*log.Logger) *PublisherControl {
	return &PublisherControl{
		Control:     NewControl(parent...),
		Autocontext: NewAutocontext(),
	}
}

// SetMushroomURL registers this control handler with npac.
func (m *PublisherControl) SetMushroomURL(mushroomURL string) {
	m.Autocontext.SetMushroomURL(mushroomURL)
	m.Control.SetMushroomURL(mushroomURL)
}

func (m *PublisherControl) MushroomURL() string {
	return m.Control.MushroomURL()
}

// Start binds the control PAIR socket, and registers HandlerStatus route.
func (m *PublisherControl) Start() error {
	if m.Endpoint() == (message.Endpoint{}) {
		return fmt.Errorf("no config")
	}

	m.Route(HandlerStatus, m.onBuiltinStatus)

	ready := make(chan error)
	m.serveW.Add(1)

	go func(ready chan error) {
		defer m.serveW.Done()

		socket, err := zmq.NewSocket(zmq.ROUTER)
		if err != nil {
			ready <- fmt.Errorf("zmq.NewSocket: %w", err)
			return
		}

		url := m.Endpoint().HandlerUrl()
		if err := socket.Bind(url); err != nil {
			_ = socket.Close()
			ready <- fmt.Errorf("socket.Bind('%s'): %w", url, err)
			return
		}

		m.socket = socket

		poller := zmq.NewPoller()
		poller.Add(socket, zmq.POLLIN)

		wake, err := newWakePipe()
		if err != nil {
			_ = socket.Close()
			m.socket = nil
			ready <- err
			return
		}
		m.wake = wake
		defer wake.close()
		wake.addToPoller(poller)

		m.serving.Store(true)
		m.SetSocketReady()

		ready <- nil

		for m.serving.Load() {
			polled, err := poller.Poll(blockForever)
			if err != nil {
				m.LogError("poller.Poll", "error", err)
				break
			}

			dataReady := false
			for _, item := range polled {
				if isWakePoll(wake, item) {
					wake.drain()
					continue
				}
				if item.Socket == socket {
					dataReady = true
				}
			}
			if !dataReady {
				continue
			}

			raw, err := socket.RecvMessage(zmq.DONTWAIT)
			if err != nil {
				if isZmqWouldBlock(err) {
					continue
				}
				m.LogError("socket.RecvMessage", "error", err)
				break
			}

			req, hmacHash, err := m.Packer().DeserializeRequest(raw)
			if err != nil {
				m.LogError("Packer().DeserializeRequest", "messages", raw, "error", err)
				failReq := m.Packer().EmptyRequest()
				if conId, _, _ := message.EnvelopeToMessage(raw); conId != "" {
					failReq.SetConId(conId)
				}
				m.sendControlReply(socket, failReq, failReq.Fail(err.Error()), "", "")
				continue
			}

			cmd := req.CommandName()
			matchedSecret := ""
			if m.IsWhitelistExist(cmd) {
				var ok bool
				matchedSecret, ok = m.getRequestSecret(req, hmacHash)
				if !ok {
					m.sendControlReply(socket, req, req.Fail(message.ErrAccessDenied.Error()), cmd, "")
					continue
				}
			} else if m.IsWhitelistRequired(cmd) {
				m.sendControlReply(socket, req, req.Fail(message.ErrAccessDenied.Error()+", whitelist required"), cmd, "")
				continue
			}

			useNpacContext := cmd != HandlerStop && cmd != HandlerConfig && cmd != HandlerStart && cmd != HandlerStatus && cmd != HandlerCommands && cmd != HandlerRequireWhitelist && cmd != HandlerRequireSecure && cmd != HandlerSecureOutbound && cmd != HandlerRequestAsContext && cmd != HandlerRegisterOutbounds

			handleFunc, err := m.GetHandleFunc(cmd)
			if err != nil {
				m.sendControlReply(socket, req, req.Fail(fmt.Sprintf("GetHandleFunc(%s): %v", cmd, err)), cmd, matchedSecret)
				continue
			}

			if useNpacContext {
				err = m.npacPushHandleContext(cmd, handleFunc)
				if err != nil {
					m.sendControlReply(socket, req, req.Fail(fmt.Sprintf("npacPushHandleContext(%s): %v", cmd, err)), cmd, matchedSecret)
					continue
				}
			}

			reply := handleFunc(req)

			if useNpacContext {
				err = m.npacPopHandleContext(cmd, handleFunc)
				if err != nil {
					m.sendControlReply(socket, req, req.Fail(fmt.Sprintf("npacPopHandleContext(%s): %v", cmd, err)), cmd, matchedSecret)
					continue
				}
			}

			m.sendControlReply(socket, req, reply, cmd, matchedSecret)
		}

		_ = poller.RemoveBySocket(socket)
		_ = poller.RemoveBySocket(wake.pull)
		unbindURL := url
		if last, err := socket.GetLastEndpoint(); err == nil && last != "" {
			unbindURL = last
		}
		unbindErr := socket.Unbind(unbindURL)
		_ = socket.SetLinger(0)
		if err := socket.Close(); err != nil {
			m.LogError("socket.Close", "error", err)
		}
		m.socket = nil
		m.wake = nil
		m.serving.Store(false)
		m.status = SocketNil
		m.unbindErr = unbindErr
	}(ready)

	return <-ready
}
