package handler

import (
	"syscall"
	"time"

	zmq "github.com/pebbe/zmq4"
)

const (
	bindAddrInUseAttempts = 50
	bindAddrInUseDelay    = 20 * time.Millisecond
)

// bindRetryAddrInUse binds the socket, retrying briefly on EADDRINUSE.
// libzmq releases the previous listener asynchronously on its I/O thread,
// so a rebind right after stopping the handler (e.g. require-secure) may briefly see EADDRINUSE.
func bindRetryAddrInUse(socket *zmq.Socket, url string) error {
	var err error
	for attempt := 0; ; attempt++ {
		err = socket.Bind(url)
		if err == nil || zmq.AsErrno(err) != zmq.Errno(syscall.EADDRINUSE) || attempt == bindAddrInUseAttempts {
			return err
		}
		time.Sleep(bindAddrInUseDelay)
	}
}
