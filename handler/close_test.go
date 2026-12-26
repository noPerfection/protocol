package handler

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/ara-foundation/datatype"
	protocolClient "github.com/ara-foundation/protocol/client"
	"github.com/ara-foundation/protocol/message"
	"github.com/stretchr/testify/require"
)

func TestReplierClose(t *testing.T) {
	handler, endpoint := newSampleReplier(t)
	require.NoError(t, handler.Start())

	client := newSampleReplierClient(t, endpoint)
	requireRouteReply(t, func() error { return client.Send(sampleRequest()) }, client.Receive())

	require.NoError(t, handler.Close())
	require.True(t, handler.IsRouteExist(sampleRoute))

	client.Timeout(500 * time.Millisecond)
	client.Attempt(1)
	requireDeliveryStops(t, func() error { return client.Send(sampleRequest()) }, client.Receive())
	require.NoError(t, handler.Close())
	requireControlStatusTimeout(t, endpoint)

	require.NoError(t, handler.Start())
	restarted := newSampleReplierClient(t, endpoint)
	requireRouteReply(t, func() error { return restarted.Send(sampleRequest()) }, restarted.Receive())
}

func TestBasicReplierClose(t *testing.T) {
	handler, endpoint := newSampleBasicReplier(t)
	require.NoError(t, handler.Start())

	client := newSampleReplierClient(t, endpoint)
	requireRouteReply(t, func() error { return client.Send(sampleRequest()) }, client.Receive())

	require.NoError(t, handler.Close())
	require.True(t, handler.IsRouteExist(sampleRoute))

	client.Timeout(500 * time.Millisecond)
	client.Attempt(1)
	requireDeliveryStops(t, func() error { return client.Send(sampleRequest()) }, client.Receive())
	require.NoError(t, handler.Close())
	requireControlStatusTimeout(t, endpoint)

	require.NoError(t, handler.Start())
	restarted := newSampleReplierClient(t, endpoint)
	requireRouteReply(t, func() error { return restarted.Send(sampleRequest()) }, restarted.Receive())
}

func TestWorkerClose(t *testing.T) {
	handler, endpoint, got := newSampleWorker(t)
	require.NoError(t, handler.Start())

	client := newSampleWorkerClient(t, endpoint)
	requireWorkerReceives(t, client, got, "before-close")

	require.NoError(t, handler.Close())
	require.True(t, handler.IsRouteExist(sampleRoute))

	client.Timeout(500 * time.Millisecond)
	client.Attempt(1)
	err := client.Send(workerRequest("after-close"))
	if err != nil {
		requireSendStopped(t, err)
	} else {
		requireWorkerIdle(t, got)
	}
	require.NoError(t, client.Close())
	require.NoError(t, handler.Close())
	requireControlStatusTimeout(t, endpoint)

	require.NoError(t, handler.Start())
	restarted := newSampleWorkerClient(t, endpoint)
	requireWorkerReceives(t, restarted, got, "after-start")
}

func TestPairClose(t *testing.T) {
	handler, endpoint := newSamplePair(t)
	require.NoError(t, handler.Start())

	client := newSamplePairClient(t, endpoint)
	replies := client.Receive()
	time.Sleep(100 * time.Millisecond)
	requireRouteReply(t, func() error { return client.Send(sampleRequest()) }, replies)

	require.NoError(t, handler.Close())
	require.True(t, handler.IsRouteExist(sampleRoute))

	client.Timeout(500 * time.Millisecond)
	client.Attempt(1)
	requireDeliveryStops(t, func() error { return client.Send(sampleRequest()) }, client.Receive())
	require.NoError(t, handler.Close())
	requireControlStatusTimeout(t, endpoint)
	require.NoError(t, client.Close())

	require.NoError(t, handler.Start())
	restarted := newSamplePairClient(t, endpoint)
	restartedReplies := restarted.Receive()
	time.Sleep(100 * time.Millisecond)
	requireRouteReply(t, func() error { return restarted.Send(sampleRequest()) }, restartedReplies)
}

func TestPublisherClose(t *testing.T) {
	handler, endpoint := newSamplePublisher(t)
	require.NoError(t, handler.Start())

	subscriber := newSamplePublisherClient(t, endpoint)
	control := newSamplePublisherControl(t, endpoint)
	requireBroadcast(t, control, subscriber.Receive(), "before-close")

	require.NoError(t, handler.Close())
	require.NoError(t, handler.Close())

	control.Timeout(500 * time.Millisecond)
	control.Attempt(1)
	err := control.Broadcast(broadcastReply("after-close"))
	require.ErrorIs(t, err, message.ErrReqTimeout)
	_, err = control.HandlerStatus()
	require.ErrorIs(t, err, message.ErrReqTimeout)

	require.NoError(t, handler.Start())
	restartedSub := newSamplePublisherClient(t, endpoint)
	restartedControl := newSamplePublisherControl(t, endpoint)
	requireBroadcast(t, restartedControl, restartedSub.Receive(), "after-start")
}

func newSampleReplier(t *testing.T) (*Replier, message.Endpoint) {
	t.Helper()

	endpoint := tcpTestEndpoint(t)
	handler := NewReplier()
	handler.SetEndpoint(endpoint)
	handler.SetMushroomURL(testMushroomURL(t.Name()))
	require.NoError(t, handler.Route(sampleRoute, sampleHandle))
	t.Cleanup(func() { _ = handler.Close() })
	return handler, endpoint
}

func newSampleBasicReplier(t *testing.T) (*BasicReplier, message.Endpoint) {
	t.Helper()

	endpoint := tcpTestEndpoint(t)
	handler := NewBasicReplier()
	handler.SetEndpoint(endpoint)
	handler.SetMushroomURL(testMushroomURL(t.Name()))
	require.NoError(t, handler.Route(sampleRoute, sampleHandle))
	t.Cleanup(func() { _ = handler.Close() })
	return handler, endpoint
}

func newSampleWorker(t *testing.T) (*Worker, message.Endpoint, <-chan string) {
	t.Helper()

	endpoint := inprocTestEndpoint(t)
	got := make(chan string, 4)
	handler := NewWorker()
	handler.SetEndpoint(endpoint)
	handler.SetMushroomURL(testMushroomURL(t.Name()))
	require.NoError(t, handler.Route(sampleRoute, func(req message.RequestInterface) message.ReplyInterface {
		id, _ := req.RouteParameters().StringValue("id")
		got <- id
		return req.Ok(datatype.New())
	}))
	t.Cleanup(func() { _ = handler.Close() })
	return handler, endpoint, got
}

func newSamplePair(t *testing.T) (*Pair, message.Endpoint) {
	t.Helper()

	endpoint := inprocTestEndpoint(t)
	handler := NewPair()
	handler.SetEndpoint(endpoint)
	handler.SetMushroomURL(testMushroomURL(t.Name()))
	require.NoError(t, handler.Route(sampleRoute, sampleHandle))
	t.Cleanup(func() { _ = handler.Close() })
	return handler, endpoint
}

func newSamplePublisher(t *testing.T) (*Publisher, message.Endpoint) {
	t.Helper()

	endpoint := inprocTestEndpoint(t)
	handler := NewPublisher()
	handler.SetEndpoint(endpoint)
	handler.SetMushroomURL(testMushroomURL(t.Name()))
	t.Cleanup(func() { _ = handler.Close() })
	return handler, endpoint
}

func inprocTestEndpoint(t *testing.T) message.Endpoint {
	t.Helper()
	return message.NewEndpoint(strings.ReplaceAll(t.Name(), "/", "_"), 0)
}

func sampleHandle(req message.RequestInterface) message.ReplyInterface {
	return req.Ok(datatype.New().Set("route", sampleRoute))
}

func workerRequest(id string) *message.Request {
	return &message.Request{
		Command:    sampleRoute,
		Parameters: datatype.New().Set("id", id),
	}
}

func broadcastReply(event string) message.Reply {
	return message.Reply{
		Status:     message.OK,
		Parameters: datatype.New().Set("event", event),
	}
}

func newSampleReplierClient(t *testing.T, endpoint message.Endpoint) *protocolClient.ReplierClient {
	t.Helper()

	client, err := protocolClient.NewReplier(endpoint.Id, endpoint.Port)
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close() })
	client.Timeout(5 * time.Second)
	client.Attempt(2)
	return client
}

func newSampleWorkerClient(t *testing.T, endpoint message.Endpoint) *protocolClient.WorkerClient {
	t.Helper()

	client, err := protocolClient.NewWorker(endpoint.Id, endpoint.Port)
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close() })
	client.Timeout(5 * time.Second)
	client.Attempt(2)
	return client
}

func newSamplePairClient(t *testing.T, endpoint message.Endpoint) *protocolClient.PairClient {
	t.Helper()

	client, err := protocolClient.NewPair(endpoint.Id, endpoint.Port)
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close() })
	client.Timeout(5 * time.Second)
	client.Attempt(2)
	return client
}

func newSamplePublisherClient(t *testing.T, endpoint message.Endpoint) *protocolClient.PublisherClient {
	t.Helper()

	client, err := protocolClient.NewPublisher(endpoint.Id, endpoint.Port)
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close() })
	client.Timeout(5 * time.Second)
	client.Attempt(2)
	return client
}

func newSamplePublisherControl(t *testing.T, endpoint message.Endpoint) *protocolClient.PublisherControl {
	t.Helper()

	controlEndpoint := NewInternalControlEndpoint(endpoint)
	control, err := protocolClient.NewPublisherControl(controlEndpoint.Id, controlEndpoint.Port)
	require.NoError(t, err)
	t.Cleanup(func() { _ = control.Close() })
	control.Timeout(5 * time.Second)
	control.Attempt(2)
	return control
}

func requireRouteReply(t *testing.T, send func() error, replies <-chan message.ReplyInterface) {
	t.Helper()

	require.NoError(t, send())
	select {
	case reply := <-replies:
		require.True(t, reply.IsOK(), reply.ErrorMessage())
		route, err := reply.ReplyParameters().StringValue("route")
		require.NoError(t, err)
		require.Equal(t, sampleRoute, route)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for a reply")
	}
}

func requireDeliveryStops(t *testing.T, send func() error, replies <-chan message.ReplyInterface) {
	t.Helper()

	err := send()
	if err != nil {
		requireSendStopped(t, err)
		return
	}
	select {
	case reply := <-replies:
		t.Fatalf("handler replied after Close: %s", reply.ErrorMessage())
	case <-time.After(600 * time.Millisecond):
	}
}

func requireControlStatusTimeout(t *testing.T, endpoint message.Endpoint) {
	t.Helper()

	controlEndpoint := NewInternalControlEndpoint(endpoint)
	control, err := protocolClient.NewControl(controlEndpoint.Id, controlEndpoint.Port)
	require.NoError(t, err)
	t.Cleanup(func() { _ = control.Close() })
	control.Timeout(500 * time.Millisecond)
	control.Attempt(1)
	_, err = control.HandlerStatus()
	require.ErrorIs(t, err, message.ErrReqTimeout)
}

func requireSendStopped(t *testing.T, err error) {
	t.Helper()
	require.True(t,
		errors.Is(err, message.ErrReqTimeout) || strings.Contains(err.Error(), "send-timeout"),
		"expected the send to time out, got %v", err)
}

func requireWorkerReceives(t *testing.T, client *protocolClient.WorkerClient, got <-chan string, id string) {
	t.Helper()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		require.NoError(t, client.Send(workerRequest(id)))
		select {
		case gotID := <-got:
			require.Equal(t, id, gotID)
			return
		case <-time.After(50 * time.Millisecond):
		}
	}
	t.Fatalf("timed out waiting for worker %s", id)
}

func requireWorkerIdle(t *testing.T, got <-chan string) {
	t.Helper()

	select {
	case id := <-got:
		t.Fatalf("worker ran after Close: %s", id)
	case <-time.After(400 * time.Millisecond):
	}
}

func requireBroadcast(t *testing.T, control *protocolClient.PublisherControl, replies <-chan message.ReplyInterface, event string) {
	t.Helper()

	deadline := time.Now().Add(4 * time.Second)
	for {
		require.NoError(t, control.Broadcast(broadcastReply(event)))
		select {
		case reply := <-replies:
			require.True(t, reply.IsOK(), reply.ErrorMessage())
			got, err := reply.ReplyParameters().StringValue("event")
			require.NoError(t, err)
			if got == event {
				return
			}
		case <-time.After(50 * time.Millisecond):
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for broadcast %s", event)
		}
	}
}
