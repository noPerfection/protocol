package handler

import (
	"strings"
	"testing"
	"time"

	"github.com/ara-foundation/datatype"
	"github.com/ara-foundation/log"
	protocolClient "github.com/ara-foundation/protocol/client"
	"github.com/ara-foundation/protocol/message"
	zmq "github.com/pebbe/zmq4"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
)

type TestSyncReplierSuite struct {
	suite.Suite
	syncReplier    *SyncReplier
	handlerConfig  message.Endpoint
	managerClient  *zmq.Socket
	externalClient *zmq.Socket
	logger         *log.Logger
	routes         map[string]HandleFunc
}

func (test *TestSyncReplierSuite) SetupTest() {
	s := &test.Suite

	logger, err := log.New("sync-replier", false)
	test.Suite.Require().NoError(err, "failed to create logger")
	test.logger = logger

	test.syncReplier = NewSyncReplier()

	test.routes = make(map[string]HandleFunc, 2)
	test.routes["command_1"] = func(request message.RequestInterface) message.ReplyInterface {
		time.Sleep(time.Millisecond * 100)
		return request.Ok(request.RouteParameters().Set("id", request.CommandName()))
	}
	test.routes["command_2"] = func(request message.RequestInterface) message.ReplyInterface {
		time.Sleep(time.Millisecond * 200)
		return request.Ok(request.RouteParameters().Set("id", request.CommandName()))
	}

	err = test.syncReplier.Route("command_1", test.routes["command_1"])
	s.Require().NoError(err)
	err = test.syncReplier.Route("command_2", test.routes["command_2"])
	s.Require().NoError(err)

	testID := strings.ReplaceAll(test.T().Name(), "/", "_")
	test.handlerConfig = message.NewEndpoint(testID, 0)

	s.Require().NoError(test.syncReplier.SetLogger(test.logger))

	test.syncReplier.SetEndpoint(test.handlerConfig)
	test.syncReplier.SetMushroomURL(testMushroomURL(testID))
	s.Require().NoError(test.syncReplier.SetLogger(test.logger))

	test.managerClient, err = zmq.NewSocket(zmq.REQ)
	s.Require().NoError(err)
	managerConfig := NewInternalControlEndpoint(test.handlerConfig)
	managerUrl := managerConfig.ClientUrl()
	err = test.managerClient.Connect(managerUrl)
	s.Require().NoError(err)

	externalClient, err := test.newExternalClient()
	s.Require().NoError(err)
	test.externalClient = externalClient
}

func (test *TestSyncReplierSuite) newExternalClient() (*zmq.Socket, error) {
	s := &test.Suite

	externalClient, err := zmq.NewSocket(zmq.REQ)
	if err != nil {
		return nil, err
	}
	if err := externalClient.SetLinger(0); err != nil {
		_ = externalClient.Close()
		return nil, err
	}
	if err := externalClient.Connect(test.handlerConfig.ClientUrl()); err != nil {
		_ = externalClient.Close()
		return nil, err
	}

	s.Require().NotNil(externalClient)
	return externalClient, nil
}

func (test *TestSyncReplierSuite) req(client *zmq.Socket, request message.Request) message.ReplyInterface {
	s := &test.Suite

	reqStr, err := test.syncReplier.Packer().SerializeRequest(&request)
	s.Require().NoError(err)

	_, err = client.SendMessage(reqStr)
	s.Require().NoError(err)

	raw, err := client.RecvMessage(0)
	s.Require().NoError(err)

	reply, _, err := test.syncReplier.Packer().DeserializeReply(raw)
	s.Require().NoError(err)

	return reply
}

func (test *TestSyncReplierSuite) externalReq(client *zmq.Socket, request message.Request) (message.ReplyInterface, error) {
	reqStr, err := test.syncReplier.Packer().SerializeRequest(&request)
	if err != nil {
		return nil, err
	}
	if _, err := client.SendMessage(reqStr); err != nil {
		return nil, err
	}

	raw, err := client.RecvMessage(0)
	if err != nil {
		return nil, err
	}

	reply, _, err := test.syncReplier.Packer().DeserializeReply(raw)
	return reply, err
}

func (test *TestSyncReplierSuite) handlerStatus() string {
	s := &test.Suite

	req := message.Request{Command: HandlerStatus, Parameters: datatype.New()}
	reply := test.req(test.managerClient, req)
	s.Require().True(reply.IsOK())

	status, err := reply.ReplyParameters().StringValue("status")
	s.Require().NoError(err)

	return status
}

func (test *TestSyncReplierSuite) cleanOut() {
	s := &test.Suite

	if test.externalClient != nil {
		s.Require().NoError(test.externalClient.Close())
	}

	err := test.managerClient.Close()
	s.Require().NoError(err)

	time.Sleep(time.Millisecond * 100)
}

func (test *TestSyncReplierSuite) Test_10_StartHandlesOneRequestAtATime() {
	s := &test.Suite

	err := test.syncReplier.Start()
	s.Require().NoError(err)

	s.Require().Equal(SocketReady, test.syncReplier.Control.Status())
	s.Require().NotNil(test.syncReplier.socket)

	secondClient, err := test.newExternalClient()
	s.Require().NoError(err)
	defer func() { _ = secondClient.Close() }()

	type requestResult struct {
		command string
		reply   message.ReplyInterface
		err     error
	}

	start := make(chan struct{})
	results := make(chan requestResult, 2)
	request := func(externalClient *zmq.Socket, command string) {
		<-start
		req := message.Request{Command: command, Parameters: datatype.New()}
		reply, err := test.externalReq(externalClient, req)
		results <- requestResult{command: command, reply: reply, err: err}
	}

	go request(test.externalClient, "command_1")
	go request(secondClient, "command_2")

	startedAt := time.Now()
	close(start)

	for i := 0; i < 2; i++ {
		result := <-results
		s.Require().NoError(result.err)
		s.Require().True(result.reply.IsOK())
		id, err := result.reply.ReplyParameters().StringValue("id")
		s.Require().NoError(err)
		s.Require().Equal(result.command, id)
	}

	s.Require().GreaterOrEqual(time.Since(startedAt), time.Millisecond*280)

	req := message.Request{Command: HandlerStop, Parameters: datatype.New()}
	reply := test.req(test.managerClient, req)
	s.Require().True(reply.IsOK())

	test.cleanOut()
}

func (test *TestSyncReplierSuite) Test_11_ControlLifecycle() {
	s := &test.Suite

	err := test.syncReplier.Start()
	s.Require().NoError(err)
	s.Require().Equal(SocketReady, test.handlerStatus())

	req := message.Request{Command: "command_1", Parameters: datatype.New()}
	reply, err := test.externalReq(test.externalClient, req)
	s.Require().NoError(err)
	s.Require().True(reply.IsOK())

	controlReq := message.Request{Command: HandlerStop, Parameters: datatype.New()}
	controlReply := test.req(test.managerClient, controlReq)
	s.Require().True(controlReply.IsOK())
	time.Sleep(time.Millisecond * 150)

	s.Require().NoError(test.externalClient.SetSndtimeo(time.Second))
	s.Require().NoError(test.externalClient.SetRcvtimeo(time.Second))
	reply, err = test.externalReq(test.externalClient, req)
	s.Require().Error(err)
	s.Require().Nil(reply)
	s.Require().Equal(SocketNil, test.handlerStatus())

	controlReq = message.Request{Command: HandlerStart, Parameters: datatype.New()}
	controlReply = test.req(test.managerClient, controlReq)
	s.Require().True(controlReply.IsOK())
	status, err := controlReply.ReplyParameters().StringValue("status")
	s.Require().NoError(err)
	s.Require().Equal(SocketReady, status)
	s.Require().Equal(SocketReady, test.handlerStatus())

	s.Require().NoError(test.externalClient.Close())
	test.externalClient, err = test.newExternalClient()
	s.Require().NoError(err)

	reply, err = test.externalReq(test.externalClient, req)
	s.Require().NoError(err)
	s.Require().True(reply.IsOK())

	controlReq = message.Request{Command: HandlerStop, Parameters: datatype.New()}
	controlReply = test.req(test.managerClient, controlReq)
	s.Require().True(controlReply.IsOK())

	test.cleanOut()
}

func (test *TestSyncReplierSuite) Test_13_WhitelistHMAC() {
	s := &test.Suite
	defer test.cleanOut()

	const secret = "sync-replier-secret"
	s.Require().NoError(test.syncReplier.Whitelist("command_1", secret))
	s.Require().NoError(test.syncReplier.Start())
	time.Sleep(time.Millisecond * 100)

	unsigned := message.Request{
		Command:    "command_1",
		Parameters: datatype.New().Set("id", "unsigned"),
	}
	unsignedEnvelope, err := test.syncReplier.Packer().SerializeRequest(&unsigned)
	s.Require().NoError(err)
	_, err = test.externalClient.SendMessage(unsignedEnvelope)
	s.Require().NoError(err)
	raw, err := test.externalClient.RecvMessage(0)
	s.Require().NoError(err)
	unsignedReply, _, err := test.syncReplier.Packer().DeserializeReply(raw)
	s.Require().NoError(err)
	s.Require().False(unsignedReply.IsOK())
	s.Require().Equal(message.ErrAccessDenied.Error(), unsignedReply.ErrorMessage())

	signed := message.Request{
		Command:    "command_1",
		Parameters: datatype.New().Set("id", "signed"),
	}
	hmacHash := message.ComputeHMAC(signed.String(), secret)
	signedEnvelope, err := test.syncReplier.Packer().SerializeRequest(&signed, hmacHash)
	s.Require().NoError(err)
	_, err = test.externalClient.SendMessage(signedEnvelope)
	s.Require().NoError(err)
	raw, err = test.externalClient.RecvMessage(0)
	s.Require().NoError(err)
	signedReply, replyHmac, err := test.syncReplier.Packer().DeserializeReply(raw)
	s.Require().NoError(err)
	s.Require().True(signedReply.IsOK())
	s.Require().NotEmpty(replyHmac)
	s.Require().True(message.VerifyHMAC(signedReply.String(), secret, replyHmac))

	controlReq := message.Request{Command: HandlerStop, Parameters: datatype.New()}
	controlReply := test.req(test.managerClient, controlReq)
	s.Require().True(controlReply.IsOK())
}

func (test *TestSyncReplierSuite) Test_14_RequireWhitelist() {
	s := &test.Suite
	defer test.cleanOut()

	const secret = "require-whitelist-secret"
	_, serverSecret, err := message.GenerateCurveKey()
	s.Require().NoError(err)
	test.syncReplier.Secure(serverSecret)
	test.syncReplier.RequireWhitelist("command_1")
	s.Require().True(test.syncReplier.IsWhitelistRequired("command_1"))
	s.Require().NoError(test.syncReplier.Whitelist("command_1", secret))
	s.Require().NoError(test.syncReplier.Start())
	time.Sleep(100 * time.Millisecond)

	unsigned := message.Request{
		Command:    "command_1",
		Parameters: datatype.New().Set("id", "unsigned"),
	}
	unsignedEnvelope, err := test.syncReplier.Packer().SerializeRequest(&unsigned)
	s.Require().NoError(err)
	_, err = test.externalClient.SendMessage(unsignedEnvelope)
	s.Require().NoError(err)
	raw, err := test.externalClient.RecvMessage(0)
	s.Require().NoError(err)
	unsignedReply, _, err := test.syncReplier.Packer().DeserializeReply(raw)
	s.Require().NoError(err)
	s.Require().False(unsignedReply.IsOK())
	s.Require().Equal(message.ErrAccessDenied.Error(), unsignedReply.ErrorMessage())

	signed := message.Request{
		Command:    "command_1",
		Parameters: datatype.New().Set("id", "signed"),
	}
	hmacHash := message.ComputeHMAC(signed.String(), secret)
	signedEnvelope, err := test.syncReplier.Packer().SerializeRequest(&signed, hmacHash)
	s.Require().NoError(err)
	_, err = test.externalClient.SendMessage(signedEnvelope)
	s.Require().NoError(err)
	raw, err = test.externalClient.RecvMessage(0)
	s.Require().NoError(err)
	signedReply, replyHmac, err := test.syncReplier.Packer().DeserializeReply(raw)
	s.Require().NoError(err)
	s.Require().True(signedReply.IsOK())
	s.Require().NotEmpty(replyHmac)
	s.Require().True(message.VerifyHMAC(signedReply.String(), secret, replyHmac))

	controlReq := message.Request{Command: HandlerStop, Parameters: datatype.New()}
	controlReply := test.req(test.managerClient, controlReq)
	s.Require().True(controlReply.IsOK())
}

func (test *TestSyncReplierSuite) Test_15_RequireWhitelistWithoutSecure() {
	s := &test.Suite

	test.syncReplier.RequireWhitelist("command_1")
	s.Require().True(test.syncReplier.IsWhitelistRequired("command_1"))
}

func (test *TestSyncReplierSuite) Test_16_RequireWhitelistRejectsUnlistedRoute() {
	s := &test.Suite
	defer test.cleanOut()

	_, serverSecret, err := message.GenerateCurveKey()
	s.Require().NoError(err)
	test.syncReplier.Secure(serverSecret)
	test.syncReplier.RequireWhitelist("command_1")
	s.Require().NoError(test.syncReplier.Start())
	time.Sleep(100 * time.Millisecond)

	open := message.Request{
		Command:    "command_1",
		Parameters: datatype.New().Set("id", "open"),
	}
	openEnvelope, err := test.syncReplier.Packer().SerializeRequest(&open)
	s.Require().NoError(err)
	_, err = test.externalClient.SendMessage(openEnvelope)
	s.Require().NoError(err)
	raw, err := test.externalClient.RecvMessage(0)
	s.Require().NoError(err)
	openReply, _, err := test.syncReplier.Packer().DeserializeReply(raw)
	s.Require().NoError(err)
	s.Require().False(openReply.IsOK())
	s.Require().Equal(message.ErrAccessDenied.Error()+", whitelist required", openReply.ErrorMessage())

	controlReq := message.Request{Command: HandlerStop, Parameters: datatype.New()}
	controlReply := test.req(test.managerClient, controlReq)
	s.Require().True(controlReply.IsOK())
}

func (test *TestSyncReplierSuite) Test_12_StartWithoutLogger() {
	s := &test.Suite
	defer test.cleanOut()

	svc := NewSyncReplier()
	testID := strings.ReplaceAll(test.T().Name(), "/", "_")
	handlerConfig := message.NewEndpoint(testID, 0)
	svc.SetEndpoint(handlerConfig)
	svc.SetMushroomURL(testMushroomURL(testID))
	s.Require().NoError(svc.Route("command_1", test.routes["command_1"]))

	s.Require().NoError(svc.Start())
	s.Require().Equal(SocketReady, svc.Control.Status())

	managerClient, err := zmq.NewSocket(zmq.REQ)
	s.Require().NoError(err)
	defer func() { _ = managerClient.Close() }()

	managerConfig := NewInternalControlEndpoint(handlerConfig)
	s.Require().NoError(managerClient.Connect(managerConfig.ClientUrl()))

	controlReq := message.Request{Command: HandlerStop, Parameters: datatype.New()}
	controlReply := test.req(managerClient, controlReq)
	s.Require().True(controlReply.IsOK())
}

func TestSyncReplier(t *testing.T) {
	suite.Run(t, new(TestSyncReplierSuite))
}

func TestSyncReplierClose(t *testing.T) {
	endpoint := tcpTestEndpoint(t)
	testID := strings.ReplaceAll(t.Name(), "/", "_")

	handler := NewSyncReplier()
	handler.SetEndpoint(endpoint)
	handler.SetMushroomURL(testMushroomURL(testID))
	require.NoError(t, handler.Route(sampleRoute, func(req message.RequestInterface) message.ReplyInterface {
		return req.Ok(datatype.New().Set("route", sampleRoute))
	}))
	t.Cleanup(func() { _ = handler.Close() })

	require.NoError(t, handler.Start())

	client := newSampleSyncReplierClient(t, endpoint, "", "")
	requireSampleRouteOK(t, client)

	require.NoError(t, handler.Close())
	require.True(t, handler.IsRouteExist(sampleRoute))

	client.Timeout(500 * time.Millisecond)
	client.Attempt(1)
	_, err := client.Request(sampleRequest())
	require.ErrorIs(t, err, message.ErrReqTimeout)

	controlEndpoint := NewInternalControlEndpoint(endpoint)
	control, err := protocolClient.NewControl(controlEndpoint.Id, controlEndpoint.Port)
	require.NoError(t, err)
	t.Cleanup(func() { _ = control.Close() })
	control.Timeout(500 * time.Millisecond)
	control.Attempt(1)
	require.NoError(t, handler.Close())
	_, err = control.HandlerStatus()
	require.ErrorIs(t, err, message.ErrReqTimeout)

	require.NoError(t, handler.Start())

	restarted := newSampleSyncReplierClient(t, endpoint, "", "")
	requireSampleRouteOK(t, restarted)
}
