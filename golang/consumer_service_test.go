/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package golang

import (
	"context"
	"errors"
	"reflect"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/rocketmq-clients/golang/v5/credentials"
	"github.com/apache/rocketmq-clients/golang/v5/pkg/utils"
	v2 "github.com/apache/rocketmq-clients/golang/v5/protocol/v2"
	"github.com/golang/mock/gomock"
	"go.uber.org/zap"
	"google.golang.org/protobuf/types/known/durationpb"
)

type noopMessageInterceptor struct{}

func (noopMessageInterceptor) doBefore(MessageHookPoints, []*MessageCommon) error { return nil }

func (noopMessageInterceptor) doAfter(MessageHookPoints, []*MessageCommon, time.Duration, MessageHookPointsStatus) error {
	return nil
}

// recordingProcessQueue records how the consume service settles each message.
type recordingProcessQueue struct {
	mq *v2.MessageQueue

	mu         sync.Mutex
	discarded  []string
	erased     []string
	erasedFifo []string

	settled chan string
}

func newRecordingProcessQueue() *recordingProcessQueue {
	return &recordingProcessQueue{
		mq:      &v2.MessageQueue{Topic: &v2.Resource{Name: MOCK_TOPIC}, Id: 0},
		settled: make(chan string, 64),
	}
}

func (pq *recordingProcessQueue) getMessageQueue() *v2.MessageQueue { return pq.mq }

func (pq *recordingProcessQueue) expired() bool { return false }

func (pq *recordingProcessQueue) drop() {}

func (pq *recordingProcessQueue) fetchMessageImmediately() {}

func (pq *recordingProcessQueue) discardMessage(mv *MessageView) {
	pq.mu.Lock()
	pq.discarded = append(pq.discarded, mv.GetMessageId())
	pq.mu.Unlock()
	pq.settled <- "discard:" + mv.GetMessageId()
}

func (pq *recordingProcessQueue) eraseMessage(mv *MessageView, _ ConsumerResult) {
	pq.mu.Lock()
	pq.erased = append(pq.erased, mv.GetMessageId())
	pq.mu.Unlock()
	pq.settled <- "erase:" + mv.GetMessageId()
}

func (pq *recordingProcessQueue) discardFifoMessage(mv *MessageView) {
	pq.settled <- "discardFifo:" + mv.GetMessageId()
}

func (pq *recordingProcessQueue) eraseFifoMessage(mv *MessageView, result ConsumerResult, callback func(ConsumerResult)) {
	pq.mu.Lock()
	pq.erasedFifo = append(pq.erasedFifo, mv.GetMessageId())
	pq.mu.Unlock()
	pq.settled <- "eraseFifo:" + mv.GetMessageId()
	if callback != nil {
		callback(result)
	}
}

func (pq *recordingProcessQueue) snapshot() (discarded, erased, erasedFifo []string) {
	pq.mu.Lock()
	defer pq.mu.Unlock()
	return append([]string(nil), pq.discarded...), append([]string(nil), pq.erased...), append([]string(nil), pq.erasedFifo...)
}

func liteMessageView(id string, liteTopic string) *MessageView {
	return &MessageView{
		messageId: id,
		topic:     MOCK_TOPIC,
		body:      []byte("body"),
		liteTopic: liteTopic,
	}
}

// A lite standard consumer must not preserve the order inside a lite topic: every
// message of the batch has to reach the listener before any of them returns.
func TestLiteStandardConsumeServiceConsumesConcurrently(t *testing.T) {
	const messageNum = 4

	entered := make(chan struct{}, messageNum)
	release := make(chan struct{})
	listener := &FuncMessageListener{
		Consume: func(*MessageView) ConsumerResult {
			entered <- struct{}{}
			<-release
			return SUCCESS
		},
	}

	threadPool := NewSimpleThreadPool("LiteStandardConsumeTest", messageNum, messageNum)
	defer threadPool.Shutdown()
	service := NewLiteStandardConsumeService("client-id", listener, threadPool, noopMessageInterceptor{})

	pq := newRecordingProcessQueue()
	messageViews := make([]*MessageView, 0, messageNum)
	for i := 0; i < messageNum; i++ {
		messageViews = append(messageViews, liteMessageView(strconv.Itoa(i), "lite-topic"))
	}

	service.consume(pq, messageViews)

	for i := 0; i < messageNum; i++ {
		select {
		case <-entered:
		case <-time.After(10 * time.Second):
			close(release)
			t.Fatalf("only %d of %d messages reached the listener concurrently", i, messageNum)
		}
	}
	close(release)

	for i := 0; i < messageNum; i++ {
		select {
		case <-pq.settled:
		case <-time.After(10 * time.Second):
			t.Fatalf("only %d of %d messages were settled", i, messageNum)
		}
	}

	discarded, erased, erasedFifo := pq.snapshot()
	if len(discarded) != 0 {
		t.Errorf("expected no discarded message, got %v", discarded)
	}
	if len(erased) != 0 {
		t.Errorf("expected no message settled through the standard path, got %v", erased)
	}
	if len(erasedFifo) != messageNum {
		t.Errorf("expected %d messages settled through the fifo path, got %v", messageNum, erasedFifo)
	}
}

func TestLiteStandardConsumeServiceDiscardsCorruptedMessage(t *testing.T) {
	consumed := make(chan struct{}, 1)
	listener := &FuncMessageListener{
		Consume: func(*MessageView) ConsumerResult {
			consumed <- struct{}{}
			return SUCCESS
		},
	}

	threadPool := NewSimpleThreadPool("LiteStandardConsumeTest", 1, 1)
	defer threadPool.Shutdown()
	service := NewLiteStandardConsumeService("client-id", listener, threadPool, noopMessageInterceptor{})

	pq := newRecordingProcessQueue()
	corrupted := liteMessageView("corrupted", "lite-topic")
	corrupted.corrupted = true

	service.consume(pq, []*MessageView{corrupted})

	select {
	case settled := <-pq.settled:
		if settled != "discard:corrupted" {
			t.Fatalf("expected the corrupted message to be discarded, got %s", settled)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("expected the corrupted message to be discarded")
	}

	select {
	case <-consumed:
		t.Fatal("expected the corrupted message not to reach the listener")
	default:
	}
}

func TestCreateConsumeServiceSelectsByClientTypeAndFifo(t *testing.T) {
	cases := []struct {
		name  string
		lite  bool
		fifo  bool
		check func(ConsumeService) bool
	}{
		{
			name: "lite fifo",
			lite: true,
			fifo: true,
			check: func(service ConsumeService) bool {
				_, ok := service.(*liteFifoConsumeService)
				return ok
			},
		},
		{
			name: "lite standard",
			lite: true,
			fifo: false,
			check: func(service ConsumeService) bool {
				_, ok := service.(*liteStandardConsumeService)
				return ok
			},
		},
		{
			name: "fifo",
			lite: false,
			fifo: true,
			check: func(service ConsumeService) bool {
				_, ok := service.(*fifoConsumeService)
				return ok
			},
		},
		{
			name: "standard",
			lite: false,
			fifo: false,
			check: func(service ConsumeService) bool {
				_, ok := service.(*standardConsumeService)
				return ok
			},
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			var pc *defaultPushConsumer
			if c.lite {
				consumer, err := NewLitePushConsumer(
					&Config{Endpoint: fakeAddress, NameSpace: "test-namespace", ConsumerGroup: MOCK_GROUP},
					&LitePushConsumerConfig{bindTopic: MOCK_TOPIC},
					WithPushMessageListener(&FuncMessageListener{
						Consume: func(*MessageView) ConsumerResult { return SUCCESS },
					}),
				)
				if err != nil {
					t.Fatalf("failed to create lite push consumer: %v", err)
				}
				pc = consumer.(*defaultLitePushConsumer).defaultPushConsumer
			} else {
				consumer, err := NewPushConsumer(
					&Config{Endpoint: fakeAddress, NameSpace: "test-namespace", ConsumerGroup: MOCK_GROUP},
					WithPushSubscriptionExpressions(map[string]*FilterExpression{MOCK_TOPIC: SUB_ALL}),
					WithPushMessageListener(&FuncMessageListener{
						Consume: func(*MessageView) ConsumerResult { return SUCCESS },
					}),
				)
				if err != nil {
					t.Fatalf("failed to create push consumer: %v", err)
				}
				pc = consumer.(*defaultPushConsumer)
			}
			pc.cli.log = zap.NewNop().Sugar()
			pc.pcSettings.isFifo = c.fifo

			threadPool := NewSimpleThreadPool("CreateConsumeServiceTest", 1, 1)
			defer threadPool.Shutdown()

			if service := pc.createConsumeService(threadPool); !c.check(service) {
				t.Fatalf("unexpected consume service %T", service)
			}
		})
	}
}

func newFifoTestHarness(t *testing.T, lite bool, accelerator bool, maxAttempts int32, retryDelay time.Duration, listener MessageListener) (*defaultPushConsumer, *defaultProcessQueue, *MockClientManager, ConsumeService, *simpleThreadPool) {
	t.Helper()
	var pc *defaultPushConsumer
	if lite {
		consumer, err := NewLitePushConsumer(
			&Config{Endpoint: fakeAddress, NameSpace: "test-namespace", ConsumerGroup: MOCK_GROUP, Credentials: &credentials.SessionCredentials{}},
			&LitePushConsumerConfig{bindTopic: MOCK_TOPIC},
			WithPushMessageListener(listener),
			WithPushEnableFifoConsumeAccelerator(accelerator),
		)
		if err != nil {
			t.Fatalf("failed to create lite push consumer: %v", err)
		}
		pc = consumer.(*defaultLitePushConsumer).defaultPushConsumer
	} else {
		consumer, err := NewPushConsumer(
			&Config{Endpoint: fakeAddress, ConsumerGroup: MOCK_GROUP, Credentials: &credentials.SessionCredentials{}},
			WithPushSubscriptionExpressions(map[string]*FilterExpression{MOCK_TOPIC: SUB_ALL}),
			WithPushMessageListener(listener),
			WithPushEnableFifoConsumeAccelerator(accelerator),
		)
		if err != nil {
			t.Fatalf("failed to create push consumer: %v", err)
		}
		pc = consumer.(*defaultPushConsumer)
	}
	manager := NewMockClientManager(gomock.NewController(t))
	pc.cli.clientManager = manager
	pc.cli.log = zap.NewNop().Sugar()
	pc.cli.inited.Store(true)
	pc.cli.on.Store(true)
	pc.pcSettings.isFifo = true
	pc.pcSettings.retryPolicy = &v2.RetryPolicy{
		MaxAttempts: maxAttempts,
		Strategy: &v2.RetryPolicy_CustomizedBackoff{
			CustomizedBackoff: &v2.CustomizedBackoff{
				Next: []*durationpb.Duration{durationpb.New(retryDelay)},
			},
		},
	}

	threadPool := NewSimpleThreadPool("FifoOrderingTest", 4, 64)
	service := pc.createConsumeService(threadPool)
	pc.consumerService = service

	mq := &v2.MessageQueue{
		Topic:              &v2.Resource{Name: MOCK_TOPIC},
		Id:                 0,
		Broker:             &v2.Broker{Name: "broker", Endpoints: fakeEndpoints()},
		AcceptMessageTypes: []v2.MessageType{v2.MessageType_FIFO},
	}
	dpq := newDefaultProcessQueue(pc, utils.ParseMessageQueue2Str(mq), mq, SUB_ALL)
	return pc, dpq, manager, service, threadPool
}

func fifoMessageView(id string, liteTopic string) *MessageView {
	return &MessageView{
		messageId:       id,
		topic:           MOCK_TOPIC,
		body:            []byte("body"),
		liteTopic:       liteTopic,
		endpoints:       fakeEndpoints(),
		ReceiptHandle:   "rh-" + id,
		deliveryAttempt: 1,
	}
}

// In FIFO mode, when message 1 fails and is scheduled for local retry,
// message 2 must not be dispatched until message 1 completes its retry and ACK.
func TestFifoConsumeServiceWaitsForRetryBeforeNextMessage(t *testing.T) {
	var mu sync.Mutex
	var events []string
	record := func(e string) {
		mu.Lock()
		events = append(events, e)
		mu.Unlock()
	}

	done := make(chan struct{})
	var m1Attempts atomic.Int32
	listener := &FuncMessageListener{
		Consume: func(mv *MessageView) ConsumerResult {
			if mv.GetMessageId() == "m1" {
				attempt := m1Attempts.Add(1)
				if attempt == 1 {
					record("consume:m1:fail")
					return FAILURE
				}
				record("consume:m1:ok")
				return SUCCESS
			}
			record("consume:" + mv.GetMessageId() + ":ok")
			return SUCCESS
		},
	}

	_, dpq, manager, service, pool := newFifoTestHarness(t, false, false, 3, 40*time.Millisecond, listener)
	defer pool.Shutdown()
	defer dpq.drop()

	manager.EXPECT().AckMessage(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		DoAndReturn(func(_ context.Context, _ *v2.Endpoints, req *v2.AckMessageRequest, _ time.Duration) (*v2.AckMessageResponse, error) {
			id := req.GetEntries()[0].GetMessageId()
			record("ack:" + id)
			if id == "m2" {
				close(done)
			}
			return &v2.AckMessageResponse{Status: &v2.Status{Code: v2.Code_OK}}, nil
		}).Times(2)

	mvs := []*MessageView{fifoMessageView("m1", ""), fifoMessageView("m2", "")}
	dpq.cacheMessages(mvs)
	service.consume(dpq, mvs)

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for m2 ack")
	}

	want := []string{"consume:m1:fail", "consume:m1:ok", "ack:m1", "consume:m2:ok", "ack:m2"}
	mu.Lock()
	got := append([]string(nil), events...)
	mu.Unlock()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("FIFO ordering violated during retry: got %v, want %v", got, want)
	}
}

// With enableFifoConsumeAccelerator enabled on LitePushConsumer, a retry on
// liteTopic A must block A2 until A1 settles, while liteTopic B proceeds in parallel.
func TestLiteFifoConsumeServiceWaitsForRetryWithinSameLiteTopic(t *testing.T) {
	var mu sync.Mutex
	var aEvents []string
	recordA := func(e string) {
		mu.Lock()
		aEvents = append(aEvents, e)
		mu.Unlock()
	}

	bDone := make(chan struct{})
	a2Done := make(chan struct{})
	var a1Attempts atomic.Int32

	listener := &FuncMessageListener{
		Consume: func(mv *MessageView) ConsumerResult {
			switch mv.GetMessageId() {
			case "a1":
				if a1Attempts.Add(1) == 1 {
					recordA("consume:a1:fail")
					return FAILURE
				}
				recordA("consume:a1:ok")
				return SUCCESS
			case "a2":
				recordA("consume:a2:ok")
				return SUCCESS
			default:
				return SUCCESS
			}
		},
	}

	_, dpq, manager, service, pool := newFifoTestHarness(t, true, true, 3, 60*time.Millisecond, listener)
	defer pool.Shutdown()
	defer dpq.drop()

	manager.EXPECT().AckMessage(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		DoAndReturn(func(_ context.Context, _ *v2.Endpoints, req *v2.AckMessageRequest, _ time.Duration) (*v2.AckMessageResponse, error) {
			id := req.GetEntries()[0].GetMessageId()
			switch id {
			case "a1":
				recordA("ack:a1")
			case "a2":
				recordA("ack:a2")
				close(a2Done)
			case "b1":
				close(bDone)
			}
			return &v2.AckMessageResponse{Status: &v2.Status{Code: v2.Code_OK}}, nil
		}).Times(3)

	mvs := []*MessageView{
		fifoMessageView("a1", "lt-a"),
		fifoMessageView("a2", "lt-a"),
		fifoMessageView("b1", "lt-b"),
	}
	dpq.cacheMessages(mvs)
	service.consume(dpq, mvs)

	select {
	case <-bDone:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for b1 ack")
	}
	select {
	case <-a2Done:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for a2 ack")
	}

	wantA := []string{"consume:a1:fail", "consume:a1:ok", "ack:a1", "consume:a2:ok", "ack:a2"}
	mu.Lock()
	gotA := append([]string(nil), aEvents...)
	mu.Unlock()
	if !reflect.DeepEqual(gotA, wantA) {
		t.Fatalf("Lite FIFO ordering violated during retry: got %v, want %v", gotA, wantA)
	}
}

// If a1 returns FAILURE on attempt 1 and SUSPEND on attempt 2, a2 (same liteTopic)
// must also be suspended and never delivered to the listener, while b1 (different liteTopic)
// still gets consumed.
func TestLiteFifoConsumeServiceSuspendsSameLiteTopicAfterRetryReturnsSuspend(t *testing.T) {
	var a1Attempts atomic.Int32
	var a2Consumed atomic.Bool
	b1Acked := make(chan struct{})
	a2Suspended := make(chan struct{})

	listener := &FuncMessageListener{
		Consume: func(mv *MessageView) ConsumerResult {
			switch mv.GetMessageId() {
			case "a1":
				if a1Attempts.Add(1) == 1 {
					return FAILURE
				}
				return NewConsumerResultSuspend(5 * time.Second)
			case "a2":
				a2Consumed.Store(true)
				return SUCCESS
			default:
				return SUCCESS
			}
		},
	}

	_, dpq, manager, service, pool := newFifoTestHarness(t, true, false, 3, 30*time.Millisecond, listener)
	defer pool.Shutdown()
	defer dpq.drop()

	manager.EXPECT().ChangeInvisibleDuration(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		DoAndReturn(func(_ context.Context, _ *v2.Endpoints, req *v2.ChangeInvisibleDurationRequest, _ time.Duration) (*v2.ChangeInvisibleDurationResponse, error) {
			if req.GetMessageId() == "a2" {
				close(a2Suspended)
			}
			return &v2.ChangeInvisibleDurationResponse{Status: &v2.Status{Code: v2.Code_OK}}, nil
		}).Times(2)

	manager.EXPECT().AckMessage(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		DoAndReturn(func(_ context.Context, _ *v2.Endpoints, req *v2.AckMessageRequest, _ time.Duration) (*v2.AckMessageResponse, error) {
			if req.GetEntries()[0].GetMessageId() == "b1" {
				close(b1Acked)
			}
			return &v2.AckMessageResponse{Status: &v2.Status{Code: v2.Code_OK}}, nil
		}).Times(1)

	mvs := []*MessageView{
		fifoMessageView("a1", "lt-a"),
		fifoMessageView("a2", "lt-a"),
		fifoMessageView("b1", "lt-b"),
	}
	dpq.cacheMessages(mvs)
	service.consume(dpq, mvs)

	select {
	case <-a2Suspended:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for a2 suspend")
	}
	select {
	case <-b1Acked:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for b1 ack")
	}

	if a2Consumed.Load() {
		t.Fatal("a2 should have been suspended instead of consumed after a1 suspended on retry")
	}
}

// When ACK fails on the first RPC and is retried asynchronously, message 2 must
// not start until message 1's ACK retry finishes.
func TestFifoConsumeServiceWaitsForAsyncAckRetryBeforeNextMessage(t *testing.T) {
	var mu sync.Mutex
	var events []string
	record := func(e string) {
		mu.Lock()
		events = append(events, e)
		mu.Unlock()
	}

	done := make(chan struct{})
	listener := &FuncMessageListener{
		Consume: func(mv *MessageView) ConsumerResult {
			record("consume:" + mv.GetMessageId())
			return SUCCESS
		},
	}

	_, dpq, manager, service, pool := newFifoTestHarness(t, false, false, 3, 20*time.Millisecond, listener)
	defer pool.Shutdown()
	defer dpq.drop()

	var m1AckCalls atomic.Int32
	manager.EXPECT().AckMessage(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		DoAndReturn(func(_ context.Context, _ *v2.Endpoints, req *v2.AckMessageRequest, _ time.Duration) (*v2.AckMessageResponse, error) {
			id := req.GetEntries()[0].GetMessageId()
			if id == "m1" && m1AckCalls.Add(1) == 1 {
				record("ack:m1:err")
				return nil, errors.New("transient ack error")
			}
			record("ack:" + id + ":ok")
			if id == "m2" {
				close(done)
			}
			return &v2.AckMessageResponse{Status: &v2.Status{Code: v2.Code_OK}}, nil
		}).Times(3)

	mvs := []*MessageView{fifoMessageView("m1", ""), fifoMessageView("m2", "")}
	dpq.cacheMessages(mvs)
	service.consume(dpq, mvs)

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for m2 ack")
	}

	want := []string{"consume:m1", "ack:m1:err", "ack:m1:ok", "consume:m2", "ack:m2:ok"}
	mu.Lock()
	got := append([]string(nil), events...)
	mu.Unlock()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("FIFO ordering violated during async ACK retry: got %v, want %v", got, want)
	}
}

// When message 1 exhausts all retry attempts and its DLQ forward fails on the
// first RPC and retries asynchronously, message 2 must wait until DLQ forward finishes.
func TestFifoConsumeServiceWaitsForAsyncDlqRetryBeforeNextMessage(t *testing.T) {
	var mu sync.Mutex
	var events []string
	record := func(e string) {
		mu.Lock()
		events = append(events, e)
		mu.Unlock()
	}

	done := make(chan struct{})
	listener := &FuncMessageListener{
		Consume: func(mv *MessageView) ConsumerResult {
			if mv.GetMessageId() == "m1" {
				record("consume:m1:fail")
				return FAILURE
			}
			record("consume:m2:ok")
			return SUCCESS
		},
	}

	_, dpq, manager, service, pool := newFifoTestHarness(t, false, false, 1, 20*time.Millisecond, listener)
	defer pool.Shutdown()
	defer dpq.drop()

	var dlqCalls atomic.Int32
	manager.EXPECT().ForwardMessageToDeadLetterQueue(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		DoAndReturn(func(_ context.Context, _ *v2.Endpoints, _ *v2.ForwardMessageToDeadLetterQueueRequest, _ time.Duration) (*v2.ForwardMessageToDeadLetterQueueResponse, error) {
			if dlqCalls.Add(1) == 1 {
				record("dlq:m1:err")
				return nil, errors.New("transient dlq error")
			}
			record("dlq:m1:ok")
			return &v2.ForwardMessageToDeadLetterQueueResponse{Status: &v2.Status{Code: v2.Code_OK}}, nil
		}).Times(2)

	manager.EXPECT().AckMessage(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		DoAndReturn(func(_ context.Context, _ *v2.Endpoints, req *v2.AckMessageRequest, _ time.Duration) (*v2.AckMessageResponse, error) {
			record("ack:" + req.GetEntries()[0].GetMessageId() + ":ok")
			close(done)
			return &v2.AckMessageResponse{Status: &v2.Status{Code: v2.Code_OK}}, nil
		}).Times(1)

	mvs := []*MessageView{fifoMessageView("m1", ""), fifoMessageView("m2", "")}
	dpq.cacheMessages(mvs)
	service.consume(dpq, mvs)

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for m2 ack")
	}

	want := []string{"consume:m1:fail", "dlq:m1:err", "dlq:m1:ok", "consume:m2:ok", "ack:m2:ok"}
	mu.Lock()
	got := append([]string(nil), events...)
	mu.Unlock()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("FIFO ordering violated during async DLQ retry: got %v, want %v", got, want)
	}
}
