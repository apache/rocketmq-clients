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
	"strconv"
	"sync"
	"testing"
	"time"

	v2 "github.com/apache/rocketmq-clients/golang/v5/protocol/v2"
	"go.uber.org/zap"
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

func (pq *recordingProcessQueue) eraseFifoMessage(mv *MessageView, _ ConsumerResult) {
	pq.mu.Lock()
	pq.erasedFifo = append(pq.erasedFifo, mv.GetMessageId())
	pq.mu.Unlock()
	pq.settled <- "eraseFifo:" + mv.GetMessageId()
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
