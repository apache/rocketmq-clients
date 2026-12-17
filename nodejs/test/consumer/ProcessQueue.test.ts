/**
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

import * as assert from 'node:assert';
import * as sinon from 'sinon';
import { ProcessQueue } from '../../src/consumer/ProcessQueue';
import { FifoConsumeService } from '../../src/consumer/FifoConsumeService';
import { FilterExpression } from '../../src/consumer/FilterExpression';
import { ConsumeResult, ConsumeResultSuspend } from '../../src/consumer/ConsumeResult';
import type { ConsumeService } from '../../src/consumer/ConsumeService';
import { TooManyRequestsException } from '../../src/exception';
import { Code } from '../../proto/apache/rocketmq/v2/definition_pb';
import { setRequestId } from '../../src/util/rpcContext';
import { ForwardMessageToDeadLetterQueueResponse } from '../../proto/apache/rocketmq/v2/service_pb';
import { deferred } from '../support/fakes';
import { buildRoute } from '../support/protobuf';
import {
  ackResponse,
  buildMessageView,
  changeInvisibleDurationResponse,
  createProcessQueueHarness,
  flushPromises,
  useFakeTimers,
} from './processQueueHarness';

describe('ProcessQueue cache', () => {
  afterEach(() => sinon.restore());

  it('caches every received message', () => {
    const h = createProcessQueueHarness();
    const messages = [ buildMessageView({ messageId: 'a' }), buildMessageView({ messageId: 'b' }),
      buildMessageView({ messageId: 'c' }) ];

    h.pq.cacheMessages(messages);

    assert.strictEqual(h.pq.cachedMessagesCount(), 3);
    assert.strictEqual(h.pq.cachedMessageBytes(), messages.reduce((bytes, message) => bytes + message.body.length, 0));
  });

  it('evicts exactly the settled message from a large cache', async () => {
    const h = createProcessQueueHarness();
    const messages = Array.from({ length: 1000 }, (_, index) => buildMessageView({ messageId: `m-${index}` }));
    h.pq.cacheMessages(messages);
    const cachedBytes = h.pq.cachedMessageBytes();

    h.pq.eraseMessage(messages[500], ConsumeResult.SUCCESS);
    await flushPromises();

    assert.strictEqual(h.pq.cachedMessagesCount(), 999);
    assert.strictEqual(h.pq.cachedMessageBytes(), cachedBytes - messages[500].body.length);
  });

  it('ignores an eviction for a message that is not cached', async () => {
    const h = createProcessQueueHarness();
    const cached = buildMessageView({ messageId: 'a' });
    h.pq.cacheMessages([ cached ]);
    const cachedBytes = h.pq.cachedMessageBytes();

    h.pq.discardMessage(buildMessageView({ messageId: 'unknown' }));
    await flushPromises();

    assert.strictEqual(h.pq.cachedMessagesCount(), 1);
    assert.strictEqual(h.pq.cachedMessageBytes(), cachedBytes);
  });
});

describe('ProcessQueue receive loop', () => {
  let clock: sinon.SinonFakeTimers;
  const never = () => new Promise<never>(() => undefined);

  beforeEach(() => {
    clock = useFakeTimers();
  });

  afterEach(() => {
    clock.restore();
    sinon.restore();
  });

  it('caches received messages, hands them to the consume service and receives again', async () => {
    const h = createProcessQueueHarness();
    const consume = sinon.stub();
    h.setConsumeService({ consume } as unknown as ConsumeService);
    const message = buildMessageView();
    h.consumer.receiveMessage.onFirstCall().resolves([ message ]);
    h.consumer.receiveMessage.returns(never());

    h.pq.fetchMessageImmediately();
    await flushPromises();

    assert.strictEqual(h.pq.cachedMessagesCount(), 1);
    assert.strictEqual(h.pq.cachedMessageBytes(), message.body.length);
    sinon.assert.calledOnceWithExactly(consume, h.pq, [ message ]);
    sinon.assert.calledTwice(h.consumer.receiveMessage);
  });

  it('关闭边界回归：abort 后的接收成功不再缓存或消费', async () => {
    const h = createProcessQueueHarness();
    const consume = sinon.stub();
    h.setConsumeService({ consume } as unknown as ConsumeService);
    const held = deferred<ReturnType<typeof buildMessageView>[]>();
    h.consumer.receiveMessage.returns(held.promise);
    h.pq.fetchMessageImmediately();
    h.pq.abort();
    held.resolve([ buildMessageView() ]);
    await flushPromises();

    sinon.assert.notCalled(consume);
    assert.strictEqual(h.pq.cachedMessagesCount(), 0);
    assert.strictEqual(h.pq.isDrained(), true);
    assert.strictEqual(clock.countTimers(), 0);
  });

  it('drop 时的在途接收和缓存全部结算后才标记为 drained', async () => {
    const h = createProcessQueueHarness();
    const consume = sinon.stub();
    h.setConsumeService({ consume } as unknown as ConsumeService);
    const held = deferred<ReturnType<typeof buildMessageView>[]>();
    h.consumer.receiveMessage.returns(held.promise);
    h.pq.fetchMessageImmediately();
    h.pq.drop();
    assert.strictEqual(h.pq.isDrained(), false);
    const message = buildMessageView();
    held.resolve([ message ]);
    await flushPromises();
    assert.strictEqual(h.pq.isDrained(), false);
    sinon.assert.calledOnce(consume);
    h.pq.eraseMessage(message, ConsumeResult.SUCCESS);
    await flushPromises();
    assert.strictEqual(h.pq.isDrained(), true);
  });

  it('bounds the batch size by the remaining cache and the receive batch size', async () => {
    const h = createProcessQueueHarness({ cacheMessageCount: 4, receiveBatchSize: 3 });
    h.consumer.receiveMessage.returns(never());
    h.pq.cacheMessages([ buildMessageView() ]);

    h.pq.receiveMessage();

    assert.strictEqual(h.consumer.wrapPushReceiveMessageRequest.firstCall.args[0], 3);
  });

  it('keeps the batch size at the receive batch size when the cache has more room', async () => {
    const h = createProcessQueueHarness({ cacheMessageCount: 1024, receiveBatchSize: 8 });
    h.consumer.receiveMessage.returns(never());

    h.pq.receiveMessage();

    assert.strictEqual(h.consumer.wrapPushReceiveMessageRequest.firstCall.args[0], 8);
  });

  [
    { name: 'message count', options: { cacheMessageCount: 1 } },
    { name: 'message bytes', options: { cacheMessageBytes: 1 } },
  ].forEach(({ name, options }) => {
    it(`backs off while the cache is full by ${name} and fetches again once a message is settled`, async () => {
      const h = createProcessQueueHarness(options);
      h.consumer.receiveMessage.returns(never());
      const message = buildMessageView();
      h.pq.cacheMessages([ message ]);

      h.pq.receiveMessage();
      await clock.tickAsync(2000);
      sinon.assert.notCalled(h.consumer.receiveMessage);

      h.pq.discardMessage(message);
      await flushPromises();
      // The settled message frees cache space, so the fetch no longer waits out the fallback timer.
      sinon.assert.calledOnce(h.consumer.receiveMessage);
    });
  });

  it('does not fetch again while a receive is in flight', async () => {
    const h = createProcessQueueHarness({ cacheMessageCount: 1 });
    h.consumer.receiveMessage.returns(never());
    const message = buildMessageView();
    h.pq.cacheMessages([ message ]);

    // The cache is full, so this only schedules the cache-full fallback.
    h.pq.receiveMessage();
    // A receive is in flight, so settling a message must not supersede the fallback and fetch again.
    h.pq.fetchMessageImmediately();
    h.pq.discardMessage(message);
    await flushPromises();

    sinon.assert.calledOnce(h.consumer.receiveMessage);
  });

  it('keeps the backoff of a failed receive when a message is settled', async () => {
    const h = createProcessQueueHarness();
    h.consumer.receiveMessage.onFirstCall().rejects(new Error('network'));
    h.consumer.receiveMessage.returns(never());
    const message = buildMessageView();
    h.pq.cacheMessages([ message ]);

    h.pq.fetchMessageImmediately();
    await flushPromises();
    const attemptId = h.consumer.wrapPushReceiveMessageRequest.firstCall.args[4];
    h.pq.discardMessage(message);
    await flushPromises();
    sinon.assert.calledOnce(h.consumer.receiveMessage);

    await clock.tickAsync(1000);
    sinon.assert.calledTwice(h.consumer.receiveMessage);
    // The backoff carries the attempt of the failed receive over to the next one.
    assert.strictEqual(h.consumer.wrapPushReceiveMessageRequest.secondCall.args[4], attemptId);
  });

  it('does not fetch while a failed receive backoff is still scheduled', async () => {
    const h = createProcessQueueHarness({ cacheMessageCount: 1 });
    h.consumer.receiveMessage.onFirstCall().rejects(new Error('network'));
    h.consumer.receiveMessage.returns(never());
    const message = buildMessageView();
    h.pq.cacheMessages([ message ]);

    // The cache is full, so this only schedules the fallback.
    h.pq.receiveMessage();
    // A receive already in flight fails and schedules its own backoff; neither schedule replaces the other.
    h.pq.fetchMessageImmediately();
    await flushPromises();
    sinon.assert.calledOnce(h.consumer.receiveMessage);

    h.pq.discardMessage(message);
    await flushPromises();
    // Fetching now would start a second receive loop on this queue, so the eviction supersedes nothing.
    sinon.assert.calledOnce(h.consumer.receiveMessage);
  });

  [
    { name: 'flow control', error: new TooManyRequestsException(Code.TOO_MANY_REQUESTS, 'throttled'), delay: 20 },
    { name: 'failure', error: new Error('network'), delay: 1000 },
  ].forEach(({ name, error, delay }) => {
    it(`retries a failed receive after the ${name} backoff`, async () => {
      const h = createProcessQueueHarness();
      h.consumer.receiveMessage.onFirstCall().rejects(error);
      h.consumer.receiveMessage.returns(never());

      h.pq.fetchMessageImmediately();
      await flushPromises();
      await clock.tickAsync(delay - 1);
      sinon.assert.calledOnce(h.consumer.receiveMessage);
      await clock.tickAsync(1);
      sinon.assert.calledTwice(h.consumer.receiveMessage);
    });
  });

  it('reuses the attemptId after a failure and generates a new one after a success', async () => {
    const h = createProcessQueueHarness();
    h.consumer.receiveMessage.onFirstCall().rejects(new Error('network'));
    h.consumer.receiveMessage.onSecondCall().resolves([]);
    h.consumer.receiveMessage.returns(never());

    h.pq.fetchMessageImmediately();
    await flushPromises();
    await clock.tickAsync(1000);
    await flushPromises();

    const attemptIds = h.consumer.wrapPushReceiveMessageRequest.getCalls().map(call => call.args[4]);
    assert.strictEqual(attemptIds.length, 3);
    assert.ok(attemptIds[0]);
    assert.strictEqual(attemptIds[1], attemptIds[0]);
    assert.notStrictEqual(attemptIds[2], attemptIds[1]);
  });

  ([ 'drop', 'abort' ] as const).forEach(stop => {
    it(`schedules no retry for a receive failing after ${stop}`, async () => {
      const h = createProcessQueueHarness();
      const inflight = deferred<never>();
      h.consumer.receiveMessage.onFirstCall().returns(inflight.promise);

      h.pq.fetchMessageImmediately();
      h.pq[stop]();
      inflight.reject(new Error('network'));
      await flushPromises();

      assert.strictEqual(clock.countTimers(), 0);
      h.pq.fetchMessageImmediately();
      h.pq.receiveMessage();
      sinon.assert.calledOnce(h.consumer.receiveMessage);
    });

    it(`ignores a retry timer that fires after ${stop}`, async () => {
      const h = createProcessQueueHarness();
      h.consumer.receiveMessage.onFirstCall().rejects(new Error('network'));

      h.pq.fetchMessageImmediately();
      await flushPromises();
      h.pq[stop]();
      await clock.tickAsync(1000);

      sinon.assert.calledOnce(h.consumer.receiveMessage);
    });
  });
});

describe('ProcessQueue settlement', () => {
  let clock: sinon.SinonFakeTimers;

  beforeEach(() => {
    clock = useFakeTimers();
  });

  afterEach(() => {
    clock.restore();
    sinon.restore();
  });

  it('acks a successfully consumed message and evicts it from the cache', async () => {
    const h = createProcessQueueHarness();
    const message = buildMessageView();
    h.pq.cacheMessages([ message ]);

    h.pq.eraseMessage(message, ConsumeResult.SUCCESS);
    await flushPromises();

    sinon.assert.calledOnce(h.consumer.ackMessageViaRpc);
    sinon.assert.notCalled(h.consumer.changeInvisibleDurationViaRpc);
    sinon.assert.calledOnce(h.consumer.incrementConsumptionOkQuantity);
    assert.strictEqual(h.pq.cachedMessagesCount(), 0);
    assert.strictEqual(h.pq.cachedMessageBytes(), 0);
  });

  it('nacks a failed message with the retry policy delay', async () => {
    const h = createProcessQueueHarness({ nextAttemptDelay: 5000 });
    const message = buildMessageView({ deliveryAttempt: 2 });
    h.pq.cacheMessages([ message ]);

    h.pq.eraseMessage(message, ConsumeResult.FAILURE);
    await flushPromises();

    sinon.assert.calledOnceWithExactly(h.retryPolicy.getNextAttemptDelay, 2);
    sinon.assert.calledOnceWithExactly(h.consumer.wrapChangeInvisibleDurationRequest, message, 5000);
    sinon.assert.calledOnce(h.consumer.incrementConsumptionErrorQuantity);
    sinon.assert.notCalled(h.consumer.ackMessageViaRpc);
    assert.strictEqual(h.pq.cachedMessagesCount(), 0);
  });

  ([ 'ack', 'nack', 'DLQ' ] as const).forEach(operation => {
    it(`结算日志回归：${operation} 非 OK 状态记录 code、requestId 和 message`, async () => {
      const h = createProcessQueueHarness();
      const response = setRequestId(ackResponse(Code.INTERNAL_SERVER_ERROR), 'settle-request');
      response.getStatus()!.setMessage('remote failure');
      const rpc = operation === 'ack' ? h.consumer.ackMessageViaRpc
        : operation === 'nack' ? h.consumer.changeInvisibleDurationViaRpc : h.consumer.forwardMessageToDeadLetterQueueViaRpc;
      rpc.onFirstCall().resolves(response);
      const message = buildMessageView();
      h.pq.cacheMessages([ message ]);
      if (operation === 'DLQ') h.pq.discardFifoMessage(message);
      else h.pq.eraseMessage(message, operation === 'ack' ? ConsumeResult.SUCCESS : ConsumeResult.FAILURE);
      await flushPromises();
      const logged = h.logger.error.getCalls().map(call => call.args);
      await clock.tickAsync(1000);

      assert.strictEqual(logged.length, 1);
      assert.strictEqual(logged[0][4], Code.INTERNAL_SERVER_ERROR);
      assert.strictEqual(logged[0][5], 'settle-request');
      assert.strictEqual(logged[0][6], 'remote failure');
      sinon.assert.calledTwice(rpc);
      assert.strictEqual(h.pq.cachedMessagesCount(), 0);
    });

    it(`关闭边界回归：abort 后 ${operation} 不发首轮 RPC 并释放缓存`, async () => {
      const h = createProcessQueueHarness();
      const message = buildMessageView();
      h.pq.cacheMessages([ message ]);
      h.pq.abort();
      if (operation === 'DLQ') h.pq.discardFifoMessage(message);
      else h.pq.eraseMessage(message, operation === 'ack' ? ConsumeResult.SUCCESS : ConsumeResult.FAILURE);
      await flushPromises();

      sinon.assert.notCalled(h.consumer.ackMessageViaRpc);
      sinon.assert.notCalled(h.consumer.changeInvisibleDurationViaRpc);
      sinon.assert.notCalled(h.consumer.forwardMessageToDeadLetterQueueViaRpc);
      assert.strictEqual(h.pq.cachedMessagesCount(), 0);
      assert.strictEqual(clock.countTimers(), 0);
    });
  });

  it('retries a failed ack at a fixed interval until it succeeds', async () => {
    const h = createProcessQueueHarness();
    h.consumer.ackMessageViaRpc.onFirstCall().rejects(new Error('network'));
    h.consumer.ackMessageViaRpc.onSecondCall().resolves(ackResponse(Code.INTERNAL_SERVER_ERROR));
    const message = buildMessageView();
    h.pq.cacheMessages([ message ]);

    h.pq.eraseMessage(message, ConsumeResult.SUCCESS);
    await flushPromises();
    sinon.assert.calledOnce(h.consumer.ackMessageViaRpc);
    await clock.tickAsync(1000);
    sinon.assert.calledTwice(h.consumer.ackMessageViaRpc);
    assert.strictEqual(h.pq.cachedMessagesCount(), 1);
    await clock.tickAsync(1000);
    await flushPromises();

    sinon.assert.calledThrice(h.consumer.ackMessageViaRpc);
    assert.strictEqual(h.pq.cachedMessagesCount(), 0);
  });

  it('retries a failed nack until it succeeds', async () => {
    const h = createProcessQueueHarness();
    h.consumer.changeInvisibleDurationViaRpc.onFirstCall()
      .resolves(changeInvisibleDurationResponse(Code.INTERNAL_SERVER_ERROR));
    const message = buildMessageView();
    h.pq.cacheMessages([ message ]);

    h.pq.eraseMessage(message, ConsumeResult.FAILURE);
    await flushPromises();
    assert.strictEqual(h.pq.cachedMessagesCount(), 1);
    await clock.tickAsync(1000);
    await flushPromises();

    sinon.assert.calledTwice(h.consumer.changeInvisibleDurationViaRpc);
    assert.strictEqual(h.pq.cachedMessagesCount(), 0);
  });

  it('gives up the ack on INVALID_RECEIPT_HANDLE', async () => {
    const h = createProcessQueueHarness();
    h.consumer.ackMessageViaRpc.resolves(ackResponse(Code.INVALID_RECEIPT_HANDLE));
    const message = buildMessageView();
    h.pq.cacheMessages([ message ]);

    h.pq.eraseMessage(message, ConsumeResult.SUCCESS);
    await flushPromises();
    await clock.tickAsync(5000);

    sinon.assert.calledOnce(h.consumer.ackMessageViaRpc);
    assert.strictEqual(h.pq.cachedMessagesCount(), 0);
  });

  it('retries forwarding to DLQ when the response has no status, as Java does', async () => {
    const h = createProcessQueueHarness();
    h.consumer.forwardMessageToDeadLetterQueueViaRpc.onFirstCall().resolves(new ForwardMessageToDeadLetterQueueResponse());
    const message = buildMessageView();
    h.pq.cacheMessages([ message ]);

    h.pq.discardFifoMessage(message);
    await flushPromises();
    sinon.assert.calledOnce(h.consumer.forwardMessageToDeadLetterQueueViaRpc);
    assert.strictEqual(h.pq.cachedMessagesCount(), 1);
    await clock.tickAsync(1000);

    sinon.assert.calledTwice(h.consumer.forwardMessageToDeadLetterQueueViaRpc);
    assert.strictEqual(h.pq.cachedMessagesCount(), 0);
  });

  it('evicts a message only once when it is settled twice', async () => {
    const h = createProcessQueueHarness();
    const message = buildMessageView();
    h.pq.cacheMessages([ message ]);

    h.pq.eraseMessage(message, ConsumeResult.SUCCESS);
    h.pq.discardMessage(message);
    h.pq.discardFifoMessage(message);
    await flushPromises();

    assert.strictEqual(h.pq.cachedMessagesCount(), 0);
    assert.strictEqual(h.pq.cachedMessageBytes(), 0);
  });
});

describe('ProcessQueue shutdown phases', () => {
  let clock: sinon.SinonFakeTimers;

  beforeEach(() => {
    clock = useFakeTimers();
  });

  afterEach(() => {
    clock.restore();
    sinon.restore();
  });

  it('停止派发后仍结算已缓存的消息', async () => {
    const h = createProcessQueueHarness();
    const message = buildMessageView();
    h.pq.cacheMessages([ message ]);

    h.pq.stopDispatch();
    h.pq.eraseMessage(message, ConsumeResult.SUCCESS);
    await flushPromises();

    sinon.assert.calledOnce(h.consumer.ackMessageViaRpc);
    assert.strictEqual(h.pq.cachedMessagesCount(), 0);
  });

  it('停止结算后不再发首轮 RPC 并释放缓存', async () => {
    const h = createProcessQueueHarness();
    const message = buildMessageView();
    h.pq.cacheMessages([ message ]);

    h.pq.stopSettlement();
    h.pq.eraseMessage(message, ConsumeResult.SUCCESS);
    await flushPromises();

    sinon.assert.notCalled(h.consumer.ackMessageViaRpc);
    assert.strictEqual(h.pq.cachedMessagesCount(), 0);
    assert.strictEqual(clock.countTimers(), 0);
  });

  it('停止派发后仍有本地重试次数的失败结果交给服务端重投', async () => {
    const h = createProcessQueueHarness();
    const message = buildMessageView();
    h.pq.cacheMessages([ message ]);
    const consumeMessage = sinon.stub().resolves(ConsumeResult.SUCCESS);
    h.setConsumeService({ consumeMessage } as unknown as ConsumeService);

    h.pq.stopDispatch();
    await h.pq.eraseFifoMessage(message, ConsumeResult.FAILURE);

    sinon.assert.notCalled(consumeMessage);
    sinon.assert.notCalled(h.consumer.forwardMessageToDeadLetterQueueViaRpc);
    assert.strictEqual(h.pq.cachedMessagesCount(), 0);
  });

  it('停止派发后重试已耗尽的失败结果仍投死信', async () => {
    const h = createProcessQueueHarness({ maxAttempts: 1 });
    const message = buildMessageView();
    h.pq.cacheMessages([ message ]);
    const consumeMessage = sinon.stub().resolves(ConsumeResult.SUCCESS);
    h.setConsumeService({ consumeMessage } as unknown as ConsumeService);

    h.pq.stopDispatch();
    await h.pq.eraseFifoMessage(message, ConsumeResult.FAILURE);

    sinon.assert.notCalled(consumeMessage);
    sinon.assert.calledOnce(h.consumer.forwardMessageToDeadLetterQueueViaRpc);
    assert.strictEqual(h.pq.cachedMessagesCount(), 0);
  });

  it('本地重试等待期间停止派发则交给服务端重投', async () => {
    const h = createProcessQueueHarness();
    const message = buildMessageView();
    h.pq.cacheMessages([ message ]);
    const redelivery = deferred<ConsumeResult>();
    h.setConsumeService({ consumeMessage: sinon.stub().returns(redelivery.promise) } as unknown as ConsumeService);

    const settling = h.pq.eraseFifoMessage(message, ConsumeResult.FAILURE);
    await flushPromises();
    h.pq.stopDispatch();
    // The retry result arrives after dispatch stopped, so no further retry starts and the message is
    // left for server redelivery.
    redelivery.resolve(ConsumeResult.FAILURE);
    await settling;

    sinon.assert.notCalled(h.consumer.ackMessageViaRpc);
    sinon.assert.notCalled(h.consumer.forwardMessageToDeadLetterQueueViaRpc);
    assert.strictEqual(h.pq.cachedMessagesCount(), 0);
  });

  it('本地重试已完成的结果在停止派发后仍正常结算', async () => {
    const h = createProcessQueueHarness();
    const message = buildMessageView();
    h.pq.cacheMessages([ message ]);
    const redelivery = deferred<ConsumeResult>();
    h.setConsumeService({ consumeMessage: sinon.stub().returns(redelivery.promise) } as unknown as ConsumeService);

    const settling = h.pq.eraseFifoMessage(message, ConsumeResult.FAILURE);
    await flushPromises();
    // The retry callback already ran before dispatch stopped, so its result must still be settled.
    h.pq.stopDispatch();
    redelivery.resolve(ConsumeResult.SUCCESS);
    await settling;

    sinon.assert.calledOnce(h.consumer.ackMessageViaRpc);
    assert.strictEqual(h.pq.cachedMessagesCount(), 0);
  });

  it('停止派发后的 suspend 结果仍改不可见时长', async () => {
    const h = createProcessQueueHarness({ liteConsumer: true });
    const message = buildMessageView({ liteTopic: 'lite-a' });
    h.pq.cacheMessages([ message ]);

    h.pq.stopDispatch();
    await h.pq.eraseFifoMessage(message, ConsumeResultSuspend.of(1000));

    sinon.assert.calledOnceWithExactly(h.consumer.wrapChangeInvisibleDurationRequest, message, 1000);
    assert.strictEqual(h.pq.cachedMessagesCount(), 0);
  });

  it('consume service abort 后 FIFO 批次中未开始的消息不再执行业务回调', async () => {
    const h = createProcessQueueHarness({ maxAttempts: 1 });
    const first = buildMessageView({ messageId: 'message-1' });
    const second = buildMessageView({ messageId: 'message-2' });
    h.pq.cacheMessages([ first, second ]);

    const pending = deferred<ConsumeResult>();
    const listener = sinon.stub().returns(pending.promise);
    const service = new FifoConsumeService('client-a', { consume: listener }, false, undefined, 'group-a', h.logger);
    h.setConsumeService(service);

    service.consume(h.pq, [ first, second ]);
    await flushPromises();
    sinon.assert.calledOnceWithExactly(listener, first);

    service.abort();
    pending.resolve(ConsumeResult.SUCCESS);
    await flushPromises();
    await flushPromises();

    // The second message never reaches the business callback and stays cached for server redelivery.
    sinon.assert.calledOnce(listener);
    sinon.assert.calledOnce(h.consumer.ackMessageViaRpc);
    sinon.assert.notCalled(h.consumer.forwardMessageToDeadLetterQueueViaRpc);
    assert.strictEqual(h.pq.cachedMessagesCount(), 1);
  });

  it('abort 同时停止派发与结算', async () => {
    const h = createProcessQueueHarness();
    const failed = buildMessageView({ messageId: 'message-1' });
    const succeeded = buildMessageView({ messageId: 'message-2' });
    h.pq.cacheMessages([ failed, succeeded ]);
    const consumeMessage = sinon.stub().resolves(ConsumeResult.SUCCESS);
    h.setConsumeService({ consumeMessage } as unknown as ConsumeService);

    h.pq.abort();
    h.pq.fetchMessageImmediately();
    h.pq.eraseMessage(succeeded, ConsumeResult.SUCCESS);
    await h.pq.eraseFifoMessage(failed, ConsumeResult.FAILURE);
    await flushPromises();

    sinon.assert.notCalled(h.consumer.receiveMessage);
    sinon.assert.notCalled(consumeMessage);
    sinon.assert.notCalled(h.consumer.ackMessageViaRpc);
    sinon.assert.notCalled(h.consumer.forwardMessageToDeadLetterQueueViaRpc);
    assert.strictEqual(h.pq.cachedMessagesCount(), 0);
  });
});

describe('ProcessQueue consumer context', () => {
  afterEach(() => sinon.restore());

  it('converts a suspend result to FAILURE for a non-lite consumer', async () => {
    const h = createProcessQueueHarness({ nextAttemptDelay: 5000 });
    const message = buildMessageView();
    h.pq.cacheMessages([ message ]);

    h.pq.eraseMessage(message, ConsumeResultSuspend.of(1000));
    await flushPromises();

    sinon.assert.calledWithMatch(h.logger.warn, /Only LitePushConsumer support ConsumeResultSuspend/);
    sinon.assert.calledOnceWithExactly(h.consumer.wrapChangeInvisibleDurationRequest, message, 5000);
    sinon.assert.calledOnce(h.consumer.incrementConsumptionErrorQuantity);
  });

  it('suspends a lite message for the requested time', async () => {
    const h = createProcessQueueHarness({ liteConsumer: true, nextAttemptDelay: 5000 });
    const message = buildMessageView({ liteTopic: 'lite-a' });
    h.pq.cacheMessages([ message ]);

    await h.pq.eraseFifoMessage(message, ConsumeResultSuspend.of(1000));

    sinon.assert.notCalled(h.logger.warn);
    sinon.assert.calledOnceWithExactly(h.consumer.wrapChangeInvisibleDurationRequest, message, 1000);
    assert.strictEqual(h.pq.cachedMessagesCount(), 0);
  });

  it('keeps reading the logger and lite flag from the consumer for three-argument construction', async () => {
    const h = createProcessQueueHarness();
    const legacyConsumer = { ...h.consumer, logger: h.logger, clientId: 'client-legacy', isLiteConsumer: () => true };
    const pq = new ProcessQueue(legacyConsumer as any, buildRoute().messageQueues[0], new FilterExpression('*'));
    const message = buildMessageView({ liteTopic: 'lite-a' });
    pq.cacheMessages([ message ]);

    await pq.eraseFifoMessage(message, ConsumeResultSuspend.of(1000));

    sinon.assert.calledWithMatch(h.logger.info, /Suspend consumption/);
    sinon.assert.calledOnceWithExactly(h.consumer.wrapChangeInvisibleDurationRequest, message, 1000);
  });

  it('redelivers a FIFO message locally with a logger that has no debug method', async () => {
    const h = createProcessQueueHarness();
    const consumeMessage = sinon.stub().resolves(ConsumeResult.SUCCESS);
    h.setConsumeService({ consumeMessage } as unknown as ConsumeService);
    // debug is optional on ILogger, e.g. a custom logger passed to the consumer options.
    const logger = { info: sinon.stub(), warn: sinon.stub(), error: sinon.stub() };
    const pq = new ProcessQueue({ ...h.consumer, logger } as any, buildRoute().messageQueues[0],
      new FilterExpression('*'), { logger, clientId: 'client-a', liteConsumer: false });
    const message = buildMessageView();
    pq.cacheMessages([ message ]);

    await pq.eraseFifoMessage(message, ConsumeResult.FAILURE);

    sinon.assert.calledOnce(consumeMessage);
    sinon.assert.calledOnce(h.consumer.ackMessageViaRpc);
    assert.strictEqual(pq.cachedMessagesCount(), 0);
  });
});
