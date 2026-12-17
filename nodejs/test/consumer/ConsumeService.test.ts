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
import { ConsumeResult } from '../../src/consumer/ConsumeResult';
import { ConsumeService } from '../../src/consumer/ConsumeService';
import { LitePushConsumerImpl } from '../../src/consumer/LitePushConsumerImpl';
import { PushConsumer } from '../../src/consumer/PushConsumer';
import { createSilentLogger, deferred } from '../support/fakes';
import { buildMessageView, createProcessQueueHarness, flushPromises, useFakeTimers } from './processQueueHarness';

class TestConsumeService extends ConsumeService {
  consume(): void {
    // The tests drive consumeMessage directly.
  }
}

function createService(listener: sinon.SinonStub, consumptionThreadCount?: number) {
  return new TestConsumeService('client-a', { consume: listener }, undefined, 'group-a', consumptionThreadCount);
}

describe('ConsumeService execution gate', () => {
  afterEach(() => sinon.restore());

  it('runs at most 20 business callbacks concurrently by default', async () => {
    const pending: Array<ReturnType<typeof deferred<ConsumeResult>>> = [];
    const listener = sinon.stub().callsFake(() => {
      const result = deferred<ConsumeResult>();
      pending.push(result);
      return result.promise;
    });
    const service = createService(listener);
    const tasks = Array.from({ length: 21 }, (_, index) =>
      service.consumeMessage(buildMessageView({ messageId: `m-${index}` })));

    await flushPromises();
    sinon.assert.callCount(listener, 20);

    pending[0].resolve(ConsumeResult.SUCCESS);
    await flushPromises();
    await flushPromises();
    sinon.assert.callCount(listener, 21);

    pending.slice(1).forEach(result => result.resolve(ConsumeResult.SUCCESS));
    await Promise.all(tasks);
  });

  it('queues callbacks beyond the configured limit', async () => {
    const pending: Array<ReturnType<typeof deferred<ConsumeResult>>> = [];
    const listener = sinon.stub().callsFake(() => {
      const result = deferred<ConsumeResult>();
      pending.push(result);
      return result.promise;
    });
    const service = createService(listener, 2);
    const tasks = [ 'a', 'b', 'c' ].map(messageId => service.consumeMessage(buildMessageView({ messageId })));

    await flushPromises();
    sinon.assert.calledTwice(listener);

    pending[0].resolve(ConsumeResult.SUCCESS);
    await flushPromises();
    await flushPromises();
    sinon.assert.calledThrice(listener);

    pending.slice(1).forEach(result => result.resolve(ConsumeResult.SUCCESS));
    await Promise.all(tasks);
  });

  it('does not hold a permit while a local retry is delayed', async () => {
    const clock = useFakeTimers();
    try {
      const listener = sinon.stub().resolves(ConsumeResult.SUCCESS);
      const service = createService(listener, 1);
      const delayed = service.consumeMessage(buildMessageView({ messageId: 'delayed' }), 1000);
      const immediate = service.consumeMessage(buildMessageView({ messageId: 'immediate' }));

      await flushPromises();
      sinon.assert.calledOnce(listener);
      sinon.assert.calledWith(listener, sinon.match({ messageId: 'immediate' }));

      await clock.tickAsync(1000);
      sinon.assert.calledTwice(listener);
      await Promise.all([ delayed, immediate ]);
    } finally {
      clock.restore();
    }
  });

  it('settles a queued callback with FAILURE on abort without calling the listener', async () => {
    const running = deferred<ConsumeResult>();
    const listener = sinon.stub();
    listener.onFirstCall().returns(running.promise);
    const service = createService(listener, 1);
    const first = service.consumeMessage(buildMessageView({ messageId: 'a' }));
    const queued = service.consumeMessage(buildMessageView({ messageId: 'b' }));

    await flushPromises();
    sinon.assert.calledOnce(listener);

    service.abort();
    assert.strictEqual(await queued, ConsumeResult.FAILURE);
    sinon.assert.calledOnce(listener);

    running.resolve(ConsumeResult.SUCCESS);
    assert.strictEqual(await first, ConsumeResult.SUCCESS);
    sinon.assert.calledOnce(listener);
  });

  it('leaves a queued message for server redelivery instead of settling it after abort', async () => {
    // No retry policy, so a settled FAILURE would forward the message to the dead letter queue.
    const h = createProcessQueueHarness({ maxAttempts: 1 });
    const running = deferred<ConsumeResult>();
    const listener = sinon.stub();
    listener.onFirstCall().returns(running.promise);
    const service = createService(listener, 1);
    h.setConsumeService(service);
    const first = buildMessageView({ messageId: 'a' });
    const queued = buildMessageView({ messageId: 'b' });
    h.pq.cacheMessages([ first, queued ]);

    const firstResult = service.consumeMessage(first);
    const queuedResult = service.consumeMessage(queued);
    await flushPromises();
    sinon.assert.calledOnce(listener);

    service.abort();
    await h.pq.eraseFifoMessage(queued, await queuedResult);

    sinon.assert.notCalled(h.consumer.ackMessageViaRpc);
    sinon.assert.notCalled(h.consumer.changeInvisibleDurationViaRpc);
    sinon.assert.notCalled(h.consumer.forwardMessageToDeadLetterQueueViaRpc);
    // Only the queued message left the cache; the running one is still cached.
    assert.strictEqual(h.pq.cachedMessagesCount(), 1);

    running.resolve(ConsumeResult.SUCCESS);
    await firstResult;
  });

  it('leaves a delayed local retry for server redelivery instead of settling it after abort', async () => {
    // No retry policy, so a settled FAILURE would forward the message to the dead letter queue.
    const h = createProcessQueueHarness({ maxAttempts: 1 });
    const listener = sinon.stub().resolves(ConsumeResult.SUCCESS);
    const service = createService(listener, 1);
    h.setConsumeService(service);
    const message = buildMessageView({ messageId: 'retry' });
    h.pq.cacheMessages([ message ]);

    const result = service.consumeMessage(message, 1000);
    service.abort();
    await h.pq.eraseFifoMessage(message, await result);

    sinon.assert.notCalled(listener);
    sinon.assert.notCalled(h.consumer.ackMessageViaRpc);
    sinon.assert.notCalled(h.consumer.changeInvisibleDurationViaRpc);
    sinon.assert.notCalled(h.consumer.forwardMessageToDeadLetterQueueViaRpc);
    assert.strictEqual(h.pq.cachedMessagesCount(), 0);
  });
});

describe('consumer cache threshold defaults', () => {
  afterEach(() => sinon.restore());

  const options = {
    endpoints: '127.0.0.1:8081',
    namespace: '',
    consumerGroup: 'group-a',
    subscriptions: new Map([[ 'topic-a', '*' ]]),
    messageListener: { consume: async () => ConsumeResult.SUCCESS },
    logger: createSilentLogger(),
  };

  it('defaults a push consumer to 4096 cached messages per queue', async () => {
    const consumer = new PushConsumer(options);
    sinon.stub(consumer, 'getQueueSize').returns(1);
    try {
      assert.strictEqual(consumer.cacheMessageCountThresholdPerQueue(), 4096);
    } finally {
      await consumer.shutdown();
    }
  });

  it('defaults a lite push consumer to 1024 cached messages per queue', async () => {
    const consumer = new LitePushConsumerImpl({ ...options, bindTopic: 'topic-a' });
    sinon.stub(consumer, 'getQueueSize').returns(1);
    try {
      assert.strictEqual(consumer.cacheMessageCountThresholdPerQueue(), 1024);
    } finally {
      await consumer.shutdown();
    }
  });
});

describe('PushConsumer consumptionThreadCount option', () => {
  afterEach(() => sinon.restore());

  const options = {
    endpoints: '127.0.0.1:8081',
    namespace: '',
    consumerGroup: 'group-a',
    subscriptions: new Map([[ 'topic-a', '*' ]]),
    messageListener: { consume: async () => ConsumeResult.SUCCESS },
    logger: createSilentLogger(),
  };

  async function withConsumer(extra: Record<string, unknown>, check: (consumer: PushConsumer) => void) {
    const consumer = new PushConsumer({ ...options, ...extra });
    try {
      check(consumer);
    } finally {
      await consumer.shutdown();
    }
  }

  it('defaults the execution gate to 20', async () => {
    await withConsumer({}, consumer => {
      assert.strictEqual(consumer.getPushConsumerSettings().getConsumptionThreadCount(), 20);
    });
  });

  it('sizes the execution gate from consumptionThreadCount', async () => {
    await withConsumer({ consumptionThreadCount: 64 }, consumer => {
      assert.strictEqual(consumer.getPushConsumerSettings().getConsumptionThreadCount(), 64);
    });
  });

  it('still accepts the deprecated consumeConcurrentlyMax alias', async () => {
    await withConsumer({ consumeConcurrentlyMax: 8 }, consumer => {
      assert.strictEqual(consumer.getPushConsumerSettings().getConsumptionThreadCount(), 8);
    });
  });

  it('rejects setting both consumptionThreadCount and consumeConcurrentlyMax', () => {
    assert.throws(() => new PushConsumer({ ...options, consumptionThreadCount: 8, consumeConcurrentlyMax: 8 }),
      /mutually exclusive/);
  });

  it('rejects a consumptionThreadCount that is not a positive integer', () => {
    for (const invalid of [ 0, -1, 1.5, Number.NaN ]) {
      assert.throws(() => new PushConsumer({ ...options, consumptionThreadCount: invalid }),
        /consumptionThreadCount should be a positive integer/);
    }
  });
});
