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
import { Assignment as AssignmentPB, ClientType, Subscription } from '../../proto/apache/rocketmq/v2/definition_pb';
import {
  AckMessageResponse,
  HeartbeatResponse,
  NotifyClientTerminationResponse,
  QueryAssignmentResponse,
  QueryRouteResponse,
  ReceiveMessageResponse,
} from '../../proto/apache/rocketmq/v2/service_pb';
import { ConsumeResult } from '../../src/consumer/ConsumeResult';
import { PushConsumer } from '../../src/consumer/PushConsumer';
import { createSilentLogger, deferred, FakeTelemetryStream, installFakeRpcClientManager } from '../support/fakes';
import { buildMessagePB, buildRoute, buildSettings, buildStatus } from '../support/protobuf';
import { flushPromises, useFakeTimers } from './processQueueHarness';

const route = buildRoute({ topic: 'topic-a' });

describe('PushConsumer shutdown drain', () => {
  let clock: sinon.SinonFakeTimers;

  beforeEach(() => {
    clock = useFakeTimers();
  });

  afterEach(() => {
    clock.restore();
    sinon.restore();
  });

  it('waits for the business callback and closes without waiting for settlement retries', async () => {
    const callback = deferred<ConsumeResult>();
    const listener = sinon.stub().returns(callback.promise);
    const consumer = new PushConsumer({
      endpoints: '127.0.0.1:8081',
      namespace: '',
      consumerGroup: 'group-a',
      subscriptions: new Map([[ 'topic-a', '*' ]]),
      messageListener: { consume: listener },
      logger: createSilentLogger(),
    });
    const rpc = installFakeRpcClientManager(consumer);
    rpc.queryRoute.resolves(new QueryRouteResponse().setStatus(buildStatus())
      .setMessageQueuesList(route.messageQueues.map(mq => mq.toProtobuf())));
    rpc.telemetry.callsFake(() => new FakeTelemetryStream().asGrpcStream());
    rpc.heartbeat.resolves(new HeartbeatResponse().setStatus(buildStatus()));
    rpc.notifyClientTermination.resolves(new NotifyClientTerminationResponse().setStatus(buildStatus()));
    const assignment = new QueryAssignmentResponse().setStatus(buildStatus());
    assignment.addAssignments(new AssignmentPB().setMessageQueue(route.messageQueues[0].toProtobuf()));
    rpc.queryAssignment.resolves(assignment);
    rpc.receiveMessage.onFirstCall().resolves([
      new ReceiveMessageResponse().setMessage(buildMessagePB()),
      new ReceiveMessageResponse().setStatus(buildStatus()),
    ]);
    // Every later receive stays in flight, so shutdown has to wait out the inflight-receive bound.
    const pendingReceive = deferred<ReceiveMessageResponse[]>();
    rpc.receiveMessage.callsFake(() => pendingReceive.promise);
    rpc.ackMessage.rejects(new Error('connection unavailable'));

    const startup = consumer.startup();
    await flushPromises();
    consumer.onSettingsCommand(consumer.getEndpoints(), buildSettings({
      clientType: ClientType.PUSH_CONSUMER,
      subscription: new Subscription().setReceiveBatchSize(32),
    }));
    await startup;
    await clock.tickAsync(1000);

    const pq = consumer.processQueues()[0];
    assert.strictEqual(pq.cachedMessagesCount(), 1);

    const closing = consumer.shutdown();
    // The inflight receive times out and the business callback is still running, so closing waits.
    await clock.tickAsync(35000);
    assert.strictEqual(rpc.close.called, false);

    callback.resolve(ConsumeResult.SUCCESS);
    await clock.tickAsync(2000);
    await closing;

    // The settlement keeps failing, yet shutdown finished after the 1s buffer instead of hanging.
    sinon.assert.calledOnce(rpc.close);
    const ackCalls = rpc.ackMessage.callCount;
    await clock.tickAsync(10000);
    assert.strictEqual(rpc.ackMessage.callCount, ackCalls);
    assert.strictEqual(clock.countTimers(), 0);
  });

  it('drains a message queued for a permit before closing', async () => {
    const first = deferred<ConsumeResult>();
    const listener = sinon.stub();
    listener.onFirstCall().returns(first.promise);
    listener.onSecondCall().resolves(ConsumeResult.SUCCESS);
    const consumer = new PushConsumer({
      endpoints: '127.0.0.1:8081',
      namespace: '',
      consumerGroup: 'group-a',
      subscriptions: new Map([[ 'topic-a', '*' ]]),
      messageListener: { consume: listener },
      logger: createSilentLogger(),
      consumptionThreadCount: 1,
    });
    const rpc = installFakeRpcClientManager(consumer);
    rpc.queryRoute.resolves(new QueryRouteResponse().setStatus(buildStatus())
      .setMessageQueuesList(route.messageQueues.map(mq => mq.toProtobuf())));
    rpc.telemetry.callsFake(() => new FakeTelemetryStream().asGrpcStream());
    rpc.heartbeat.resolves(new HeartbeatResponse().setStatus(buildStatus()));
    rpc.notifyClientTermination.resolves(new NotifyClientTerminationResponse().setStatus(buildStatus()));
    const assignment = new QueryAssignmentResponse().setStatus(buildStatus());
    assignment.addAssignments(new AssignmentPB().setMessageQueue(route.messageQueues[0].toProtobuf()));
    rpc.queryAssignment.resolves(assignment);
    rpc.receiveMessage.onFirstCall().resolves([
      new ReceiveMessageResponse().setMessage(buildMessagePB({ messageId: 'message-1' })),
      new ReceiveMessageResponse().setMessage(buildMessagePB({ messageId: 'message-2' })),
      new ReceiveMessageResponse().setStatus(buildStatus()),
    ]);
    const pendingReceive = deferred<ReceiveMessageResponse[]>();
    rpc.receiveMessage.callsFake(() => pendingReceive.promise);
    rpc.ackMessage.resolves(new AckMessageResponse().setStatus(buildStatus()));

    const startup = consumer.startup();
    await flushPromises();
    consumer.onSettingsCommand(consumer.getEndpoints(), buildSettings({
      clientType: ClientType.PUSH_CONSUMER,
      subscription: new Subscription().setReceiveBatchSize(32),
    }));
    await startup;
    await clock.tickAsync(1000);

    // The only permit is taken by the first callback, so the second message is queued behind it.
    sinon.assert.calledOnce(listener);

    const closing = consumer.shutdown();
    await clock.tickAsync(35000);
    // The queued message keeps the drain waiting, mirroring the Java client awaiting its executor.
    assert.strictEqual(rpc.close.called, false);
    sinon.assert.calledOnce(listener);

    first.resolve(ConsumeResult.SUCCESS);
    await clock.tickAsync(2000);
    await closing;

    sinon.assert.calledTwice(listener);
    sinon.assert.calledOnce(rpc.close);
  });

  it('does not wait for fifo messages whose chain is blocked by a failing settlement', async () => {
    const callback = deferred<ConsumeResult>();
    const listener = sinon.stub().returns(callback.promise);
    const consumer = new PushConsumer({
      endpoints: '127.0.0.1:8081',
      namespace: '',
      consumerGroup: 'group-a',
      subscriptions: new Map([[ 'topic-a', '*' ]]),
      messageListener: { consume: listener },
      logger: createSilentLogger(),
    });
    const rpc = installFakeRpcClientManager(consumer);
    rpc.queryRoute.resolves(new QueryRouteResponse().setStatus(buildStatus())
      .setMessageQueuesList(route.messageQueues.map(mq => mq.toProtobuf())));
    rpc.telemetry.callsFake(() => new FakeTelemetryStream().asGrpcStream());
    rpc.heartbeat.resolves(new HeartbeatResponse().setStatus(buildStatus()));
    rpc.notifyClientTermination.resolves(new NotifyClientTerminationResponse().setStatus(buildStatus()));
    const assignment = new QueryAssignmentResponse().setStatus(buildStatus());
    assignment.addAssignments(new AssignmentPB().setMessageQueue(route.messageQueues[0].toProtobuf()));
    rpc.queryAssignment.resolves(assignment);
    rpc.receiveMessage.onFirstCall().resolves([
      new ReceiveMessageResponse().setMessage(buildMessagePB({ messageId: 'message-1' })),
      new ReceiveMessageResponse().setMessage(buildMessagePB({ messageId: 'message-2' })),
      new ReceiveMessageResponse().setStatus(buildStatus()),
    ]);
    // Every later receive stays in flight, so shutdown has to wait out the inflight-receive bound.
    const pendingReceive = deferred<ReceiveMessageResponse[]>();
    rpc.receiveMessage.callsFake(() => pendingReceive.promise);
    rpc.ackMessage.rejects(new Error('connection unavailable'));

    const startup = consumer.startup();
    await flushPromises();
    consumer.onSettingsCommand(consumer.getEndpoints(), buildSettings({
      clientType: ClientType.PUSH_CONSUMER,
      subscription: new Subscription().setFifo(true).setReceiveBatchSize(32),
    }));
    await startup;
    await clock.tickAsync(1000);

    const pq = consumer.processQueues()[0];
    // The fifo chain consumed the first message only, the second one is still waiting behind it.
    assert.strictEqual(pq.cachedMessagesCount(), 2);
    sinon.assert.calledOnce(listener);

    const closing = consumer.shutdown();
    await clock.tickAsync(35000);
    // The second message never started, so only the running callback keeps the drain waiting.
    assert.strictEqual(rpc.close.called, false);

    callback.resolve(ConsumeResult.SUCCESS);
    await clock.tickAsync(2000);
    await closing;

    // Shutdown finished although the settlement of the first message keeps failing.
    sinon.assert.calledOnce(listener);
    sinon.assert.calledOnce(rpc.close);
    assert.strictEqual(clock.countTimers(), 0);
  });
});
