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

import { randomUUID } from 'node:crypto';
import { Code, Status } from '../../proto/apache/rocketmq/v2/definition_pb';
import { MessageView } from '../message';
import { MessageQueue } from '../route';
import { TooManyRequestsException } from '../exception';
import { getRequestId } from '../util/rpcContext';
import { ConsumeResult, ConsumeResultSuspend } from './ConsumeResult';
import { FilterExpression } from './FilterExpression';
import type { PushConsumer } from './PushConsumer';
import { ILogger, getDefaultLogger } from '../client/Logger';

const ACK_MESSAGE_FAILURE_BACKOFF_DELAY = 1000;
const CHANGE_INVISIBLE_DURATION_FAILURE_BACKOFF_DELAY = 1000;
const FORWARD_MESSAGE_TO_DLQ_FAILURE_BACKOFF_DELAY = 1000;

const RECEIVING_FLOW_CONTROL_BACKOFF_DELAY = 20;
const RECEIVING_FAILURE_BACKOFF_DELAY = 1000;
const RECEIVING_BACKOFF_DELAY_WHEN_CACHE_IS_FULL = 1000;

export class ProcessQueue {
  readonly #consumer: PushConsumer;
  readonly #logger: ILogger;
  readonly #clientId: string;
  readonly #liteConsumer: boolean;
  #dropped = false;
  readonly #mq: MessageQueue;
  readonly #filterExpression: FilterExpression;
  // Cache keyed by message view, so eviction is an O(1) delete however many messages are in flight.
  // The value counts how many times the view was cached, so duplicate entries evict one by one.
  readonly #cachedMessages = new Map<MessageView, number>();
  #cachedMessagesCount = 0;
  #cachedMessagesBytes = 0;
  #activityTime = Date.now();
  #cacheFullTime = 0;
  // No longer cache or dispatch newly received messages; consumption and settlement in flight continue.
  #dispatchStopped = false;
  // No longer issue or retry settlement RPCs; cached messages are evicted and left for server redelivery.
  #settlementStopped = false;
  #inflightReceives = 0;
  // Every scheduled receive action, mapped to whether it is only waiting out a full cache. An eviction
  // may supersede the cache-full ones; a backoff after a failed receive is kept as is.
  readonly #pendingReceiveTimers = new Map<NodeJS.Timeout, boolean>();

  // `context` carries the logger and identity of the owning consumer. PushConsumer always passes it;
  // when omitted they are read from the consumer so existing three-argument calls keep working.
  constructor(consumer: PushConsumer, mq: MessageQueue, filterExpression: FilterExpression,
    context?: { logger: ILogger; clientId: string; liteConsumer: boolean }) {
    context = context ?? ProcessQueue.#contextOf(consumer);
    this.#consumer = consumer;
    this.#logger = context.logger;
    this.#clientId = context.clientId;
    this.#liteConsumer = context.liteConsumer;
    this.#mq = mq;
    this.#filterExpression = filterExpression;
  }

  static #contextOf(consumer: PushConsumer) {
    // logger and isLiteConsumer() are protected on the consumer; this is the only place
    // that reads them, for callers constructing a process queue without a context.
    const legacy = consumer as unknown as { logger?: ILogger; isLiteConsumer?: () => boolean };
    return {
      logger: legacy.logger ?? getDefaultLogger(),
      clientId: consumer.clientId,
      liteConsumer: legacy.isLiteConsumer?.() ?? false,
    };
  }

  getMessageQueue(): MessageQueue {
    return this.#mq;
  }

  /**
   * Topic of the underlying message queue, used as a metric attribute when
   * aggregating the consumer gauges.
   */
  get topic(): string {
    return this.#mq.topic.name;
  }

  drop(): void {
    this.#dropped = true;
  }

  /**
   * Stop caching and dispatching messages that arrive from now on; messages already handed to the
   * consume service keep being consumed and settled.
   */
  stopDispatch(): void {
    this.#dispatchStopped = true;
  }

  /**
   * Stop issuing and retrying settlement RPCs. Called before the client releases its RPC resources,
   * so a retry can no longer reach the server; settlements already submitted are not awaited.
   */
  stopSettlement(): void {
    this.#settlementStopped = true;
  }

  expired(): boolean {
    const longPollingTimeout = this.#consumer.getPushConsumerSettings().getLongPollingTimeout();
    const requestTimeout = this.#consumer.requestTimeoutValue;
    const maxIdleDuration = (longPollingTimeout + requestTimeout) * 3;
    const idleDuration = Date.now() - this.#activityTime;
    if (idleDuration < maxIdleDuration) {
      return false;
    }
    const afterCacheFullDuration = Date.now() - this.#cacheFullTime;
    if (afterCacheFullDuration < maxIdleDuration) {
      return false;
    }
    return true;
  }

  cacheMessages(messageList: MessageView[]): void {
    if (!messageList || messageList.length === 0) {
      return;
    }
    for (const messageView of messageList) {
      this.#cachedMessages.set(messageView, (this.#cachedMessages.get(messageView) ?? 0) + 1);
      this.#cachedMessagesCount++;
      this.#cachedMessagesBytes += messageView.body.length;
    }
  }

  #getReceptionBatchSize(): number {
    const bufferSize = Math.max(
      this.#consumer.cacheMessageCountThresholdPerQueue() - this.cachedMessagesCount(),
      1,
    );
    return Math.min(bufferSize, this.#consumer.getPushConsumerSettings().getReceiveBatchSize());
  }

  fetchMessageImmediately(): void {
    if (this.#dropped || this.#dispatchStopped) {
      return;
    }
    this.#logger.info('ProcessQueue.fetchMessageImmediately called, mq=%s@%s@%d',
      this.#mq.topic.name, this.#mq.broker.name, this.#mq.queueId);
    this.#receiveMessageImmediately();
  }

  onReceiveMessageException(t: Error, attemptId?: string): void {
    const delay = t instanceof TooManyRequestsException
      ? RECEIVING_FLOW_CONTROL_BACKOFF_DELAY
      : RECEIVING_FAILURE_BACKOFF_DELAY;
    this.#receiveMessageLater(delay, attemptId);
  }

  #receiveMessageLater(delay: number, attemptId?: string, cacheFullFallback = false): void {
    if (this.#dropped || this.#dispatchStopped) {
      return;
    }
    const timer = setTimeout(() => {
      this.#pendingReceiveTimers.delete(timer);
      if (this.#dropped || this.#dispatchStopped) {
        return;
      }
      this.#receiveMessage(attemptId);
    }, delay);
    this.#pendingReceiveTimers.set(timer, cacheFullFallback);
  }

  #generateAttemptId(): string {
    return randomUUID();
  }

  receiveMessage(attemptId?: string): void {
    this.#receiveMessage(attemptId);
  }

  #receiveMessage(attemptId?: string): void {
    if (this.#dropped) {
      return;
    }
    if (this.#isCacheFull()) {
      this.#receiveMessageLater(RECEIVING_BACKOFF_DELAY_WHEN_CACHE_IS_FULL, attemptId, true);
      return;
    }
    this.#receiveMessageImmediately(attemptId);
  }

  #receiveMessageImmediately(attemptId?: string): void {
    if (this.#dropped || this.#dispatchStopped) {
      return;
    }
    attemptId = attemptId ?? this.#generateAttemptId();
    try {
      const batchSize = this.#getReceptionBatchSize();
      const longPollingTimeout = this.#consumer.getPushConsumerSettings().getLongPollingTimeout();
      const request = this.#consumer.wrapPushReceiveMessageRequest(
        batchSize, this.#mq, this.#filterExpression, longPollingTimeout, attemptId,
      );
      this.#activityTime = Date.now();

      this.#logger.debug?.('Start to receive message, mq=%s@%s@%d, batchSize=%d, attemptId=%s',
        this.#mq.topic.name, this.#mq.broker.name, this.#mq.queueId, batchSize, attemptId);

      const receiving = this.#consumer.receiveMessage(request, this.#mq, longPollingTimeout);
      this.#inflightReceives++;
      receiving.then(messages => {
        if (messages.length > 0) {
          this.#logger.debug?.('Received messages, count=%d, mq=%s@%s@%d',
            messages.length, this.#mq.topic.name, this.#mq.broker.name, this.#mq.queueId);
        }
        this.#onReceiveMessageResult(messages);
      })
        .catch(err => {
          this.#logger.error('Failed to receive message, mq=%s@%s@%d, error=%s',
            this.#mq.topic.name, this.#mq.broker.name, this.#mq.queueId, err);
          this.onReceiveMessageException(err, attemptId);
        })
        .finally(() => { this.#inflightReceives--; });
    } catch (err) {
      this.#logger.error('Exception in receiveMessage, mq=%s@%s@%d, error=%s',
        this.#mq.topic.name, this.#mq.broker.name, this.#mq.queueId, err);
      this.onReceiveMessageException(err as Error, attemptId);
    }
  }

  #onReceiveMessageResult(messages: MessageView[]): void {
    // Continue processing fetched messages after drop; once dispatch stopped, leave them for server redelivery.
    if (this.#dispatchStopped) return;
    if (messages.length > 0) {
      this.cacheMessages(messages);
      this.#consumer.getConsumeService().consume(this, messages);
    }
    this.#receiveMessage();
  }

  #isCacheFull(): boolean {
    const cacheMessageCountThreshold = this.#consumer.cacheMessageCountThresholdPerQueue();
    const actualCount = this.cachedMessagesCount();
    if (cacheMessageCountThreshold <= actualCount) {
      this.#cacheFullTime = Date.now();
      return true;
    }

    const cacheMessageBytesThreshold = this.#consumer.cacheMessageBytesThresholdPerQueue();
    if (cacheMessageBytesThreshold <= this.#cachedMessagesBytes) {
      this.#cacheFullTime = Date.now();
      return true;
    }

    return false;
  }

  eraseMessage(messageView: MessageView, consumeResult: ConsumeResult): void {
    if (!messageView) {
      return;
    }
    if (this.#wasNotExecuted(messageView)) {
      this.#evictCache(messageView);
      return;
    }
    consumeResult = this.#convertSuspendResultIfNeeded(consumeResult);
    this.#statsConsumptionResult(consumeResult);
    const task = consumeResult === ConsumeResult.SUCCESS
      ? this.#ackMessage(messageView)
      : this.#nackMessage(messageView);
    task.finally(() => {
      this.#evictCache(messageView);
    });
  }

  // Log settlement failures and retry at fixed intervals; do not send initial or retry RPCs once settlement stopped.
  // forgiveInvalidReceiptHandle stops retrying on INVALID_RECEIPT_HANDLE (ack and
  // change invisible duration only; Java has no such branch for DLQ forwarding).
  async #settleWithRetry(messageView: MessageView, operation: string,
    rpc: () => Promise<{ getStatus(): { toObject(): Status.AsObject } | undefined }>,
    backoffDelay: number, forgiveInvalidReceiptHandle: boolean): Promise<void> {
    let attempt = 1;
    while (!this.#settlementStopped) {
      try {
        const response = await rpc();
        const status = response.getStatus()?.toObject();
        if (status?.code === Code.OK) {
          return;
        }
        const requestId = getRequestId(response);
        if (forgiveInvalidReceiptHandle && status?.code === Code.INVALID_RECEIPT_HANDLE) {
          this.#logger.error(
            'Failed to %s due to the invalid receipt handle, forgive to retry, attempt=%d, messageId=%s, '
            + 'requestId=%s, status message=[%s]',
            operation, attempt, messageView.messageId, requestId, status.message,
          );
          return;
        }
        this.#logger.error(
          'Failed to %s, would retry later, attempt=%d, messageId=%s, code=%s, requestId=%s, status message=[%s]',
          operation, attempt, messageView.messageId, status?.code, requestId, status?.message,
        );
      } catch (err) {
        this.#logger.warn(
          'Failed to %s, attempt=%d, messageId=%s, error=%s',
          operation, attempt, messageView.messageId, err,
        );
      }
      attempt++;
      if (this.#settlementStopped) return;
      await new Promise<void>(resolve => setTimeout(resolve, backoffDelay));
      if (this.#settlementStopped) return;
    }
  }

  async #ackMessage(messageView: MessageView): Promise<void> {
    await this.#settleWithRetry(messageView, 'ack message',
      () => this.#consumer.ackMessageViaRpc(messageView.endpoints,
        this.#consumer.wrapAckMessageRequest(messageView), this.#consumer.requestTimeoutValue, messageView),
      ACK_MESSAGE_FAILURE_BACKOFF_DELAY, true);
  }

  async #nackMessage(messageView: MessageView): Promise<void> {
    const retryPolicy = this.#consumer.getRetryPolicy();
    const delay = retryPolicy?.getNextAttemptDelay(messageView.deliveryAttempt ?? 1) ?? 0;
    await this.#changeInvisibleDuration(messageView, delay);
  }

  async #changeInvisibleDuration(messageView: MessageView, duration: number): Promise<void> {
    await this.#settleWithRetry(messageView, 'change invisible duration',
      () => this.#consumer.changeInvisibleDurationViaRpc(messageView.endpoints,
        this.#consumer.wrapChangeInvisibleDurationRequest(messageView, duration),
        this.#consumer.requestTimeoutValue, messageView),
      CHANGE_INVISIBLE_DURATION_FAILURE_BACKOFF_DELAY, true);
  }

  async eraseFifoMessage(messageView: MessageView, consumeResult: ConsumeResult): Promise<void> {
    if (!messageView) {
      return;
    }
    if (this.#wasNotExecuted(messageView)) {
      this.#evictCache(messageView);
      return;
    }
    if (this.#settlementStopped) {
      // Settlement can no longer reach the server: skip local retries and settlement RPCs, but still
      // evict the message and leave it for server redelivery.
      this.#evictCache(messageView);
      return;
    }
    consumeResult = this.#convertSuspendResultIfNeeded(consumeResult);
    this.#statsConsumptionResult(consumeResult);
    const retryPolicy = this.#consumer.getRetryPolicy();
    const maxAttempts = retryPolicy?.getMaxAttempts() ?? 1;
    const attempt = messageView.deliveryAttempt ?? 1;
    const messageId = messageView.messageId;
    const clientId = this.#clientId;

    if (consumeResult === ConsumeResult.FAILURE && attempt < maxAttempts) {
      if (this.#dispatchStopped) {
        // No further business callback may run, so the local retry does not apply; leave the message
        // for server redelivery, mirroring Java rejecting the retry on its shut down consumption executor.
        this.#logger.info(
          'Dispatch has been stopped, leave the fifo message for server redelivery, messageId=%s, clientId=%s',
          messageId, clientId,
        );
        this.#evictCache(messageView);
        return;
      }
      const nextAttemptDelay = retryPolicy?.getNextAttemptDelay(attempt) ?? 0;
      // Increment delivery attempt before redelivering
      messageView.incrementAndGetDeliveryAttempt();
      this.#logger.debug?.(
        'Prepare to redeliver the fifo message because of the consumption failure, maxAttempts=%d, '
        + 'attempt=%d, mq=%s, messageId=%s, nextAttemptDelay=%d, clientId=%s',
        maxAttempts, messageView.deliveryAttempt, this.#mq, messageId, nextAttemptDelay, clientId,
      );
      // Redeliver the fifo message
      const result = await this.#consumer.getConsumeService().consumeMessage(messageView, nextAttemptDelay);
      await this.eraseFifoMessage(messageView, result);
      return;
    }

    if (consumeResult === ConsumeResult.SUCCESS) {
      await this.#ackMessage(messageView);
    } else if (consumeResult instanceof ConsumeResultSuspend) {
      const suspendTimeMs = consumeResult.suspendTimeMs;
      this.#logger.info(
        'Suspend consumption, consumerGroup=%s, topic=%s, liteTopic=%s, messageId=%s, result=%s',
        this.#consumer.getConsumerGroup(), messageView.topic, messageView.liteTopic ?? '',
        messageId, consumeResult,
      );
      await this.#changeInvisibleDuration(messageView, suspendTimeMs);
    } else {
      this.#logger.info(
        'Failed to consume fifo message finally, run out of attempt times, maxAttempts=%d, attempt=%d, '
        + 'mq=%s, messageId=%s, clientId=%s',
        maxAttempts, attempt, this.#mq, messageId, clientId,
      );
      await this.#forwardToDeadLetterQueue(messageView);
    }
    this.#evictCache(messageView);
  }

  async #forwardToDeadLetterQueue(messageView: MessageView): Promise<void> {
    // A missing status is not OK either and is retried, mirroring Java ProcessQueueImpl.
    await this.#settleWithRetry(messageView, 'forward message to dead letter queue',
      () => this.#consumer.forwardMessageToDeadLetterQueueViaRpc(messageView.endpoints,
        this.#consumer.wrapForwardMessageToDeadLetterQueueRequest(messageView),
        this.#consumer.requestTimeoutValue, messageView),
      FORWARD_MESSAGE_TO_DLQ_FAILURE_BACKOFF_DELAY, false);
  }

  discardMessage(messageView: MessageView): void {
    this.#nackMessage(messageView).finally(() => {
      this.#evictCache(messageView);
    });
  }

  discardFifoMessage(messageView: MessageView): void {
    this.#forwardToDeadLetterQueue(messageView).finally(() => {
      this.#evictCache(messageView);
    });
  }

  #evictCache(messageView: MessageView): void {
    const occurrences = this.#cachedMessages.get(messageView);
    if (!occurrences) {
      return;
    }
    if (occurrences > 1) {
      this.#cachedMessages.set(messageView, occurrences - 1);
    } else {
      this.#cachedMessages.delete(messageView);
    }
    this.#cachedMessagesCount--;
    this.#cachedMessagesBytes -= messageView.body.length;
    this.#refillIfNeeded();
  }

  // A settled message frees cache space, so fetch right away instead of waiting out the cache-full
  // fallback. Only that fallback is superseded: an in-flight receive already continues the loop, and a
  // backoff after a failed receive is left untouched — fetching while one is still scheduled would
  // start a second receive loop on this queue.
  #refillIfNeeded(): void {
    if (this.#dropped || this.#dispatchStopped || this.#inflightReceives > 0) {
      return;
    }
    const fallbacks: NodeJS.Timeout[] = [];
    for (const [ timer, cacheFullFallback ] of this.#pendingReceiveTimers) {
      if (!cacheFullFallback) {
        return;
      }
      fallbacks.push(timer);
    }
    if (fallbacks.length === 0) {
      return;
    }
    for (const timer of fallbacks) {
      clearTimeout(timer);
      this.#pendingReceiveTimers.delete(timer);
    }
    this.#receiveMessage();
  }

  // A message whose latest dispatch never ran its business callback must not be settled: it was never
  // consumed, so it is evicted and left for server redelivery instead of being acked, nacked or
  // forwarded to the DLQ. A FIFO local retry re-dispatches the same view, so only the latest dispatch
  // counts: an earlier attempt that already ran does not make the message settled.
  #wasNotExecuted(messageView: MessageView): boolean {
    const consumeService = this.#consumer.getConsumeService?.();
    return consumeService?.wasNotExecuted?.(messageView) === true;
  }

  #convertSuspendResultIfNeeded(consumeResult: ConsumeResult): ConsumeResult {
    if (consumeResult instanceof ConsumeResultSuspend) {
      if (!this.#liteConsumer) {
        this.#logger.warn(
          'Only LitePushConsumer support ConsumeResultSuspend! Convert to ConsumeResult.FAILURE, '
          + 'consumerGroup=%s, consumerType=%s',
          this.#consumer.getConsumerGroup(), this.#consumer.constructor.name,
        );
        return ConsumeResult.FAILURE;
      }
    }
    return consumeResult;
  }

  #statsConsumptionResult(consumeResult: ConsumeResult): void {
    if (consumeResult === ConsumeResult.SUCCESS) {
      this.#consumer.incrementConsumptionOkQuantity();
      return;
    }
    this.#consumer.incrementConsumptionErrorQuantity();
  }

  cachedMessagesCount(): number {
    return this.#cachedMessagesCount;
  }

  cachedMessageBytes(): number {
    return this.#cachedMessagesBytes;
  }

  // Release a removed queue only after receive callbacks finish and all cached messages are settled.
  isDrained(): boolean {
    return this.#inflightReceives === 0 && this.#cachedMessagesCount === 0;
  }

  // Stop dispatching and settling; kept for callers that abandon a queue entirely.
  abort(): void {
    this.stopDispatch();
    this.stopSettlement();
  }
}
