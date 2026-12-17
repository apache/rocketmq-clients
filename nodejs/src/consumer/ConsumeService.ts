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
import { MessageView } from '../message';
import { MessageInterceptor } from '../hook';
import { ConsumeResult } from './ConsumeResult';
import { ConsumeTask } from './ConsumeTask';
import { MessageListener } from './MessageListener';
import type { ProcessQueue } from './ProcessQueue';
import { Semaphore } from '../util/Semaphore';

type ResolveConsumeResult = (result: ConsumeResult) => void;

// Mirrors the Java client's consumptionThreadCount default.
const DEFAULT_CONSUMPTION_THREAD_COUNT = 20;

export abstract class ConsumeService {
  protected readonly clientId: string;
  readonly #messageListener: MessageListener;
  readonly #messageInterceptor?: MessageInterceptor;
  readonly #consumerGroup?: string;
  // Bounds the business callbacks running concurrently on this consumer, mirroring the Java client's
  // consumption executor; further callbacks queue here instead of starting.
  readonly #semaphore: Semaphore;
  readonly #pendingAcquires = new Set<() => void>();
  // Messages whose latest dispatch never reached the business callback, so they must be left for
  // server redelivery instead of being settled.
  readonly #notExecuted = new WeakSet<MessageView>();
  protected aborted = false;
  #pendingTimers = new Map<NodeJS.Timeout, { messageView: MessageView; resolve: ResolveConsumeResult }>();

  constructor(clientId: string, messageListener: MessageListener,
    messageInterceptor?: MessageInterceptor, consumerGroup?: string, consumptionThreadCount?: number) {
    this.clientId = clientId;
    this.#messageListener = messageListener;
    this.#messageInterceptor = messageInterceptor;
    this.#consumerGroup = consumerGroup;
    this.#semaphore = new Semaphore(consumptionThreadCount ?? DEFAULT_CONSUMPTION_THREAD_COUNT);
  }

  abstract consume(pq: ProcessQueue, messageViews: MessageView[]): void;

  /**
   * Number of dispatched tasks queued for a permit, i.e. accepted but not started yet. Shutdown
   * drains them before aborting, mirroring the Java client awaiting its consumption executor; a
   * local retry still waiting out its delay has not been submitted yet and is not counted.
   */
  get queuedTaskCount(): number {
    return this.#pendingAcquires.size;
  }

  /**
   * Whether the latest dispatch of the given message never reached the business callback, because
   * the service was aborted while the task was queued for a permit or waiting out a local retry
   * delay. Such a message must not be settled: it never consumed, so it is left for server
   * redelivery.
   */
  wasNotExecuted(messageView: MessageView): boolean {
    return this.#notExecuted.has(messageView);
  }

  async consumeMessage(messageView: MessageView, delay = 0): Promise<ConsumeResult> {
    if (this.aborted) {
      this.#notExecuted.add(messageView);
      return ConsumeResult.FAILURE;
    }
    const task = new ConsumeTask(this.clientId, this.#messageListener, messageView,
      this.#messageInterceptor, this.#consumerGroup);
    if (delay <= 0) {
      return this.#executeTask(task, messageView);
    }
    return new Promise(resolve => {
      const timer = setTimeout(async () => {
        this.#pendingTimers.delete(timer);
        if (this.aborted) {
          // This dispatch never reached the business callback, so it must not be settled either.
          this.#notExecuted.add(messageView);
          resolve(ConsumeResult.FAILURE);
          return;
        }
        const result = await this.#executeTask(task, messageView);
        resolve(result);
      }, delay);
      this.#pendingTimers.set(timer, { messageView, resolve });
    });
  }

  async #executeTask(task: ConsumeTask, messageView: MessageView): Promise<ConsumeResult> {
    if (this.aborted) {
      this.#notExecuted.add(messageView);
      return ConsumeResult.FAILURE;
    }
    if (!this.#semaphore.tryAcquire() && !(await this.#acquireQueued(messageView))) {
      // Aborted while queued: no further business callback may run.
      return ConsumeResult.FAILURE;
    }
    if (this.aborted) {
      // Aborted while the permit was being granted: hand it back and leave the message unsettled.
      this.#semaphore.release();
      this.#notExecuted.add(messageView);
      return ConsumeResult.FAILURE;
    }
    try {
      this.#notExecuted.delete(messageView);
      return await task.call();
    } catch (error) {
      return ConsumeResult.FAILURE;
    } finally {
      // Released once the business callback returned, excluding settlement, as the Java client does.
      this.#semaphore.release();
    }
  }

  // Queues for a permit; resolves false when the service is aborted before one is granted, so a
  // queued caller never hangs and never starts its callback.
  #acquireQueued(messageView: MessageView): Promise<boolean> {
    return new Promise<boolean>(resolve => {
      let settled = false;
      const onAbort = () => {
        if (settled) {
          return;
        }
        settled = true;
        this.#pendingAcquires.delete(onAbort);
        this.#notExecuted.add(messageView);
        resolve(false);
      };
      this.#pendingAcquires.add(onAbort);
      this.#semaphore.acquire().then(() => {
        if (settled) {
          // Aborted while queued: hand the permit to the next waiter.
          this.#semaphore.release();
          return;
        }
        settled = true;
        this.#pendingAcquires.delete(onAbort);
        resolve(true);
      });
    });
  }

  // Fallback after the shutdown drain: no further dispatch is accepted, and every task that has not
  // reached its business callback yet — queued for a permit or still waiting out a local retry delay
  // — settles as not executed, so its caller leaves the message for server redelivery instead of
  // acking, nacking or forwarding it to the dead letter queue.
  // A queued caller is only detached here, not from the semaphore: the permit it is eventually granted
  // is handed straight back to the next waiter, so no permit is lost.
  abort() {
    this.aborted = true;
    for (const [ timer, pending ] of this.#pendingTimers) {
      clearTimeout(timer);
      this.#notExecuted.add(pending.messageView);
      // Settle the waiter as well, otherwise the caller would hang forever.
      pending.resolve(ConsumeResult.FAILURE);
    }
    this.#pendingTimers.clear();
    for (const onAbort of [ ...this.#pendingAcquires ]) {
      onAbort();
    }
    this.#pendingAcquires.clear();
  }
}
