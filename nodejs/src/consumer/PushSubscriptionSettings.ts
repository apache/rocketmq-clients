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

import {
  Settings as SettingsPB,
  ClientType,
  Subscription,
  RetryPolicy as RetryPolicyPB,
} from '../../proto/apache/rocketmq/v2/definition_pb';
import { Duration } from 'google-protobuf/google/protobuf/duration_pb';
import { Endpoints } from '../route';
import { Settings, UserAgent } from '../client';
import { CustomizedBackoffRetryPolicy, ExponentialBackoffRetryPolicy, RetryPolicy } from '../retry';
import { createDuration, createResource } from '../util';
import { FilterExpression } from './FilterExpression';

export class PushSubscriptionSettings extends Settings {
  readonly #group: string;
  readonly #subscriptionExpressions: Map<string, FilterExpression>;
  #fifo = false;
  #receiveBatchSize = 32;
  #longPollingTimeout = 30000; // ms
  #consumptionThreadCount = 20; // mirrors Java consumptionThreadCount default

  constructor(
    namespace: string,
    clientId: string,
    clientType: ClientType,
    accessPoint: Endpoints,
    consumerGroup: string,
    requestTimeout: number,
    subscriptionExpressions: Map<string, FilterExpression>,
    longPollingTimeout?: number,
    consumptionThreadCount?: number,
  ) {
    super(namespace, clientId, clientType, accessPoint, requestTimeout);
    this.#group = consumerGroup;
    this.#subscriptionExpressions = subscriptionExpressions;
    if (longPollingTimeout !== undefined) {
      this.#longPollingTimeout = longPollingTimeout;
    }
    if (consumptionThreadCount !== undefined) {
      if (!Number.isInteger(consumptionThreadCount) || consumptionThreadCount <= 0) {
        throw new Error(`consumptionThreadCount should be a positive integer, got ${consumptionThreadCount}`);
      }
      this.#consumptionThreadCount = consumptionThreadCount;
    }
  }

  isFifo(): boolean {
    return this.#fifo;
  }

  getReceiveBatchSize(): number {
    return this.#receiveBatchSize;
  }

  /**
   * Maximum number of business callbacks running concurrently on the consumer, mirroring the Java
   * client's {@code consumptionThreadCount}. In Node.js this bounds concurrent async callbacks
   * rather than OS threads. Callbacks beyond it queue until one returns.
   */
  getConsumptionThreadCount(): number {
    return this.#consumptionThreadCount;
  }

  /**
   * @deprecated Use {@link PushSubscriptionSettings#getConsumptionThreadCount} instead.
   */
  getConsumeConcurrentlyMax(): number {
    return this.#consumptionThreadCount;
  }

  getLongPollingTimeout(): number {
    return this.#longPollingTimeout;
  }

  getRetryPolicy(): RetryPolicy | undefined {
    return this.retryPolicy;
  }

  toProtobuf(): SettingsPB {
    const subscription = new Subscription()
      .setGroup(createResource(this.#group, this.namespace));

    for (const [ topic, filterExpression ] of this.#subscriptionExpressions.entries()) {
      subscription.addSubscriptions()
        .setTopic(createResource(topic, this.namespace))
        .setExpression(filterExpression.toProtobuf());
    }

    return new SettingsPB()
      .setClientType(this.clientType)
      .setAccessPoint(this.accessPoint.toProtobuf())
      .setRequestTimeout(createDuration(this.requestTimeout))
      .setSubscription(subscription)
      .setUserAgent(UserAgent.INSTANCE.toProtobuf());
  }

  sync(settings: SettingsPB): void {
    if (settings.getPubSubCase() !== SettingsPB.PubSubCase.SUBSCRIPTION) {
      return;
    }
    const subscription = settings.getSubscription();
    if (subscription) {
      this.#fifo = subscription.getFifo() ?? false;
      this.#receiveBatchSize = subscription.getReceiveBatchSize() ?? 32;
      const longPollingTimeout = subscription.getLongPollingTimeout();
      if (longPollingTimeout) {
        this.#longPollingTimeout = longPollingTimeout.getSeconds() * 1000 +
          Math.floor(longPollingTimeout.getNanos() / 1000000);
      }
      // The execution gate is sized once from the constructor option, mirroring the Java client where
      // consumptionThreadCount comes from the builder only; server settings never resize it.
    }
    const backoffPolicy = settings.getBackoffPolicy();
    if (backoffPolicy) {
      // Convert protobuf Duration (seconds + nanos) to milliseconds without
      // losing sub-second precision.
      const toMillis = (duration?: Duration) =>
        (duration ? duration.getSeconds() * 1000 + duration.getNanos() / 1e6 : 0);
      switch (backoffPolicy.getStrategyCase()) {
        case RetryPolicyPB.StrategyCase.EXPONENTIAL_BACKOFF: {
          const exponential = backoffPolicy.getExponentialBackoff()!;
          this.retryPolicy = new ExponentialBackoffRetryPolicy(
            backoffPolicy.getMaxAttempts(),
            toMillis(exponential.getInitial()),
            toMillis(exponential.getMax()),
            exponential.getMultiplier(),
          );
          break;
        }
        case RetryPolicyPB.StrategyCase.CUSTOMIZED_BACKOFF: {
          const customizedBackoff = backoffPolicy.getCustomizedBackoff()!;
          const durations = customizedBackoff.getNextList().map((duration: Duration) => toMillis(duration));
          if (durations.length > 0) {
            this.retryPolicy = new CustomizedBackoffRetryPolicy(durations, backoffPolicy.getMaxAttempts());
          }
          break;
        }
        default:
          break;
      }
    }
  }
}
