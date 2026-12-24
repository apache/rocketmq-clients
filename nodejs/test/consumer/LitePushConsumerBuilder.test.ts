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

/**
 * Test for LitePushConsumerBuilder
 */

import * as assert from 'node:assert';
import * as sinon from 'sinon';
import { LitePushConsumerImpl } from '../../src/consumer/LitePushConsumerImpl';
import { LitePushConsumerBuilder } from '../../src';
import { BaseClientOptions } from '../../src/client';
import { ConsumeResult } from '../../src';

describe('LitePushConsumerBuilder', () => {
  const createMockClientConfig = (): BaseClientOptions => {
    return {
      endpoints: '127.0.0.1:8080',
      namespace: 'test-namespace',
    };
  };

  const createMockMessageListener = () => {
    return {
      // eslint-disable-next-line @typescript-eslint/no-unused-vars
      consume: async (_messageView: any) => {
        // Mock listener
        return ConsumeResult.SUCCESS;
      },
    };
  };

  describe('bindTopic()', () => {
    it('should accept valid topic', () => {
      const builder = new LitePushConsumerBuilder();
      const result = builder.bindTopic('test-topic');
      assert.strictEqual(result, builder);
    });

    it('should throw error for blank topic', () => {
      const builder = new LitePushConsumerBuilder();
      assert.throws(() => {
        builder.bindTopic('');
      }, /bindTopic should not be blank/);
    });

    it('should throw error for null topic', () => {
      const builder = new LitePushConsumerBuilder();
      assert.throws(() => {
        builder.bindTopic(null as any);
      }, /bindTopic should not be blank/);
    });
  });

  describe('setConsumerGroup()', () => {
    it('should accept valid consumer group', () => {
      const builder = new LitePushConsumerBuilder();
      const result = builder.setConsumerGroup('test-group');
      assert.strictEqual(result, builder);
    });

    it('should throw error for null consumer group', () => {
      const builder = new LitePushConsumerBuilder();
      assert.throws(() => {
        builder.setConsumerGroup(null as any);
      }, /consumerGroup should not be null/);
    });

    it('should throw error for invalid consumer group format', () => {
      const builder = new LitePushConsumerBuilder();
      assert.throws(() => {
        builder.setConsumerGroup('invalid@group');
      }, /does not match the pattern/);
    });
  });

  describe('setMessageListener()', () => {
    it('should accept valid message listener', () => {
      const builder = new LitePushConsumerBuilder();
      const listener = createMockMessageListener();
      const result = builder.setMessageListener(listener);
      assert.strictEqual(result, builder);
    });

    it('should throw error for null message listener', () => {
      const builder = new LitePushConsumerBuilder();
      assert.throws(() => {
        builder.setMessageListener(null as any);
      }, /messageListener should not be null/);
    });
  });

  describe('setMaxCacheMessageCount()', () => {
    it('should accept positive value', () => {
      const builder = new LitePushConsumerBuilder();
      const result = builder.setMaxCacheMessageCount(512);
      assert.strictEqual(result, builder);
    });

    it('should throw error for zero value', () => {
      const builder = new LitePushConsumerBuilder();
      assert.throws(() => {
        builder.setMaxCacheMessageCount(0);
      }, /maxCacheMessageCount should be positive/);
    });

    it('should throw error for negative value', () => {
      const builder = new LitePushConsumerBuilder();
      assert.throws(() => {
        builder.setMaxCacheMessageCount(-1);
      }, /maxCacheMessageCount should be positive/);
    });
  });

  describe('setMaxCacheMessageSizeInBytes()', () => {
    it('should accept positive value', () => {
      const builder = new LitePushConsumerBuilder();
      const result = builder.setMaxCacheMessageSizeInBytes(32 * 1024 * 1024);
      assert.strictEqual(result, builder);
    });

    it('should throw error for zero value', () => {
      const builder = new LitePushConsumerBuilder();
      assert.throws(() => {
        builder.setMaxCacheMessageSizeInBytes(0);
      }, /maxCacheMessageSizeInBytes should be positive/);
    });
  });

  describe('setConsumptionThreadCount()', () => {
    it('should accept positive value', () => {
      const builder = new LitePushConsumerBuilder();
      const result = builder.setConsumptionThreadCount(10);
      assert.strictEqual(result, builder);
    });

    it('should throw error for a value that is not a positive integer', () => {
      const builder = new LitePushConsumerBuilder();
      for (const invalid of [ 0, -1, 1.5, Number.NaN, Number.POSITIVE_INFINITY ]) {
        assert.throws(() => {
          builder.setConsumptionThreadCount(invalid);
        }, /consumptionThreadCount should be a positive integer/);
      }
    });
  });

  describe('setEnableFifoConsumeAccelerator()', () => {
    it('should accept true value', () => {
      const builder = new LitePushConsumerBuilder();
      const result = builder.setEnableFifoConsumeAccelerator(true);
      assert.strictEqual(result, builder);
    });

    it('should accept false value', () => {
      const builder = new LitePushConsumerBuilder();
      const result = builder.setEnableFifoConsumeAccelerator(false);
      assert.strictEqual(result, builder);
    });
  });

  describe('build()', () => {
    it('should throw error when clientConfiguration not set', async () => {
      const builder = new LitePushConsumerBuilder();
      builder.setConsumerGroup('test-group');
      builder.setMessageListener(createMockMessageListener());
      builder.bindTopic('test-topic');

      await assert.rejects(() => builder.build(), /clientConfiguration has not been set yet/);
    });

    it('should accept valid configuration and build', async () => {
      const builder = new LitePushConsumerBuilder();
      builder.setClientConfiguration({ ...createMockClientConfig(), clientProperties: { app: 'checkout' } });
      builder.setConsumerGroup('test-group');
      builder.setMessageListener(createMockMessageListener());
      builder.bindTopic('test-topic');

      const startup = sinon.stub(LitePushConsumerImpl.prototype, 'startup').resolves();
      try {
        const consumer = await builder.build() as LitePushConsumerImpl;
        assert.ok(consumer instanceof LitePushConsumerImpl);
        assert.strictEqual(consumer.settingsCommand().getSettings()!.getClientPropertiesMap().get('app'), 'checkout');
        consumer.getRpcClientManager().close();
        sinon.assert.calledOnce(startup);
        assert.strictEqual(startup.firstCall.thisValue, consumer);
      } finally {
        startup.restore();
      }
    });

    it('should map consumptionThreadCount to the consumption concurrency', async () => {
      const builder = new LitePushConsumerBuilder();
      builder.setClientConfiguration(createMockClientConfig());
      builder.setConsumerGroup('test-group');
      builder.setMessageListener(createMockMessageListener());
      builder.bindTopic('test-topic');
      builder.setConsumptionThreadCount(10);

      const startup = sinon.stub(LitePushConsumerImpl.prototype, 'startup').resolves();
      try {
        const consumer = await builder.build() as LitePushConsumerImpl;
        assert.strictEqual(consumer.getPushConsumerSettings().getConsumptionThreadCount(), 10);
        consumer.getRpcClientManager().close();
      } finally {
        startup.restore();
      }
    });

    it('should throw error when consumerGroup not set', async () => {
      const builder = new LitePushConsumerBuilder();
      builder.setClientConfiguration(createMockClientConfig());
      builder.setMessageListener(createMockMessageListener());
      builder.bindTopic('test-topic');

      await assert.rejects(() => builder.build(), /consumerGroup has not been set yet/);
    });

    it('should throw error when messageListener not set', async () => {
      const builder = new LitePushConsumerBuilder();
      builder.setClientConfiguration(createMockClientConfig());
      builder.setConsumerGroup('test-group');
      builder.bindTopic('test-topic');

      await assert.rejects(() => builder.build(), /messageListener has not been set yet/);
    });

    it('should throw error when bindTopic not set', async () => {
      const builder = new LitePushConsumerBuilder();
      builder.setClientConfiguration(createMockClientConfig());
      builder.setConsumerGroup('test-group');
      builder.setMessageListener(createMockMessageListener());

      await assert.rejects(() => builder.build(), /bindTopic has not been set yet/);
    });

    it('should propagate a startup error without connecting to a server', async () => {
      const builder = new LitePushConsumerBuilder();
      builder.setClientConfiguration(createMockClientConfig());
      builder.setConsumerGroup('test-group');
      builder.setMessageListener(createMockMessageListener());
      builder.bindTopic('test-topic');

      const failure = new Error('startup failed');
      const startup = sinon.stub(LitePushConsumerImpl.prototype, 'startup').callsFake(async function(this: LitePushConsumerImpl) {
        this.getRpcClientManager().close();
        throw failure;
      });
      try {
        await assert.rejects(() => builder.build(), error => error === failure);
        sinon.assert.calledOnce(startup);
      } finally {
        startup.restore();
      }
    });
  });
});
