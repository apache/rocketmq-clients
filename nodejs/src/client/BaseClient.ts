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

import { debuglog } from 'node:util';
import { randomUUID } from 'node:crypto';
import { Metadata } from '@grpc/grpc-js';
import { getRequestId } from '../util/rpcContext';
import {
  Settings as SettingsPB,
  Status,
  ClientType,
  Code,
} from '../../proto/apache/rocketmq/v2/definition_pb';
import {
  QueryRouteRequest,
  RecoverOrphanedTransactionCommand,
  VerifyMessageCommand,
  VerifyMessageResult,
  PrintThreadStackTraceCommand,
  ReconnectEndpointsCommand,
  NotifyUnsubscribeLiteCommand,
  TelemetryCommand,
  ThreadStackTrace,
  HeartbeatRequest,
  NotifyClientTerminationRequest,
} from '../../proto/apache/rocketmq/v2/service_pb';
import { createResource, getRequestDateTime, sign } from '../util';
import { TopicRouteData, Endpoints } from '../route';
import { ClientException, NotFoundException, StatusChecker } from '../exception';
import {
  CompositedMessageInterceptor,
  GeneralMessage,
  MessageInterceptor,
  MessageInterceptorContext,
  MessageMeterInterceptor,
} from '../hook';
import { Settings } from './Settings';
import { UserAgent } from './UserAgent';
import { ILogger, getDefaultLogger } from './Logger';
import { SessionCredentials } from './SessionCredentials';
import { RpcClientManager } from './RpcClientManager';
import { TelemetrySession } from './TelemetrySession';
import { ClientId } from './ClientId';
import { ClientMeterManager } from '../metrics';
import { Metric } from '../metrics/Metric';

const debug = debuglog('rocketmq-client-nodejs:client:BaseClient');

// Trigger transport self-healing (D-2) after this many consecutive heartbeat failures
const HEARTBEAT_TRANSPORT_RECOVERY_THRESHOLD = 2;
// Minimum interval between transport-recovery attempts per endpoints
const TRANSPORT_RECOVERY_COOLDOWN = 30 * 1000;
// Default bound for waiting the server-pushed Settings command during startup.
// Java's startUp does not wait for settings at all; Node keeps the wait so
// consumers see server-provided settings before startup() resolves, but the
// wait must be bounded so a silent remote makes startup() reject (notifying
// the caller) instead of hanging forever.
const DEFAULT_FIRST_SETTINGS_TIMEOUT = 30 * 1000;

const MAX_CLIENT_PROPERTIES_ENTRIES = 32;
const MAX_CLIENT_PROPERTY_KEY_LENGTH = 64;
const MAX_CLIENT_PROPERTY_VALUE_LENGTH = 256;
const MAX_CLIENT_PROPERTIES_TOTAL_SIZE_BYTES = 4 * 1024;
const RESERVED_CLIENT_PROPERTY_PREFIX = 'rocketmq.';
const CLIENT_PROPERTY_KEY_PATTERN = /^[a-zA-Z][a-zA-Z0-9_.-]*$/;

function isPlainObject(value: unknown): value is Record<string, string> {
  if (value === null || typeof value !== 'object' || Array.isArray(value)) {
    return false;
  }
  const prototype = Object.getPrototypeOf(value);
  return prototype === Object.prototype || prototype === null;
}

function protobufVarintSize(value: number): number {
  let size = 1;
  while (value >= 0x80) {
    value = Math.floor(value / 0x80);
    size++;
  }
  return size;
}

function computeClientPropertySize(key: string, value: string): number {
  const keyBytes = Buffer.byteLength(key, 'utf8');
  const valueBytes = Buffer.byteLength(value, 'utf8');
  const entrySize = 1 + protobufVarintSize(keyBytes) + keyBytes
    + 1 + protobufVarintSize(valueBytes) + valueBytes;
  return 1 + protobufVarintSize(entrySize) + entrySize;
}

function validateClientProperties(
  properties?: Readonly<Record<string, string>>,
): ReadonlyArray<readonly [string, string]> {
  if (properties === undefined) {
    return [];
  }
  if (!isPlainObject(properties)) {
    throw new TypeError('clientProperties must be a plain object');
  }
  const entries = Object.entries(properties);
  if (entries.length > MAX_CLIENT_PROPERTIES_ENTRIES) {
    throw new RangeError(`clientProperties must not contain more than ${MAX_CLIENT_PROPERTIES_ENTRIES} entries`);
  }
  let totalSize = 0;
  for (const [ key, value ] of entries) {
    if (typeof value !== 'string') {
      throw new TypeError('client property value must be a string');
    }
    if (key.length === 0) {
      throw new TypeError('client property key must not be empty');
    }
    if (key.length > MAX_CLIENT_PROPERTY_KEY_LENGTH) {
      throw new RangeError(`client property key length must not exceed ${MAX_CLIENT_PROPERTY_KEY_LENGTH} characters`);
    }
    if (!CLIENT_PROPERTY_KEY_PATTERN.test(key)) {
      throw new TypeError('client property key must start with a letter and contain only letters, digits, dot, underscore or hyphen');
    }
    if (key.startsWith(RESERVED_CLIENT_PROPERTY_PREFIX)) {
      throw new TypeError(`client property key must not use reserved prefix ${RESERVED_CLIENT_PROPERTY_PREFIX}`);
    }
    if (value.length > MAX_CLIENT_PROPERTY_VALUE_LENGTH) {
      throw new RangeError(`client property value length must not exceed ${MAX_CLIENT_PROPERTY_VALUE_LENGTH} characters`);
    }
    totalSize += computeClientPropertySize(key, value);
  }
  if (totalSize > MAX_CLIENT_PROPERTIES_TOTAL_SIZE_BYTES) {
    throw new RangeError(`clientProperties encoded size must not exceed ${MAX_CLIENT_PROPERTIES_TOTAL_SIZE_BYTES} bytes`);
  }
  return entries;
}

export interface BaseClientOptions {
  sslEnabled?: boolean;
  /**
   * rocketmq cluster endpoints, e.g.:
   * - 127.0.0.1:8081;127.0.0.1:8082
   * - 127.0.0.1:8081
   * - example.com
   * - example.com:8443
   */
  endpoints: string;
  namespace: string;
  sessionCredentials?: SessionCredentials;
  requestTimeout?: number;
  logger?: ILogger;
  topics?: string[];
  /**
   * Client instance metadata reported in telemetry settings for observability.
   * Up to 32 entries are allowed, with keys of 1-64 ASCII letters, digits,
   * dots, underscores or hyphens starting with a letter. The prefix
   * `rocketmq.` is reserved. Values are limited to 256 characters and the
   * total protobuf encoded size must not exceed 4096 bytes.
   */
  clientProperties?: Readonly<Record<string, string>>;
  /**
   * Message interceptor(s) invoked around send/receive/consume/ack hook points,
   * mirroring the Java client's MessageInterceptor chain.
   */
  messageInterceptor?: MessageInterceptor | MessageInterceptor[];
}

/**
 * RocketMQ Base Client, Consumer and Producer should extends this class
 *
 * it handle:
 *  - RpcClient lifecycle, e.g: cleanup the idle clients
 *  - startup flow
 *  - periodic Task
 */
export abstract class BaseClient {
  readonly clientId = ClientId.create();
  readonly sslEnabled: boolean;
  readonly #sessionCredentials?: SessionCredentials;
  readonly namespace: string;
  protected readonly endpoints: Endpoints;
  protected readonly isolated = new Map<string, Endpoints>();
  protected readonly requestTimeout: number;
  readonly #clientProperties: ReadonlyArray<readonly [string, string]>;
  // Internal-only bound for the startup wait on the first server-pushed
  // Settings command. Deliberately NOT part of BaseClientOptions so the
  // public API surface stays unchanged; tests may override it via a cast.
  private firstSettingsTimeoutMs = DEFAULT_FIRST_SETTINGS_TIMEOUT;
  protected readonly topics = new Set<string>();
  protected readonly topicRouteCache = new Map<string, TopicRouteData>();
  // In-flight route query futures to avoid duplicate queries for the same topic
  protected readonly inflightRouteFutures = new Map<string, Promise<TopicRouteData>>();
  protected readonly logger: ILogger;
  protected readonly rpcClientManager: RpcClientManager;
  readonly #telemetrySessions = new Map<string, TelemetrySession>();
  readonly #compositedMessageInterceptor: CompositedMessageInterceptor;
  protected readonly clientMeterManager: ClientMeterManager;
  #startupResolve?: () => void;
  #startupReject?: (err: Error) => void;
  #timers: NodeJS.Timeout[] = [];
  #running = false;
  // Consecutive heartbeat failure counts keyed by endpoints facade (D-2 transport self-healing)
  readonly #heartbeatFailureCounts = new Map<string, number>();
  // Last transport-recovery timestamps per endpoints facade, to throttle recovery attempts
  readonly #lastTransportRecoveryTimes = new Map<string, number>();

  /**
   * Get the client type.
   * Subclasses should override this method to return their specific client type.
   *
   * @return The client type identifier
   */
  protected getClientType(): ClientType {
    return ClientType.CLIENT_TYPE_UNSPECIFIED;
  }

  constructor(options: BaseClientOptions) {
    // Validate required parameters
    if (!options.endpoints) {
      throw new TypeError('endpoints is required');
    }
    if (typeof options.endpoints !== 'string' || options.endpoints.trim().length === 0) {
      throw new TypeError('endpoints must be a non-empty string');
    }

    // Validate optional parameters
    if (options.requestTimeout !== undefined) {
      if (typeof options.requestTimeout !== 'number' || options.requestTimeout < 1000) {
        throw new RangeError('requestTimeout must be a number >= 1000ms');
      }
    }

    if (options.topics !== undefined) {
      if (!Array.isArray(options.topics)) {
        throw new TypeError('topics must be an array');
      }
      for (const topic of options.topics) {
        if (typeof topic !== 'string' || topic.trim().length === 0) {
          throw new TypeError('topic must be a non-empty string');
        }
      }
    }

    this.#clientProperties = validateClientProperties(options.clientProperties);
    this.logger = options.logger ?? getDefaultLogger();
    this.#compositedMessageInterceptor = new CompositedMessageInterceptor([], this.logger);
    this.sslEnabled = options.sslEnabled === true;
    this.endpoints = new Endpoints(options.endpoints);
    this.namespace = options.namespace ?? '';
    this.#sessionCredentials = options.sessionCredentials;
    // https://rocketmq.apache.org/docs/introduction/03limits/
    // Default request timeout is 3000ms
    this.requestTimeout = options.requestTimeout ?? 3000;
    this.rpcClientManager = new RpcClientManager(this, this.logger);
    // Wire the metrics pipeline: a dedicated meter manager plus an interceptor
    // that records the four RocketMQ histograms around the SEND/RECEIVE/CONSUME
    // hook points. Mirrors Java's ClientImpl#initClientMeterManager.
    this.clientMeterManager = new ClientMeterManager(this.clientId, () => this.getRequestMetadata(), this.logger);
    this.addMessageInterceptor(
      new MessageMeterInterceptor(this.clientMeterManager, this.clientId, () => this.getConsumerGroup()));
    if (options.topics) {
      for (const topic of options.topics) {
        this.topics.add(topic);
      }
    }
    // Register message interceptors provided by the user (allowed before startup only).
    if (options.messageInterceptor) {
      const interceptors = Array.isArray(options.messageInterceptor)
        ? options.messageInterceptor : [ options.messageInterceptor ];
      for (const interceptor of interceptors) {
        this.addMessageInterceptor(interceptor);
      }
    }
  }

  /**
   * Startup flow
   * https://github.com/apache/rocketmq-clients/blob/master/docs/workflow.md#startup
   */
  async startup() {
    this.logger.info('Begin to startup the rocketmq client, clientId=%s', this.clientId);
    try {
      await this.#startup();
    } catch (e) {
      const err = new Error(`Startup the rocketmq client failed, clientId=${this.clientId}, error=${e}`);
      this.logger.error(err);
      err.cause = e;
      // Release everything acquired by the failed startup before surfacing
      // the error, mirroring Java PushConsumerImpl#startUp which calls
      // shutDown() before rethrowing. Otherwise the route/settings/heartbeat
      // timers and telemetry sessions keep running on an instance whose
      // startup() rejected and which the caller is about to abandon.
      try {
        await this.shutdown();
      } catch (cleanupError) {
        this.logger.warn('Failed to clean up after the startup failure, clientId=%s, error=%s',
          this.clientId, cleanupError instanceof Error ? cleanupError.message : String(cleanupError));
      }
      throw err;
    }
    this.logger.info('Startup the rocketmq client successfully, clientId=%s', this.clientId);
  }

  async #startup() {
    this.logger.info('Begin to execute startup flow, clientId=%s, topics=%d',
      this.clientId, this.topics.size);

    // Create the first-settings promise before any await: updateRoutes() below opens
    // telemetry sessions and syncs settings while it is still iterating the topics, so a
    // server-pushed Settings callback can fire long before the code below reaches the
    // await. Registering the resolvers only at the await point would silently drop that
    // first callback and leave startup hanging until the periodic settings sync fires
    // (5 minutes later).
    const firstSettingsPromise = this.topics.size > 0
      ? new Promise<void>((resolve, reject) => {
        this.#startupReject = reject;
        this.#startupResolve = resolve;
      })
      : undefined;
    // A status-only telemetry command can reach onUnknownCommand() while
    // updateRoutes() (or its retry backoff) is still pending, rejecting this
    // promise before the await below attaches a rejection handler. Under
    // Node.js's default unhandled-rejection behavior that terminates the
    // process even though startup() would surface the error to its caller,
    // so attach a no-op handler immediately; the await below still observes
    // the error and propagates it to the caller.
    void firstSettingsPromise?.catch(() => undefined);

    try {
      // Fetch topic route with retry mechanism (align with Java client)
      const maxAttempts = 3;
      let fetched = false;
      let lastError: Error | undefined;
      for (let attempt = 1; attempt <= maxAttempts; attempt++) {
        try {
          await this.updateRoutes();
          this.logger.info('Fetch topic route successfully during startup, clientId=%s, attempt=%d',
            this.clientId, attempt);
          fetched = true;
          break;
        } catch (e) {
          lastError = e as Error;
          // Not-found errors will never succeed on retry — fail fast, aligned
          // with the Java client which surfaces NotFoundException immediately.
          if (e instanceof NotFoundException) {
            throw e;
          }
          if (attempt < maxAttempts) {
            const backoffMs = 1000 * attempt; // Simple linear backoff: 1s, 2s, 3s
            this.logger.warn('Fetch topic route failed during startup, will retry, clientId=%s, attempt=%d/%d, error=%s, backoff=%dms',
              this.clientId, attempt, maxAttempts, e instanceof Error ? e.message : String(e), backoffMs);
            await this.sleep(backoffMs);
          } else {
            this.logger.error('Fetch topic route failed after %d attempts, clientId=%s, error=%s',
              maxAttempts, this.clientId, e instanceof Error ? e.message : String(e));
          }
        }
      }

      // Every topic must be routable, mirroring Java ClientImpl#startUp which fails
      // after the last attempt even if some topics were fetched successfully.
      if (!fetched) {
        throw new Error(`Failed to fetch topic routes after ${maxAttempts} attempts`, { cause: lastError });
      }

      this.logger.info('Topic routes updated, clientId=%s', this.clientId);
      // update topic route every 30s
      this.#timers.push(setInterval(async () => {
        try {
          await this.updateRoutes();
        } catch (e) {
          this.logger.error('Failed to update routes periodically, clientId=%s, error=%s',
            this.clientId, e instanceof Error ? e.message : String(e));
        }
      }, 30000));

      // sync settings every 5m
      this.#timers.push(setInterval(async () => {
        try {
          this.#syncSettings();
        } catch (e) {
          this.logger.error('Failed to sync settings, clientId=%s, error=%s',
            this.clientId, e instanceof Error ? e.message : String(e));
        }
      }, 5 * 60000));

      // heartbeat every 10s
      this.#timers.push(setInterval(async () => {
        this.doHeartbeat();
      }, 10000));

      if (firstSettingsPromise) {
        this.logger.info('Waiting for first onSettingsCommand, clientId=%s, timeout=%dms',
          this.clientId, this.firstSettingsTimeoutMs);
        await this.#awaitFirstSettings(firstSettingsPromise);
        this.logger.info('Received first onSettingsCommand, clientId=%s', this.clientId);
      }
      this.#running = true;
    } finally {
      // Never leave the resolvers dangling across exits: on the early-throw
      // (route fetch failure) and first-settings rejection paths they would
      // otherwise settle an abandoned promise long after startup is over.
      this.#startupReject = undefined;
      this.#startupResolve = undefined;
    }
  }

  isRunning(): boolean {
    return this.#running;
  }

  /**
   * Bound the wait for the first server-pushed Settings command so a silent
   * remote makes startup() reject with a clear error instead of hanging
   * forever; the rejection also triggers the startup cleanup path.
   */
  async #awaitFirstSettings(firstSettingsPromise: Promise<void>): Promise<void> {
    let timer: NodeJS.Timeout | undefined;
    try {
      const timeoutPromise = new Promise<never>((_, reject) => {
        timer = setTimeout(() => reject(new Error(
          `Timed out waiting for the first settings command within ${this.firstSettingsTimeoutMs}ms, ` +
          `clientId=${this.clientId}`,
        )), this.firstSettingsTimeoutMs);
      });
      await Promise.race([ firstSettingsPromise, timeoutPromise ]);
    } finally {
      if (timer) {
        clearTimeout(timer);
      }
    }
  }

  protected sleep(ms: number): Promise<void> {
    return new Promise(resolve => setTimeout(resolve, ms));
  }

  async shutdown() {
    this.logger.info('Begin to shutdown the rocketmq client, clientId=%s', this.clientId);
    this.#running = false;

    // 1. Clear all timers
    while (this.#timers.length > 0) {
      const timer = this.#timers.pop();
      if (timer) {
        clearInterval(timer);
      }
    }

    // 2. Notify server termination
    await this.#notifyClientTermination();

    // 3. Release all telemetry sessions
    this.logger.info('Begin to release all telemetry sessions, clientId=%s', this.clientId);
    this.#releaseTelemetrySessions();
    this.logger.info('Release all telemetry sessions successfully, clientId=%s', this.clientId);

    // 4. Close RPC connections
    this.rpcClientManager.close();

    // 4.5 Close the metrics export pipeline (flushes pending exports and releases
    // the OTLP/gRPC channel). Mirrors ClientImpl#shutdown's meter manager close.
    await this.clientMeterManager.shutdown();

    // 5. Clear caches
    this.topicRouteCache.clear();
    this.inflightRouteFutures.clear();
    this.isolated.clear();

    this.logger.info('Shutdown the rocketmq client successfully, clientId=%s', this.clientId);
    // The default logger is shared by the process and an injected logger is owned
    // by the caller, so the client closes neither; late callbacks may still log.
  }

  /**
   * Send one heartbeat round to every route endpoint, mirroring Java
   * ClientImpl#doHeartbeat. TypeScript-private (not #private) so regression
   * tests can invoke it through a cast; it stays invisible on the public API
   * surface (.d.ts exposes it as private and subclasses cannot access it).
   */
  private async doHeartbeat() {
    try {
      const request = this.wrapHeartbeatRequest();
      const endpointsList = this.getTotalRouteEndpoints();
      if (endpointsList.length === 0) {
        debug('No endpoints available for heartbeat, clientId=%s', this.clientId);
        return;
      }
      // Send heartbeats concurrently so a slow endpoint does not block the others.
      await Promise.all(endpointsList.map(endpoints => this.#heartbeat(endpoints, request)));
    } catch (e) {
      this.logger.error('Unexpected error in heartbeat, clientId=%s, error=%s',
        this.clientId, e instanceof Error ? e.message : String(e));
    }
  }

  async #heartbeat(endpoints: Endpoints, request: HeartbeatRequest) {
    try {
      const response = await this.rpcClientManager.heartbeat(endpoints, request, this.requestTimeout);
      // Business-level errors (e.g. UNRECOGNIZED_CLIENT_TYPE when the
      // remote no longer holds this client's settings) arrive as normal
      // gRPC responses; without this check the client stays blind to
      // settings loss and never re-registers. Mirrors Java
      // ClientImpl#doHeartbeat which checks the response status.
      StatusChecker.check(response.getStatus()?.toObject(), getRequestId(response));
      // Heartbeat succeeded: the remote is reachable again, so rejoin any
      // isolated endpoints (mirrors Java ClientImpl#doHeartbeat).
      if (this.isolated.delete(endpoints.facade)) {
        this.logger.info('Isolated endpoints rejoined after successful heartbeat, endpoints=%s, clientId=%s',
          endpoints.facade, this.clientId);
      }
      this.#heartbeatFailureCounts.delete(endpoints.facade);
    } catch (e) {
      // Log but don't throw - heartbeat is best-effort
      this.logger.warn('Heartbeat failed for endpoints=%s, clientId=%s, error=%s',
        endpoints.facade, this.clientId, e instanceof Error ? e.message : String(e));
      this.#onHeartbeatFailure(endpoints);
    }
  }

  /**
   * Handle a heartbeat failure: after consecutive failures, rebuild the transport
   * layer for the affected endpoints (evict the stale RpcClient channel and refresh
   * the telemetry session), throttled by a per-endpoints cooldown.
   */
  #onHeartbeatFailure(endpoints: Endpoints) {
    const failureCount = (this.#heartbeatFailureCounts.get(endpoints.facade) ?? 0) + 1;
    this.#heartbeatFailureCounts.set(endpoints.facade, failureCount);
    if (failureCount < HEARTBEAT_TRANSPORT_RECOVERY_THRESHOLD) {
      return;
    }
    const now = Date.now();
    if (now - (this.#lastTransportRecoveryTimes.get(endpoints.facade) ?? 0) < TRANSPORT_RECOVERY_COOLDOWN) {
      debug('Transport recovery throttled by cooldown, endpoints=%s, clientId=%s',
        endpoints.facade, this.clientId);
      return;
    }
    this.#lastTransportRecoveryTimes.set(endpoints.facade, now);
    this.logger.warn('Consecutive heartbeat failures detected, rebuilding transport layer, endpoints=%s, failureCount=%d, clientId=%s',
      endpoints.facade, failureCount, this.clientId);
    // 1. Evict the possibly stale RpcClient so a fresh channel is established on next use.
    try {
      this.rpcClientManager.evict(endpoints);
    } catch (e) {
      this.logger.warn('Failed to evict rpc client, endpoints=%s, clientId=%s, error=%s',
        endpoints.facade, this.clientId, e instanceof Error ? e.message : String(e));
    }
    // 2. Release and drop the telemetry session, then eagerly rebuild it to re-sync settings.
    const session = this.#telemetrySessions.get(endpoints.facade);
    if (session) {
      session.release();
      this.#telemetrySessions.delete(endpoints.facade);
    }
    try {
      this.getTelemetrySession(endpoints).syncSettings();
    } catch (e) {
      this.logger.warn('Failed to rebuild telemetry session, endpoints=%s, clientId=%s, error=%s',
        endpoints.facade, this.clientId, e instanceof Error ? e.message : String(e));
    }
  }

  #getTotalRouteEndpointsMap() {
    const endpointsMap = new Map<string, Endpoints>();
    for (const topicRoute of this.topicRouteCache.values()) {
      for (const endpoints of topicRoute.getTotalEndpoints()) {
        endpointsMap.set(endpoints.facade, endpoints);
      }
    }
    return endpointsMap;
  }

  protected getTotalRouteEndpoints() {
    const endpointsMap = this.#getTotalRouteEndpointsMap();
    return Array.from(endpointsMap.values());
  }

  protected findNewRouteEndpoints(endpointsList: Endpoints[]) {
    const endpointsMap = this.#getTotalRouteEndpointsMap();
    const newEndpoints: Endpoints[] = [];
    for (const endpoints of endpointsList) {
      if (!endpointsMap.has(endpoints.facade)) {
        newEndpoints.push(endpoints);
      }
    }
    return newEndpoints;
  }

  protected async updateRoutes() {
    for (const topic of this.topics) {
      await this.#fetchTopicRoute(topic);
    }
  }

  protected async getRouteData(topic: string): Promise<TopicRouteData> {
    // Check cache first
    const cached = this.topicRouteCache.get(topic);
    if (cached) {
      return cached;
    }

    // Check if there's an in-flight request for this topic
    const inFlight = this.inflightRouteFutures.get(topic);
    if (inFlight) {
      debug('Reusing in-flight route query for topic=%s', topic);
      return inFlight;
    }

    // Add topic to topics set
    this.topics.add(topic);

    // Create new route query and cache the promise
    const future = this.#fetchTopicRoute(topic);
    this.inflightRouteFutures.set(topic, future);

    try {
      const result = await future;
      return result;
    } finally {
      // Clean up in-flight cache after completion (success or failure)
      this.inflightRouteFutures.delete(topic);
    }
  }

  async #fetchTopicRoute(topic: string) {
    const req = new QueryRouteRequest();
    req.setTopic(createResource(topic, this.namespace));
    req.setEndpoints(this.endpoints.toProtobuf());

    try {
      const response = await this.rpcClientManager.queryRoute(this.endpoints, req, this.requestTimeout);
      StatusChecker.check(response.getStatus()?.toObject(), getRequestId(response));
      const topicRouteData = new TopicRouteData(response.getMessageQueuesList());
      const newEndpoints = this.findNewRouteEndpoints(topicRouteData.getTotalEndpoints());
      for (const endpoints of newEndpoints) {
        // sync current settings to new endpoints
        this.getTelemetrySession(endpoints).syncSettings();
      }
      this.topicRouteCache.set(topic, topicRouteData);
      this.onTopicRouteDataUpdate(topic, topicRouteData);
      debug('fetchTopicRoute topic=%o topicRouteData=%j', topic, topicRouteData);
      return topicRouteData;
    } catch (e) {
      const error = e instanceof Error ? e : new Error(String(e));
      this.logger.error('Failed to fetch topic route, clientId=%s, topic=%s, endpoints=%s, error=%s',
        this.clientId, topic, this.endpoints.facade, error.message);
      throw error;
    }
  }

  #syncSettings() {
    const command = this.settingsCommand();
    for (const endpoints of this.getTotalRouteEndpoints()) {
      this.telemetry(endpoints, command);
    }
  }

  settingsCommand() {
    const command = new TelemetryCommand();
    const settings = this.getSettings().toProtobuf();
    for (const [ key, value ] of this.#clientProperties) {
      settings.getClientPropertiesMap().set(key, value);
    }
    command.setSettings(settings);
    return command;
  }

  getTelemetrySession(endpoints: Endpoints) {
    let session = this.#telemetrySessions.get(endpoints.facade);
    if (!session) {
      session = new TelemetrySession(this, endpoints, this.logger);
      this.#telemetrySessions.set(endpoints.facade, session);
    }
    return session;
  }

  createTelemetryStream(endpoints: Endpoints) {
    const metadata = this.getRequestMetadata();
    return this.rpcClientManager.telemetry(endpoints, metadata);
  }

  telemetry(endpoints: Endpoints, command: TelemetryCommand) {
    this.getTelemetrySession(endpoints).write(command);
  }

  getRequestMetadata() {
    // https://github.com/apache/rocketmq-clients/blob/master/docs/transport.md
    // Transport Header
    const metadata = new Metadata();
    // version of protocol
    metadata.set('x-mq-protocol', 'v2');
    // client unique identifier: mbp@78774@2@3549a8wsr
    metadata.set('x-mq-client-id', this.clientId);
    // current timestamp: 20210309T195445Z, DATE_TIME_FORMAT = "yyyyMMdd'T'HHmmss'Z'"
    const dateTime = getRequestDateTime();
    metadata.set('x-mq-date-time', dateTime);
    // request id for each gRPC header: f122a1e0-dbcf-4ca4-9db7-221903354be7
    metadata.set('x-mq-request-id', randomUUID());
    // language of client
    // FIXME: java.lang.IllegalArgumentException: No enum constant org.apache.rocketmq.remoting.protocol.LanguageCode.nodejs
    // https://github.com/apache/rocketmq/blob/master/remoting/src/main/java/org/apache/rocketmq/remoting/protocol/LanguageCode.java
    metadata.set('x-mq-language', 'HTTP');
    // version of client
    metadata.set('x-mq-client-version', UserAgent.INSTANCE.version);
    if (this.namespace) {
      metadata.set('x-mq-namespace', this.namespace);
    }
    if (this.#sessionCredentials) {
      if (this.#sessionCredentials.securityToken) {
        metadata.set('x-mq-session-token', this.#sessionCredentials.securityToken);
      }
      const signature = sign(this.#sessionCredentials.accessSecret, dateTime);
      const authorization = `MQv2-HMAC-SHA1 Credential=${this.#sessionCredentials.accessKey}, SignedHeaders=x-mq-date-time, Signature=${signature}`;
      metadata.set('authorization', authorization);
    }
    return metadata;
  }

  /**
   * Consumer group of this client, used as a metric attribute for consumer
   * histograms/gauges. Producers have no consumer group, so the base
   * implementation returns undefined; Consumer overrides this.
   */
  getConsumerGroup(): string | undefined {
    return undefined;
  }

  protected abstract getSettings(): Settings;

  /**
   * Wrap heartbeat request
   */
  protected abstract wrapHeartbeatRequest(): HeartbeatRequest;

  /**
   * Wrap notify client termination request.
   */
  protected abstract wrapNotifyClientTerminationRequest(): NotifyClientTerminationRequest;

  #releaseTelemetrySessions() {
    for (const session of this.#telemetrySessions.values()) {
      session.release();
    }
    this.#telemetrySessions.clear();
  }

  /**
   * Notify remote that current client is prepared to be terminated.
   *
   * Best-effort like Java ClientImpl#notifyClientTermination: a failing or
   * unreachable endpoint is only logged, so shutdown always goes on to
   * release the telemetry sessions, RPC channels and meters.
   */
  async #notifyClientTermination() {
    this.logger.info('Notify remote that client is terminated, clientId=%s', this.clientId);
    let request: NotifyClientTerminationRequest;
    try {
      request = this.wrapNotifyClientTerminationRequest();
    } catch (e) {
      this.logger.error('[Bug] Failed to wrap notify client termination request, clientId=%s, error=%s',
        this.clientId, e instanceof Error ? e.message : String(e));
      return;
    }
    const endpointsList = this.getTotalRouteEndpoints();
    const results = await Promise.allSettled(endpointsList.map(endpoints =>
      this.rpcClientManager.notifyClientTermination(endpoints, request, this.requestTimeout)));
    results.forEach((result, i) => {
      if (result.status === 'rejected') {
        const e = result.reason;
        this.logger.warn('Failed to notify remote that client is terminated, clientId=%s, endpoints=%s, error=%s',
          this.clientId, endpointsList[i].facade, e instanceof Error ? e.message : String(e));
      }
    });
  }

  // eslint-disable-next-line @typescript-eslint/no-unused-vars
  protected onTopicRouteDataUpdate(_topic: string, _topicRouteData: TopicRouteData) {
    // sub class can monitor topic route data change here
  }

  onUnknownCommand(endpoints: Endpoints, status: Status.AsObject) {
    try {
      StatusChecker.check(status, getRequestId(status));
    } catch (err) {
      this.logger.error('Get error status from telemetry session, status=%j, endpoints=%j, clientId=%s',
        status, endpoints, this.clientId);
      this.#startupReject && this.#startupReject(err as ClientException);
    }
  }

  onSettingsCommand(_endpoints: Endpoints, settings: SettingsPB) {
    this.logger.info('Received settings command, clientId=%s, settings=%j',
      this.clientId, settings.toObject());
    const metric = new Metric(settings.getMetric());
    this.clientMeterManager.reset(metric);
    this.getSettings().sync(settings);
    this.logger.info('Sync settings=%j, clientId=%s', this.getSettings(), this.clientId);
    this.#startupResolve && this.#startupResolve();
  }

  onRecoverOrphanedTransactionCommand(_endpoints: Endpoints, command: RecoverOrphanedTransactionCommand) {
    // The base client does not support transactions; subclasses (e.g. Producer) override
    // this method to recover orphaned transactional messages. Mirroring the Java client
    // (ClientImpl#onRecoverOrphanedTransactionCommand), no reply is sent back to remote.
    this.logger.warn('Ignore orphaned transaction recovery command from remote, which is not expected, clientId=%s, command=%j',
      this.clientId, command.toObject());
  }

  onVerifyMessageCommand(endpoints: Endpoints, command: VerifyMessageCommand) {
    const obj = command.toObject();
    this.logger.warn('Ignore verify message command from remote, which is not expected, clientId=%s, command=%j',
      this.clientId, obj);
    // Respond with VerifyMessageResult carrying the same nonce, mirroring the Java
    // client (BaseClient#onVerifyMessageCommand), instead of echoing the command.
    const telemetryCommand = new TelemetryCommand();
    telemetryCommand.setStatus(new Status().setCode(Code.NOT_IMPLEMENTED));
    telemetryCommand.setVerifyMessageResult(new VerifyMessageResult().setNonce(obj.nonce));
    this.telemetry(endpoints, telemetryCommand);
  }

  /**
   * Handle the notify-unsubscribe-lite command sent by remote when a lite topic
   * subscription must be dropped (e.g. quota violation or administrative action).
   *
   * The base client ignores it, mirroring Java ClientImpl#onNotifyUnsubscribeLiteCommand;
   * lite consumers override it to drive their lite subscription manager.
   */
  onNotifyUnsubscribeLiteCommand(endpoints: Endpoints, command: NotifyUnsubscribeLiteCommand) {
    this.logger.warn('Ignore notify unsubscribe lite command from remote, which is not expected, clientId=%s, endpoints=%s, command=%j',
      this.clientId, endpoints.facade, command.toObject());
  }

  onPrintThreadStackTraceCommand(endpoints: Endpoints, command: PrintThreadStackTraceCommand) {
    const obj = command.toObject();
    this.logger.info('Received print thread stack trace command from remote, clientId=%s, command=%j',
      this.clientId, obj);
    const telemetryCommand = new TelemetryCommand();
    telemetryCommand.setThreadStackTrace(new ThreadStackTrace()
      .setThreadStackTrace(this.#buildProcessDiagnostics())
      .setNonce(obj.nonce));
    telemetryCommand.setStatus(new Status().setCode(Code.OK));
    this.telemetry(endpoints, telemetryCommand);
  }

  /**
   * Build Node.js process diagnostics in place of Java-style thread stack traces.
   * Java sends per-thread stacks via ThreadMXBean; Node.js is single-threaded per
   * process, so we expose the closest equivalent runtime snapshot.
   */
  #buildProcessDiagnostics(): string {
    const mem = process.memoryUsage();
    const formatBytes = (bytes: number) => `${(bytes / 1024 / 1024).toFixed(2)}MB`;
    const lines = [
      `Process: pid=${process.pid}, node=${process.version}, platform=${process.platform}, arch=${process.arch}`,
      `Uptime: ${process.uptime().toFixed(3)}s`,
      `Memory: rss=${formatBytes(mem.rss)}, heapUsed=${formatBytes(mem.heapUsed)}, ` +
        `heapTotal=${formatBytes(mem.heapTotal)}, external=${formatBytes(mem.external)}, ` +
        `arrayBuffers=${formatBytes(mem.arrayBuffers)}`,
    ];
    try {
      const activeHandles = (process as unknown as { _getActiveHandles?: () => object[] })._getActiveHandles?.() ?? [];
      lines.push(`Active handles: ${activeHandles.length}`);
      for (const handle of activeHandles.slice(0, 20)) {
        const name = handle?.constructor?.name ?? typeof handle;
        lines.push(`  - ${name}`);
      }
    } catch {
      // active handles are best-effort
    }
    return lines.join('\n');
  }

  // eslint-disable-next-line @typescript-eslint/no-unused-vars
  onReconnectEndpointsCommand(endpoints: Endpoints, _command: ReconnectEndpointsCommand) {
    this.logger.info('Received reconnect endpoints command from remote, will refresh telemetry session, endpoints=%s, clientId=%s',
      endpoints, this.clientId);
    // Refresh the telemetry session to use the latest endpoints
    const session = this.getTelemetrySession(endpoints);
    session.refresh();
  }

  /**
   * Get the endpoints of this client.
   *
   * @return The endpoints
   */
  getEndpoints(): Endpoints {
    return this.endpoints;
  }

  /**
   * Add a message interceptor to the client. Interceptors can only be registered
   * before the client is running, mirroring Java ClientImpl#addMessageInterceptor.
   */
  addMessageInterceptor(messageInterceptor: MessageInterceptor) {
    if (this.isRunning()) {
      this.logger.warn('Message interceptor can only be added before the client is running, ignore it, clientId=%s',
        this.clientId);
      return;
    }
    this.#compositedMessageInterceptor.addInterceptor(messageInterceptor);
  }

  /**
   * Invoke the interceptor chain before a hook point is executed.
   */
  doBefore(context: MessageInterceptorContext, generalMessages: GeneralMessage[]) {
    try {
      this.#compositedMessageInterceptor.doBefore(context, generalMessages);
    } catch (t) {
      // Should never reach here, the composite interceptor guards each interceptor.
      this.logger.error('[Bug] Exception raised while handling messages, clientId=%s, error=%s',
        this.clientId, t);
    }
  }

  /**
   * Invoke the interceptor chain after a hook point is executed.
   */
  doAfter(context: MessageInterceptorContext, generalMessages: GeneralMessage[]) {
    try {
      this.#compositedMessageInterceptor.doAfter(context, generalMessages);
    } catch (t) {
      // Should never reach here, the composite interceptor guards each interceptor.
      this.logger.error('[Bug] Exception raised while handling messages, clientId=%s, error=%s',
        this.clientId, t);
    }
  }

  /**
   * Get the RPC client manager.
   *
   * @return The RPC client manager
   */
  getRpcClientManager(): RpcClientManager {
    return this.rpcClientManager;
  }
}
