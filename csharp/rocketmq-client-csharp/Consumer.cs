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

using System;
using System.Collections.Generic;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Text.RegularExpressions;
using System.Threading.Tasks;
using Google.Protobuf.WellKnownTypes;
using Org.Apache.Rocketmq.Error;
using Proto = Apache.Rocketmq.V2;

[assembly: InternalsVisibleTo("tests")]
[assembly: InternalsVisibleTo("DynamicProxyGenAssembly2")]
namespace Org.Apache.Rocketmq
{
    public abstract class Consumer : Client
    {
        internal static readonly Regex ConsumerGroupRegex = new Regex("^[%a-zA-Z0-9_-]+$");
        protected readonly string ConsumerGroup;

        protected Consumer(ClientConfig clientConfig, string consumerGroup) : base(
            clientConfig)
        {
            ConsumerGroup = consumerGroup;
        }

        /// <summary>
        /// Check if this is a lite consumer (LitePushConsumer or LiteSimpleConsumer).
        /// Note: This method checks the settings ClientType to determine if it's a lite consumer.
        /// </summary>
        /// <returns>True if this is a lite consumer, false otherwise.</returns>
        public bool IsLiteConsumer()
        {
            var settings = GetSettings();
            return settings is LitePushSubscriptionSettings || settings is LiteSimpleSubscriptionSettings;
        }

        /// <summary>
        /// Check if the consumer is running.
        /// </summary>
        internal virtual void CheckRunning()
        {
            if (State != State.Running)
            {
                throw new InvalidOperationException("Consumer is not running");
            }
        }

        /// <summary>
        /// Get the request timeout from client config.
        /// </summary>
        internal TimeSpan GetRequestTimeout()
        {
            return ClientConfig.RequestTimeout;
        }

        /// <summary>
        /// Get the namespace from client config.
        /// </summary>
        internal string Namespace => ClientConfig.Namespace;

        /// <summary>
        /// Sync lite subscription with the server, shared by all lite consumers.
        ///
        /// The broker sends the unsubscribe notification back to the proxy that reported the sync, and
        /// only a proxy holding the telemetry stream can deliver it, so the sync reports to route
        /// endpoints, which always hold a session, and fails when none is available.
        /// </summary>
        internal async Task<Proto.SyncLiteSubscriptionResponse> SyncLiteSubscription(
            Proto.SyncLiteSubscriptionRequest request, TimeSpan timeout)
        {
            var routeEndpoints = GetTotalRouteEndpoints();
            if (routeEndpoints.Count == 0)
            {
                throw new InternalErrorException("no route endpoint is available for lite subscription sync");
            }

            Proto.SyncLiteSubscriptionResponse response = null;
            foreach (var endpoints in routeEndpoints)
            {
                var invocation = await ClientManager.SyncLiteSubscription(endpoints, request, timeout);
                response = invocation.Response;
                StatusChecker.Check(response.Status, request, "");
            }

            return response;
        }

        /// <summary>
        /// Get client type for this consumer instance.
        /// Subclasses should override this to return their specific client type.
        /// </summary>
        /// <returns>The client type.</returns>
        protected virtual ClientType GetClientType()
        {
            // Default implementation, subclasses should override
            return ClientType.PushConsumer;
        }

        internal async Task<ReceiveMessageResult> ReceiveMessage(Proto.ReceiveMessageRequest request, MessageQueue mq,
            TimeSpan awaitDuration)
        {
            var tolerance = ClientConfig.RequestTimeout;
            var timeout = tolerance.Add(awaitDuration);
            var invocation = await ClientManager.ReceiveMessage(mq.Broker.Endpoints, request, timeout);
            var status = new Proto.Status
            {
                Code = Proto.Code.InternalServerError,
                Message = "Status was not set by server"
            };
            var messageList = new List<Proto.Message>();
            foreach (var entry in invocation.Response)
            {
                switch (entry.ContentCase)
                {
                    case Proto.ReceiveMessageResponse.ContentOneofCase.Status:
                        status = entry.Status;
                        break;
                    case Proto.ReceiveMessageResponse.ContentOneofCase.Message:
                        messageList.Add(entry.Message);
                        break;
                    case Proto.ReceiveMessageResponse.ContentOneofCase.DeliveryTimestamp:
                    case Proto.ReceiveMessageResponse.ContentOneofCase.None:
                    default:
                        break;
                }
            }

            var messages = messageList.Select(message => MessageView.FromProtobuf(message, mq)).ToList();
            StatusChecker.Check(status, request, invocation.RequestId);
            return new ReceiveMessageResult(mq.Broker.Endpoints, messages);
        }

        private static Proto.FilterExpression WrapFilterExpression(FilterExpression filterExpression)
        {
            var filterType = Proto.FilterType.Tag;
            if (ExpressionType.Sql92.Equals(filterExpression.Type))
            {
                filterType = Proto.FilterType.Sql;
            }

            return new Proto.FilterExpression
            {
                Type = filterType,
                Expression = filterExpression.Expression
            };
        }

        internal Proto.ReceiveMessageRequest WrapReceiveMessageRequest(int batchSize, MessageQueue mq,
            FilterExpression filterExpression, TimeSpan awaitDuration, TimeSpan invisibleDuration)
        {
            var group = new Proto.Resource
            {
                ResourceNamespace = ClientConfig.Namespace,
                Name = ConsumerGroup
            };
            return new Proto.ReceiveMessageRequest
            {
                Group = group,
                MessageQueue = mq.ToProtobuf(),
                FilterExpression = WrapFilterExpression(filterExpression),
                LongPollingTimeout = Duration.FromTimeSpan(awaitDuration),
                BatchSize = batchSize,
                AutoRenew = false,
                InvisibleDuration = Duration.FromTimeSpan(invisibleDuration)
            };
        }

        protected internal Proto.ReceiveMessageRequest WrapReceiveMessageRequest(int batchSize, MessageQueue mq,
            FilterExpression filterExpression, TimeSpan awaitDuration, string attemptId)
        {
            attemptId ??= Guid.NewGuid().ToString();
            var group = new Proto.Resource
            {
                ResourceNamespace = ClientConfig.Namespace,
                Name = ConsumerGroup
            };
            return new Proto.ReceiveMessageRequest
            {
                Group = group,
                MessageQueue = mq.ToProtobuf(),
                FilterExpression = WrapFilterExpression(filterExpression),
                LongPollingTimeout = Duration.FromTimeSpan(awaitDuration),
                BatchSize = batchSize,
                AutoRenew = true,
                AttemptId = attemptId
            };
        }
    }
}