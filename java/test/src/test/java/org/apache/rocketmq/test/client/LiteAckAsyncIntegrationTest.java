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

package org.apache.rocketmq.test.client;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import apache.rocketmq.v2.AckMessageRequest;
import apache.rocketmq.v2.AckMessageResponse;
import apache.rocketmq.v2.Digest;
import apache.rocketmq.v2.DigestType;
import apache.rocketmq.v2.Encoding;
import apache.rocketmq.v2.Message;
import apache.rocketmq.v2.MessageType;
import apache.rocketmq.v2.ReceiveMessageRequest;
import apache.rocketmq.v2.ReceiveMessageResponse;
import apache.rocketmq.v2.Resource;
import apache.rocketmq.v2.SyncLiteSubscriptionRequest;
import apache.rocketmq.v2.SyncLiteSubscriptionResponse;
import apache.rocketmq.v2.SystemProperties;
import apache.rocketmq.v2.TelemetryCommand;
import com.google.protobuf.ByteString;
import io.grpc.stub.StreamObserver;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.rocketmq.client.apis.ClientConfiguration;
import org.apache.rocketmq.client.apis.ClientServiceProvider;
import org.apache.rocketmq.client.apis.consumer.LiteSimpleConsumer;
import org.apache.rocketmq.client.apis.message.MessageView;
import org.apache.rocketmq.client.java.message.MessageIdCodec;
import org.apache.rocketmq.test.server.BaseMockServerImpl;
import org.apache.rocketmq.test.server.GrpcServerIntegrationTest;
import org.apache.rocketmq.test.server.MockServer;
import org.junit.Before;
import org.junit.Test;

public class LiteAckAsyncIntegrationTest extends GrpcServerIntegrationTest {
    private final String topic = "topic";
    private final String liteTopic = "lite-topic";
    private final String consumerGroup = "lite-consumer-group";
    private MockServer serverImpl;

    static class MockServerImpl extends BaseMockServerImpl {
        public final List<AckMessageRequest> ackRequests = new CopyOnWriteArrayList<>();
        public final List<SyncLiteSubscriptionRequest> syncRequests = new CopyOnWriteArrayList<>();
        private final String liteTopic;
        private final AtomicBoolean messageDelivered = new AtomicBoolean(false);

        public MockServerImpl(String topic, String liteTopic) {
            super(topic);
            this.liteTopic = liteTopic;
        }

        @Override
        public void syncLiteSubscription(SyncLiteSubscriptionRequest request,
            StreamObserver<SyncLiteSubscriptionResponse> responseObserver) {
            syncRequests.add(request);
            responseObserver.onNext(SyncLiteSubscriptionResponse.newBuilder().setStatus(mockStatus).build());
            responseObserver.onCompleted();
        }

        @Override
        public StreamObserver<TelemetryCommand> telemetry(StreamObserver<TelemetryCommand> responseObserver) {
            return new StreamObserver<TelemetryCommand>() {
                @Override
                public void onNext(TelemetryCommand value) {
                    // Grant a lite subscription quota so subscribeLite passes the client-side check.
                    responseObserver.onNext(value.toBuilder().setStatus(mockStatus)
                        .setSettings(value.getSettings().toBuilder()
                            .setSubscription(value.getSettings().getSubscription().toBuilder()
                                .setLiteSubscriptionQuota(1024))).build());
                    responseObserver.onCompleted();
                }

                @Override
                public void onError(Throwable t) {
                }

                @Override
                public void onCompleted() {
                    responseObserver.onCompleted();
                }
            };
        }

        @Override
        public void receiveMessage(ReceiveMessageRequest request,
            StreamObserver<ReceiveMessageResponse> responseObserver) {
            responseObserver.onNext(ReceiveMessageResponse.newBuilder().setStatus(mockStatus).build());
            if (messageDelivered.compareAndSet(false, true)) {
                responseObserver.onNext(ReceiveMessageResponse.newBuilder().setMessage(mockMessage()).build());
            }
            responseObserver.onCompleted();
        }

        @Override
        public void ackMessage(AckMessageRequest request, StreamObserver<AckMessageResponse> responseObserver) {
            ackRequests.add(request);
            super.ackMessage(request, responseObserver);
        }

        private Message mockMessage() {
            final Digest digest = Digest.newBuilder().setType(DigestType.CRC32).setChecksum("9EF61F95").build();
            final SystemProperties systemProperties = SystemProperties.newBuilder()
                .setMessageType(MessageType.NORMAL)
                .setMessageId(MessageIdCodec.getInstance().nextMessageId().toString())
                .setBornHost("127.0.0.1")
                .setBodyDigest(digest)
                .setBodyEncoding(Encoding.IDENTITY)
                .setReceiptHandle("receipt-handle")
                .setLiteTopic(liteTopic)
                .build();
            return Message.newBuilder()
                .setTopic(Resource.newBuilder().setName(topic).build())
                .setBody(ByteString.copyFrom("foobar", StandardCharsets.UTF_8))
                .setSystemProperties(systemProperties)
                .build();
        }
    }

    @Before
    public void setUp() throws Exception {
        serverImpl = new MockServerImpl(topic, liteTopic);
        setUpServer(serverImpl, port);
        serverImpl.setPort(port);
    }

    @Test
    public void testAckAsyncCompletesAndCarriesLiteTopic() throws Exception {
        final ClientServiceProvider provider = ClientServiceProvider.loadService();
        final ClientConfiguration clientConfiguration = ClientConfiguration.newBuilder()
            .setEndpoints(serverImpl.getLocalEndpoints())
            .setRequestTimeout(Duration.ofSeconds(3))
            .build();
        final LiteSimpleConsumer consumer = provider.newLiteSimpleConsumerBuilder()
            .setClientConfiguration(clientConfiguration)
            .setConsumerGroup(consumerGroup)
            .bindTopic(topic)
            .setAwaitDuration(Duration.ofSeconds(1))
            .build();
        try {
            consumer.subscribeLite(liteTopic);
            final List<MessageView> messages = consumer.receive(1, Duration.ofSeconds(30));
            assertThat(messages).hasSize(1);
            assertThat(messages.get(0).getLiteTopic().orElse(null)).isEqualTo(liteTopic);
            // The async ack must complete normally and reach the server with the lite topic preserved.
            consumer.ackAsync(messages.get(0)).get();
            final MockServerImpl mock = (MockServerImpl) serverImpl;
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
                assertThat(mock.ackRequests).isNotEmpty();
                final AckMessageRequest request = mock.ackRequests.get(0);
                assertThat(request.getGroup().getName()).isEqualTo(consumerGroup);
                assertThat(request.getEntriesCount()).isEqualTo(1);
                assertThat(request.getEntries(0).getLiteTopic()).isEqualTo(liteTopic);
            });
        } finally {
            consumer.close();
        }
    }
}