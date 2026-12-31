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
import static org.junit.Assert.assertThrows;

import apache.rocketmq.v2.AckMessageEntry;
import apache.rocketmq.v2.AckMessageRequest;
import apache.rocketmq.v2.AckMessageResponse;
import apache.rocketmq.v2.AckMessageResultEntry;
import apache.rocketmq.v2.Code;
import apache.rocketmq.v2.Digest;
import apache.rocketmq.v2.DigestType;
import apache.rocketmq.v2.Encoding;
import apache.rocketmq.v2.Message;
import apache.rocketmq.v2.MessageType;
import apache.rocketmq.v2.ReceiveMessageRequest;
import apache.rocketmq.v2.ReceiveMessageResponse;
import apache.rocketmq.v2.Resource;
import apache.rocketmq.v2.Status;
import apache.rocketmq.v2.SyncLiteSubscriptionRequest;
import apache.rocketmq.v2.SyncLiteSubscriptionResponse;
import apache.rocketmq.v2.SystemProperties;
import apache.rocketmq.v2.TelemetryCommand;
import com.google.protobuf.ByteString;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import org.apache.rocketmq.client.apis.ClientConfiguration;
import org.apache.rocketmq.client.apis.ClientException;
import org.apache.rocketmq.client.apis.ClientServiceProvider;
import org.apache.rocketmq.client.apis.consumer.AckMessageResult;
import org.apache.rocketmq.client.apis.consumer.LiteSimpleConsumer;
import org.apache.rocketmq.client.apis.message.MessageView;
import org.apache.rocketmq.client.java.exception.BadRequestException;
import org.apache.rocketmq.client.java.exception.InternalErrorException;
import org.apache.rocketmq.client.java.exception.UnauthorizedException;
import org.apache.rocketmq.client.java.message.MessageIdCodec;
import org.apache.rocketmq.test.server.BaseMockServerImpl;
import org.apache.rocketmq.test.server.GrpcServerIntegrationTest;
import org.junit.Before;
import org.junit.Test;

public class LiteAckAsyncIntegrationTest extends GrpcServerIntegrationTest {
    private final String topic = "topic";
    private final String liteTopic = "lite-topic";
    private final String consumerGroup = "lite-consumer-group";
    private MockServerImpl serverImpl;

    static class MockServerImpl extends BaseMockServerImpl {
        public final List<AckMessageRequest> ackRequests = new CopyOnWriteArrayList<>();
        public final List<SyncLiteSubscriptionRequest> syncRequests = new CopyOnWriteArrayList<>();
        private final String liteTopic;
        private final AtomicBoolean messageDelivered = new AtomicBoolean(false);
        private volatile Function<AckMessageRequest, AckMessageResponse> ackReply;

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
                for (int i = 0; i < request.getBatchSize(); i++) {
                    responseObserver.onNext(ReceiveMessageResponse.newBuilder().setMessage(mockMessage(i)).build());
                }
            }
            responseObserver.onCompleted();
        }

        @Override
        public void ackMessage(AckMessageRequest request, StreamObserver<AckMessageResponse> responseObserver) {
            ackRequests.add(request);
            final Function<AckMessageRequest, AckMessageResponse> reply = ackReply;
            if (reply == null) {
                super.ackMessage(request, responseObserver);
                return;
            }
            try {
                responseObserver.onNext(reply.apply(request));
                responseObserver.onCompleted();
            } catch (StatusRuntimeException e) {
                responseObserver.onError(e);
            }
        }

        private String liteTopic(int index) {
            return index == 0 ? liteTopic : liteTopic + "-" + index;
        }

        private Message mockMessage(int index) {
            final Digest digest = Digest.newBuilder().setType(DigestType.CRC32).setChecksum("9EF61F95").build();
            final SystemProperties systemProperties = SystemProperties.newBuilder()
                .setMessageType(MessageType.NORMAL)
                .setMessageId(MessageIdCodec.getInstance().nextMessageId().toString())
                .setBornHost("127.0.0.1")
                .setBodyDigest(digest)
                .setBodyEncoding(Encoding.IDENTITY)
                .setReceiptHandle("receipt-handle-" + index)
                .setLiteTopic(liteTopic(index))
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

    private LiteSimpleConsumer newConsumer() throws ClientException {
        final ClientServiceProvider provider = ClientServiceProvider.loadService();
        final ClientConfiguration clientConfiguration = ClientConfiguration.newBuilder()
            .setEndpoints(serverImpl.getLocalEndpoints())
            .setRequestTimeout(Duration.ofSeconds(3))
            .build();
        return provider.newLiteSimpleConsumerBuilder()
            .setClientConfiguration(clientConfiguration)
            .setConsumerGroup(consumerGroup)
            .bindTopic(topic)
            .setAwaitDuration(Duration.ofSeconds(1))
            .build();
    }

    @Test
    public void testBatchAckAsyncSendsOneRequest() throws Exception {
        assertBatchAck(false);
    }

    @Test
    public void testBatchAckReturnsPartialFailure() throws Exception {
        assertBatchAck(true);
    }

    private void assertBatchAck(boolean rejectMiddle) throws Exception {
        final Code middle = rejectMiddle ? Code.INVALID_RECEIPT_HANDLE : Code.OK;
        final Code status = rejectMiddle ? Code.MULTIPLE_RESULTS : Code.OK;
        final List<AckMessageResult> results = batchAck(
            request -> ackResponse(request, status, Code.OK, middle, Code.OK).build(), rejectMiddle);
        assertThat(results).hasSize(3);
        assertThat(serverImpl.ackRequests).hasSize(1);
        final AckMessageRequest request = serverImpl.ackRequests.get(0);
        assertThat(request.getGroup().getName()).isEqualTo(consumerGroup);
        assertThat(request.getTopic().getName()).isEqualTo(topic);
        assertThat(request.getEntriesCount()).isEqualTo(3);
        for (int i = 0; i < results.size(); i++) {
            final AckMessageEntry entry = request.getEntries(i);
            final AckMessageResult result = results.get(i);
            final Code expected = i == 1 ? middle : Code.OK;
            assertThat(entry.getLiteTopic()).isEqualTo(serverImpl.liteTopic(i));
            assertThat(entry.getReceiptHandle()).isEqualTo("receipt-handle-" + i);
            assertThat(result.getMessageId().toString()).isEqualTo(entry.getMessageId());
            assertThat(result.getStatusCode()).isEqualTo(expected.getNumber());
            assertThat(result.isSuccess()).isEqualTo(expected == Code.OK);
        }
    }

    @Test
    public void testBatchAckAsyncKeepsAllFailedEntries() throws Exception {
        final Code code = Code.INVALID_RECEIPT_HANDLE;
        final List<AckMessageResult> results = batchAck(
            request -> ackResponse(request, code, code, code, code).build(), false);
        assertThat(results).hasSize(3);
        for (AckMessageResult result : results) {
            assertThat(result.getStatusCode()).isEqualTo(code.getNumber());
            assertThat(result.getException().get()).isInstanceOf(BadRequestException.class);
        }
    }

    @Test
    public void testBatchAckPropagatesRequestRejection() {
        assertThrows(UnauthorizedException.class,
            () -> batchAck(request -> ackResponse(request, Code.UNAUTHORIZED).build(), true));
    }

    @Test
    public void testBatchAckAsyncRejectsMissingResults() {
        assertInvalidBatchReply(request -> ackResponse(request, Code.OK, Code.OK).build());
    }

    @Test
    public void testBatchAckAsyncDoesNotRetryTransportTimeout() {
        final Throwable failure = assertThrows(ExecutionException.class, () -> batchAck(request -> {
            throw io.grpc.Status.DEADLINE_EXCEEDED.asRuntimeException();
        }, false)).getCause();
        assertThat(failure).isInstanceOf(StatusRuntimeException.class);
        assertThat(((StatusRuntimeException) failure).getStatus().getCode())
            .isEqualTo(io.grpc.Status.Code.DEADLINE_EXCEEDED);
        assertThat(serverImpl.ackRequests).hasSize(1);
    }

    private void assertInvalidBatchReply(Function<AckMessageRequest, AckMessageResponse> reply) {
        assertThat(assertThrows(ExecutionException.class, () -> batchAck(reply, false)).getCause())
            .isInstanceOf(InternalErrorException.class);
    }

    private List<AckMessageResult> batchAck(Function<AckMessageRequest, AckMessageResponse> reply, boolean sync)
        throws Exception {
        serverImpl.ackReply = reply;
        try (LiteSimpleConsumer consumer = newConsumer()) {
            for (int i = 0; i < 3; i++) {
                consumer.subscribeLite(serverImpl.liteTopic(i));
            }
            final List<MessageView> messages = consumer.receive(3, Duration.ofSeconds(30));
            assertThat(messages).hasSize(3);
            return sync ? consumer.batchAck(messages) : consumer.batchAckAsync(messages).get(5, TimeUnit.SECONDS);
        }
    }

    private static AckMessageResponse.Builder ackResponse(AckMessageRequest request, Code status, Code... codes) {
        final AckMessageResponse.Builder response = AckMessageResponse.newBuilder()
            .setStatus(Status.newBuilder().setCode(status));
        for (int i = 0; i < codes.length; i++) {
            final AckMessageEntry entry = request.getEntries(i);
            response.addEntries(AckMessageResultEntry.newBuilder().setMessageId(entry.getMessageId())
                .setReceiptHandle(entry.getReceiptHandle()).setStatus(Status.newBuilder().setCode(codes[i])));
        }
        return response;
    }

    @Test
    public void testAckAsyncCompletesAndCarriesLiteTopic() throws Exception {
        final LiteSimpleConsumer consumer = newConsumer();
        try {
            consumer.subscribeLite(liteTopic);
            final List<MessageView> messages = consumer.receive(1, Duration.ofSeconds(30));
            assertThat(messages).hasSize(1);
            assertThat(messages.get(0).getLiteTopic().orElse(null)).isEqualTo(liteTopic);
            // The async ack must complete normally and reach the server with the lite topic preserved.
            consumer.ackAsync(messages.get(0)).get();
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
                assertThat(serverImpl.ackRequests).isNotEmpty();
                final AckMessageRequest request = serverImpl.ackRequests.get(0);
                assertThat(request.getGroup().getName()).isEqualTo(consumerGroup);
                assertThat(request.getEntriesCount()).isEqualTo(1);
                assertThat(request.getEntries(0).getLiteTopic()).isEqualTo(liteTopic);
            });
        } finally {
            consumer.close();
        }
    }
}