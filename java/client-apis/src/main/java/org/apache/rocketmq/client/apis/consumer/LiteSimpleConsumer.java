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

package org.apache.rocketmq.client.apis.consumer;

import java.io.Closeable;
import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import org.apache.rocketmq.client.apis.ClientException;
import org.apache.rocketmq.client.apis.message.MessageView;

/**
 * Similar to {@link SimpleConsumer}, but for lite topic.
 */
public interface LiteSimpleConsumer extends Closeable {

    /**
     * Get the load balancing group for the lite simple consumer.
     *
     * @return consumer load balancing group.
     */
    String getConsumerGroup();

    /**
     * Subscribe to a lite topic.
     * Similar to  {@link LitePushConsumer#subscribeLite(String)}
     *
     * @param liteTopic the name of the lite topic to subscribe
     * @throws ClientException if an error occurs during subscription
     */
    void subscribeLite(String liteTopic) throws ClientException;

    /**
     * Subscribe to a lite topic with consumeFromOption to specify the consume from offset.
     * Similar to  {@link LitePushConsumer#subscribeLite(String, OffsetOption)}
     *
     * @param liteTopic    the name of the lite topic to subscribe
     * @param offsetOption the consume from offset
     * @throws ClientException if an error occurs during subscription
     */
    void subscribeLite(String liteTopic, OffsetOption offsetOption) throws ClientException;

    /**
     * Unsubscribe from a lite topic.
     *
     * @param liteTopic the name of the lite topic to unsubscribe from
     * @throws ClientException if an error occurs during unsubscription
     */
    void unsubscribeLite(String liteTopic) throws ClientException;

    /**
     * Get the lite topic immutable set.
     *
     * @return lite topic immutable set.
     */
    Set<String> getLiteTopicSet();

    /**
     * Fetch messages from the server synchronously.
     * <p> This method returns immediately if there are messages available.
     * Otherwise, it will await the passed timeout. If the timeout expires, an empty list will be returned.
     *
     * @param maxMessageNum     max message num of server returned.
     * @param invisibleDuration set the invisibleDuration of messages to return from the server. These messages will be
     *                          invisible to other consumers unless timeout.
     * @return list of message view.
     */
    List<MessageView> receive(int maxMessageNum, Duration invisibleDuration) throws ClientException;

    /**
     * Ack message to server synchronously, server commit this message.
     *
     * <p>Duplicate ack request does not take effect and throw an exception.
     *
     * @param messageView special message view with handle want to ack.
     */
    void ack(MessageView messageView) throws ClientException;

    /**
     * Ack message to server asynchronously, server commit this message.
     *
     * <p>Duplicate ack request does not take effect and the returned future completes exceptionally.
     *
     * <p>The returned future is completed on an internal client executor shared with the result
     * delivery of {@link #receive(int, Duration)}. The pool is sized at
     * {@link Runtime#availableProcessors()} threads per client with an unbounded queue. Avoid
     * blocking operations in callbacks chained onto it; chain them on your own executor for heavy
     * or blocking work.
     *
     * @param messageView special message view with handle want to ack.
     * @return future of the ack request.
     */
    CompletableFuture<Void> ackAsync(MessageView messageView);

    /**
     * Ack a batch of lite messages to server synchronously, server commits these messages.
     *
     * <p>The contract is the same as {@link #batchAckAsync(List)}, except that this method blocks the calling
     * thread and parses the response on it, without occupying the client callback executor.
     *
     * @param messageViews the lite messages to ack.
     * @return the result of each message, in the order of the given messages.
     * @throws ClientException if the request fails or the response cannot be matched to the request.
     */
    List<AckMessageResult> batchAck(List<MessageView> messageViews) throws ClientException;

    /**
     * Ack a batch of lite messages to server asynchronously within a single request.
     *
     * <p>All messages must share the same topic and ack endpoints and each must carry a lite topic. The client
     * neither splits the batch nor retries it, and duplicated message views are acknowledged as they are.
     *
     * <p>Failed and succeeded entries are returned together, and the batch is not acknowledged atomically. The
     * future completes exceptionally on invalid input (unchecked {@link IllegalArgumentException} or
     * {@link IllegalStateException}), on request failure, or when response entries cannot be matched to request
     * entries by message id. The last case returns no result, so the whole batch must not be resent: the
     * acknowledged entries would be rejected as invalid receipt handles.
     *
     * <p>The future completes on the same internal client executor as {@link #ackAsync(MessageView)}, so avoid
     * blocking operations in callbacks chained onto it.
     *
     * @param messageViews the lite messages to ack.
     * @return future of the result of each message, in the order of the given messages.
     */
    CompletableFuture<List<AckMessageResult>> batchAckAsync(List<MessageView> messageViews);

    /**
     * Changes the invisible duration of a specified message synchronously.
     *
     * <p> The origin invisible duration for a message decide by ack request.
     *
     * <p>Duplicate change requests will refresh the next visible time of this message to consumers.
     *
     * @param messageView       the message view to change invisible time.
     * @param invisibleDuration new timestamp the message could be visible and re-consume which start from current time.
     */
    void changeInvisibleDuration(MessageView messageView, Duration invisibleDuration) throws ClientException;

    /**
     * Close the lite simple consumer and release all related resources.
     *
     * <p>Once lite simple consumer is closed, <strong>it could not be started once again.</strong> we maintained an FSM
     * (finite-state machine) to record the different states for each lite simple consumer.
     */
    @Override
    void close() throws IOException;
}