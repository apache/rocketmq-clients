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

import java.util.Optional;
import org.apache.rocketmq.client.apis.ClientException;
import org.apache.rocketmq.client.apis.message.MessageId;

/**
 * The acknowledgement result of a single message within a batch acknowledgement.
 */
public final class AckMessageResult {
    private final MessageId messageId;
    private final int statusCode;
    // Null if the entry succeeded.
    private final ClientException exception;

    public AckMessageResult(MessageId messageId, int statusCode, ClientException exception) {
        this.messageId = messageId;
        this.statusCode = statusCode;
        this.exception = exception;
    }

    public MessageId getMessageId() {
        return messageId;
    }

    /**
     * The status code is numeric because the client API does not depend on the protocol buffer types.
     */
    public int getStatusCode() {
        return statusCode;
    }

    public boolean isSuccess() {
        return exception == null;
    }

    public Optional<ClientException> getException() {
        return Optional.ofNullable(exception);
    }
}
