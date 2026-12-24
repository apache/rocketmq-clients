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

package golang

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/apache/rocketmq-clients/golang/v5/credentials"
	v2 "github.com/apache/rocketmq-clients/golang/v5/protocol/v2"
	"github.com/stretchr/testify/assert"
)

func TestValidateClientProperties(t *testing.T) {
	t.Run("copies valid properties", func(t *testing.T) {
		input := map[string]string{"app": "checkout", "region": "cn"}
		copied, err := validateClientProperties(input)
		assert.NoError(t, err)
		input["app"] = "changed"
		assert.Equal(t, "checkout", copied["app"])
	})

	t.Run("validates entry constraints", func(t *testing.T) {
		tests := []struct {
			name string
			data map[string]string
		}{
			{"empty key", map[string]string{"": "value"}},
			{"long key", map[string]string{strings.Repeat("a", 65): "value"}},
			{"invalid key", map[string]string{"1app": "value"}},
			{"reserved key", map[string]string{"rocketmq.internal": "value"}},
			{"long value", map[string]string{"app": strings.Repeat("x", 257)}},
			{"too many entries", map[string]string{
				"key0": "x", "key1": "x", "key2": "x", "key3": "x",
				"key4": "x", "key5": "x", "key6": "x", "key7": "x",
				"key8": "x", "key9": "x", "key10": "x", "key11": "x",
				"key12": "x", "key13": "x", "key14": "x", "key15": "x",
				"key16": "x", "key17": "x", "key18": "x", "key19": "x",
				"key20": "x", "key21": "x", "key22": "x", "key23": "x",
				"key24": "x", "key25": "x", "key26": "x", "key27": "x",
				"key28": "x", "key29": "x", "key30": "x", "key31": "x",
				"key32": "x",
			}},
		}
		for _, test := range tests {
			t.Run(test.name, func(t *testing.T) {
				_, err := validateClientProperties(test.data)
				assert.Error(t, err)
			})
		}
	})

	t.Run("validates serialized size", func(t *testing.T) {
		input := make(map[string]string, 16)
		for i := 0; i < 16; i++ {
			input[fmt.Sprintf("key%d", i)] = strings.Repeat("x", 256)
		}
		_, err := validateClientProperties(input)
		assert.Error(t, err)
	})

	t.Run("uses UTF-16 code units for value length", func(t *testing.T) {
		_, err := validateClientProperties(map[string]string{"app": strings.Repeat("😀", 128)})
		assert.NoError(t, err)

		_, err = validateClientProperties(map[string]string{"app": strings.Repeat("😀", 129)})
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "UTF-16 code units")
	})

	t.Run("rejects invalid UTF-8", func(t *testing.T) {
		_, err := validateClientProperties(map[string]string{"app": string([]byte{0xff})})
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "valid UTF-8")
	})
}

func TestClientPropertiesAreReportedInSettings(t *testing.T) {
	input := map[string]string{"app": "checkout", "region": "cn"}
	cli, err := NewClientConcrete(&Config{
		Endpoint:         "127.0.0.1:8081",
		Credentials:      &credentials.SessionCredentials{},
		ClientProperties: input,
	})
	assert.NoError(t, err)
	cli.settings = &simpleConsumerSettings{
		clientId:       cli.clientID,
		endpoints:      cli.accessPoint,
		clientType:     v2.ClientType_SIMPLE_CONSUMER,
		requestTimeout: time.Second,
	}
	input["app"] = "changed"
	settings := cli.getSettingsCommand().GetSettings()
	assert.Equal(t, "checkout", settings.GetClientProperties()["app"])
	assert.Equal(t, "cn", settings.GetClientProperties()["region"])
}
