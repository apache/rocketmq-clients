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
	"regexp"
	"sort"
	"strings"
	"unicode/utf16"
	"unicode/utf8"

	"github.com/apache/rocketmq-clients/golang/v5/credentials"
)

const (
	maxClientPropertiesEntries        = 32
	maxClientPropertyKeyLength        = 64
	maxClientPropertyValueLength      = 256
	maxClientPropertiesTotalSizeBytes = 4 * 1024
	reservedClientPropertyPrefix      = "rocketmq."
)

var clientPropertyKeyPattern = regexp.MustCompile(`^[a-zA-Z][a-zA-Z0-9_.-]*$`)

type Config struct {
	Endpoint         string `validate:"required"`
	NameSpace        string
	ConsumerGroup    string
	Credentials      *credentials.SessionCredentials `validate:"required"`
	ClientProperties map[string]string
}

func validateClientProperties(properties map[string]string) (map[string]string, error) {
	if len(properties) > maxClientPropertiesEntries {
		return nil, fmt.Errorf("clientProperties should not contain more than %d entries", maxClientPropertiesEntries)
	}
	keys := make([]string, 0, len(properties))
	for key := range properties {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	result := make(map[string]string, len(properties))
	totalSize := 0
	for _, key := range keys {
		value := properties[key]
		if err := validateClientPropertyEntry(key, value); err != nil {
			return nil, err
		}
		result[key] = value
		totalSize += protobufClientPropertySize(key, value)
	}
	if totalSize > maxClientPropertiesTotalSizeBytes {
		return nil, fmt.Errorf("clientProperties total size should not exceed %d bytes", maxClientPropertiesTotalSizeBytes)
	}
	return result, nil
}

func validateClientPropertyEntry(key, value string) error {
	if !utf8.ValidString(key) || !utf8.ValidString(value) {
		return fmt.Errorf("client property key and value should be valid UTF-8 strings")
	}
	if key == "" {
		return fmt.Errorf("client property key should not be empty")
	}
	if utf16CodeUnits(key) > maxClientPropertyKeyLength {
		return fmt.Errorf("client property key length should not exceed %d UTF-16 code units", maxClientPropertyKeyLength)
	}
	if !clientPropertyKeyPattern.MatchString(key) {
		return fmt.Errorf("client property key should start with a letter and only contain letters, digits, dot, underscore or hyphen")
	}
	if strings.HasPrefix(key, reservedClientPropertyPrefix) {
		return fmt.Errorf("client property key should not use reserved prefix %s", reservedClientPropertyPrefix)
	}
	if utf16CodeUnits(value) > maxClientPropertyValueLength {
		return fmt.Errorf("client property value length should not exceed %d UTF-16 code units", maxClientPropertyValueLength)
	}
	return nil
}

func utf16CodeUnits(value string) int {
	return len(utf16.Encode([]rune(value)))
}

func protobufVarintSize(value int) int {
	size := 1
	for value >= 0x80 {
		value >>= 7
		size++
	}
	return size
}

func protobufClientPropertySize(key, value string) int {
	keySize := len([]byte(key))
	valueSize := len([]byte(value))
	entrySize := 1 + protobufVarintSize(keySize) + keySize +
		1 + protobufVarintSize(valueSize) + valueSize
	return 1 + protobufVarintSize(entrySize) + entrySize
}
