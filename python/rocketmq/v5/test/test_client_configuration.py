# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import unittest

from rocketmq.grpc_protocol import Code, Settings, Status
from rocketmq.v5.client import ClientConfiguration, Credentials
from rocketmq.v5.exception import BadRequestException, IllegalArgumentException
from rocketmq.v5.producer import Producer
from rocketmq.v5.util import MessagingResultChecker


class TestClientConfiguration(unittest.TestCase):

    def test_client_properties_are_copied_and_validated(self):
        properties = {"app": "checkout", "region": "cn"}
        config = ClientConfiguration(
            "127.0.0.1:8081",
            Credentials(),
            client_properties=properties,
        )

        properties["app"] = "changed"
        self.assertEqual("checkout", config.client_properties["app"])

        returned = config.client_properties
        returned["app"] = "changed again"
        self.assertEqual("checkout", config.client_properties["app"])

    def test_client_properties_are_reported_in_producer_settings(self):
        config = ClientConfiguration(
            "127.0.0.1:8081",
            Credentials(),
            client_properties={"app": "checkout", "region": "cn"},
        )
        producer = Producer(config)

        command = producer.sync_setting_req(config.rpc_endpoints)

        self.assertEqual(
            {"app": "checkout", "region": "cn"},
            dict(command.settings.client_properties),
        )

    def test_client_property_value_uses_utf16_code_units(self):
        ClientConfiguration(
            "127.0.0.1:8081",
            Credentials(),
            client_properties={"app": "😀" * 128},
        )
        with self.assertRaisesRegex(IllegalArgumentException, "UTF-16"):
            ClientConfiguration(
                "127.0.0.1:8081",
                Credentials(),
                client_properties={"app": "😀" * 129},
            )

    def test_client_properties_reject_invalid_values(self):
        invalid_properties = [
            {"": "value"},
            {"1app": "value"},
            {"rocketmq.internal": "value"},
            {"app": "x" * 257},
            {"app": "\ud800"},
        ]
        for properties in invalid_properties:
            with self.subTest(properties=properties):
                with self.assertRaises(IllegalArgumentException):
                    ClientConfiguration(
                        "127.0.0.1:8081",
                        Credentials(),
                        client_properties=properties,
                    )

    def test_client_properties_reject_too_many_entries(self):
        properties = {f"key{i}": "value" for i in range(33)}
        with self.assertRaises(IllegalArgumentException):
            ClientConfiguration(
                "127.0.0.1:8081",
                Credentials(),
                client_properties=properties,
            )

    def test_client_properties_reject_large_serialized_size(self):
        properties = {f"key{i}": "x" * 256 for i in range(16)}
        with self.assertRaises(IllegalArgumentException):
            ClientConfiguration(
                "127.0.0.1:8081",
                Credentials(),
                client_properties=properties,
            )

    def test_client_properties_accept_exact_serialized_size(self):
        properties = {f"k{i:02d}": "x" * (185 if i == 15 else 249) for i in range(16)}
        config = ClientConfiguration(
            "127.0.0.1:8081",
            Credentials(),
            client_properties=properties,
        )
        settings = Settings()
        settings.client_properties.update(config.client_properties)
        self.assertEqual(4096, settings.ByteSize())

        properties["k15"] += "x"
        with self.assertRaises(IllegalArgumentException):
            ClientConfiguration(
                "127.0.0.1:8081",
                Credentials(),
                client_properties=properties,
            )

    def test_generated_settings_has_client_properties_field(self):
        self.assertIn("client_properties", Settings.DESCRIPTOR.fields_by_name)

    def test_invalid_client_properties_status_is_bad_request(self):
        with self.assertRaises(BadRequestException):
            MessagingResultChecker.check(Status(code=Code.INVALID_CLIENT_PROPERTIES))
