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

from rocketmq.v5.exception import IllegalArgumentException
from rocketmq.v5.model import Message


class TestMessage(unittest.TestCase):
    def test_priority_range_includes_zero(self):
        message = Message()
        self.assertIsNone(message.priority)
        message.priority = 0
        self.assertEqual(message.priority, 0)
        with self.assertRaises(IllegalArgumentException):
            message.priority = -1
        self.assertEqual(message.priority, 0)

        message.priority = 1
        self.assertEqual(message.priority, 1)
        with self.assertRaises(IllegalArgumentException):
            message.message_group = "group"

    def test_zero_priority_conflicts_in_either_order(self):
        fields = (
            ("message_group", "group"),
            ("lite_topic", "lite"),
            ("delivery_timestamp", 4_102_444_800_000),
        )
        for field, value in fields:
            with self.subTest(field=field, first="priority"):
                message = Message()
                message.priority = 0
                with self.assertRaises(IllegalArgumentException):
                    setattr(message, field, value)
                self.assertEqual(message.priority, 0)
                self.assertIsNone(getattr(message, field))

            with self.subTest(field=field, first=field):
                message = Message()
                setattr(message, field, value)
                with self.assertRaises(IllegalArgumentException):
                    message.priority = 0
                self.assertIsNone(message.priority)
                self.assertEqual(getattr(message, field), value)
