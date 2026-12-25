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

import re
import socket

from rocketmq.grpc_protocol import AddressScheme, Endpoints
from rocketmq.v5.client.connection import RpcEndpoints
from rocketmq.v5.exception import IllegalArgumentException
from rocketmq.v5.log import logger

MAX_CLIENT_PROPERTIES_ENTRIES = 32
MAX_CLIENT_PROPERTY_KEY_LENGTH = 64
MAX_CLIENT_PROPERTY_VALUE_LENGTH = 256
MAX_CLIENT_PROPERTIES_TOTAL_SIZE_BYTES = 4 * 1024
RESERVED_CLIENT_PROPERTY_PREFIX = "rocketmq."
CLIENT_PROPERTY_KEY_PATTERN = re.compile(r"[a-zA-Z][a-zA-Z0-9_.-]*")


def _utf16_code_units(value):
    return len(value.encode("utf-16-le")) // 2


def _protobuf_varint_size(value):
    size = 1
    while value >= 0x80:
        value >>= 7
        size += 1
    return size


def _protobuf_client_property_size(key, value):
    key_size = len(key.encode("utf-8"))
    value_size = len(value.encode("utf-8"))
    entry_size = (
        1
        + _protobuf_varint_size(key_size)
        + key_size
        + 1
        + _protobuf_varint_size(value_size)
        + value_size
    )
    return 1 + _protobuf_varint_size(entry_size) + entry_size


def _validate_client_property_entry(key, value):
    if not isinstance(key, str):
        raise IllegalArgumentException("client property key should be a string")
    if not isinstance(value, str):
        raise IllegalArgumentException("client property value should be a string")
    try:
        key.encode("utf-8")
        value.encode("utf-8")
    except UnicodeEncodeError:
        raise IllegalArgumentException(
            "client property key and value should be valid UTF-8 strings"
        )
    if not key:
        raise IllegalArgumentException("client property key should not be empty")
    if _utf16_code_units(key) > MAX_CLIENT_PROPERTY_KEY_LENGTH:
        raise IllegalArgumentException(
            "client property key length should not exceed "
            f"{MAX_CLIENT_PROPERTY_KEY_LENGTH} UTF-16 code units"
        )
    if CLIENT_PROPERTY_KEY_PATTERN.fullmatch(key) is None:
        raise IllegalArgumentException(
            "client property key should start with a letter and only contain "
            "letters, digits, dot, underscore or hyphen"
        )
    if key.startswith(RESERVED_CLIENT_PROPERTY_PREFIX):
        raise IllegalArgumentException(
            "client property key should not use reserved prefix "
            f"{RESERVED_CLIENT_PROPERTY_PREFIX}"
        )
    if _utf16_code_units(value) > MAX_CLIENT_PROPERTY_VALUE_LENGTH:
        raise IllegalArgumentException(
            "client property value length should not exceed "
            f"{MAX_CLIENT_PROPERTY_VALUE_LENGTH} UTF-16 code units"
        )


def _validate_client_properties(properties):
    if properties is None:
        return {}
    if not hasattr(properties, "items"):
        raise IllegalArgumentException("clientProperties should be a mapping")
    if len(properties) > MAX_CLIENT_PROPERTIES_ENTRIES:
        raise IllegalArgumentException(
            "clientProperties should not contain more than "
            f"{MAX_CLIENT_PROPERTIES_ENTRIES} entries"
        )

    result = dict(properties)
    total_size = 0
    for key, value in result.items():
        _validate_client_property_entry(key, value)
        total_size += _protobuf_client_property_size(key, value)
    if total_size > MAX_CLIENT_PROPERTIES_TOTAL_SIZE_BYTES:
        raise IllegalArgumentException(
            "clientProperties total size should not exceed "
            f"{MAX_CLIENT_PROPERTIES_TOTAL_SIZE_BYTES} bytes"
        )
    return result


class Credentials:
    """Authentication credentials for RocketMQ connections.

    Attributes:
        ak: Access key used for authentication.
        sk: Secret key used for request signing.
    """

    def __init__(self, ak="", sk=""):
        """Create credentials.

        Args:
            ak: Access key. Empty string for no authentication.
            sk: Secret key. Empty string for no authentication.
        """
        self.__ak = ak if ak is not None else ""
        self.__sk = sk if sk is not None else ""

    @property
    def ak(self):
        return self.__ak

    @property
    def sk(self):
        return self.__sk


class ClientConfiguration:
    """Configuration for connecting to a RocketMQ broker.

    Holds connection endpoints, authentication credentials, namespace,
    request timeout, and client properties. All client instances (Producer,
    Consumer) require a ClientConfiguration.
    """

    def __init__(
        self,
        endpoints: str,
        credentials: Credentials,
        namespace="",
        request_timeout=3,
        client_properties=None,
    ):
        """Create a client configuration.

        Args:
            endpoints: Broker address string, semicolon-separated (e.g. ``"host1:8080;host2:8080"``).
            credentials: Authentication credentials. Use empty credentials for no auth.
            namespace: Optional namespace for topic and group isolation.
            request_timeout: Default RPC request timeout in seconds.
            client_properties: Optional application-defined metadata reported to
                the server-side client runtime.
        """
        self.__rpc_endpoints = RpcEndpoints(
            ClientConfiguration.__parse_endpoints(endpoints)
        )
        self.__credentials = credentials
        self.__request_timeout = request_timeout  # seconds
        self.__namespace = namespace
        self.__client_properties = _validate_client_properties(client_properties)

    @staticmethod
    def __parse_endpoints(endpoints_str):
        if len(endpoints_str) == 0:
            return None
        else:
            try:
                endpoints = Endpoints()
                addresses = endpoints_str.split(";")
                endpoints.scheme = ClientConfiguration.__parse_endpoints_scheme_type(
                    ClientConfiguration.__parse_endpoints_prefix(
                        addresses[0].split(":")[0]
                    )
                )
                for address in addresses:
                    if len(address) == 0:
                        continue
                    ad = endpoints.addresses.add()
                    address = ClientConfiguration.__parse_endpoints_prefix(address)
                    ad.host = address.split(":")[0]
                    ad.port = int(address.split(":")[1])
                return endpoints
            except Exception as e:
                logger.error(
                    f"client configuration parse {endpoints_str} exception: {e}"
                )
                return None

    @staticmethod
    def __parse_endpoints_scheme_type(host):
        try:
            socket.inet_pton(socket.AF_INET, host)
            return AddressScheme.IPv4
        except socket.error:
            try:
                socket.inet_pton(socket.AF_INET6, host)
                return AddressScheme.IPv6
            except socket.error:
                return AddressScheme.DOMAIN_NAME

    @staticmethod
    def __parse_endpoints_prefix(endpoints_str):
        http_prefix = "http://"
        https_prefix = "https://"
        if endpoints_str.startswith(http_prefix):
            return endpoints_str[len(http_prefix):]
        elif endpoints_str.startswith(https_prefix):
            return endpoints_str[len(https_prefix):]
        return endpoints_str

    @property
    def rpc_endpoints(self) -> RpcEndpoints:
        return self.__rpc_endpoints

    @property
    def namespace(self):
        return self.__namespace

    @property
    def credentials(self):
        return self.__credentials

    @property
    def request_timeout(self):
        return self.__request_timeout

    @property
    def client_properties(self):
        return dict(self.__client_properties)
