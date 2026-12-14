"""Self-tests for gateway_fixture port range partitioning and bind-collision helpers."""

import os
import socket
import unittest
from unittest import mock

import gateway_fixture


class GatewayFixturePortTests(unittest.TestCase):
    def setUp(self):
        gateway_fixture._PORT_CURSOR = None

    def test_unused_port_respects_disjoint_range_and_skips_occupied_ports(self):
        with socket.socket() as probe:
            probe.bind(("127.0.0.1", 0))
            base = probe.getsockname()[1]
        # Occupy a small explicit range's first port and verify unused_port skips it.
        with socket.socket() as blocker:
            blocker.bind(("127.0.0.1", 0))
            occupied = blocker.getsockname()[1]
            start = occupied
            end = min(65535, occupied + 20)
            if end == start:
                start = occupied - 20
            with mock.patch.dict(os.environ, {"GATEWAY_TEST_PORT_RANGE": f"{start}:{end}"}):
                gateway_fixture._PORT_CURSOR = occupied
                first = gateway_fixture.unused_port()
                second = gateway_fixture.unused_port()
                self.assertGreaterEqual(first, start)
                self.assertLessEqual(first, end)
                self.assertNotEqual(first, occupied)
                self.assertGreaterEqual(second, start)
                self.assertLessEqual(second, end)
                self.assertNotEqual(second, first)
                self.assertNotEqual(second, occupied)
        self.assertGreater(base, 0)

    def test_unused_port_rejects_invalid_range(self):
        for bad in ("25000", "500:600", "26000:25000", "25000:70000"):
            with self.subTest(bad=bad), mock.patch.dict(os.environ, {"GATEWAY_TEST_PORT_RANGE": bad}):
                with self.assertRaises(ValueError):
                    gateway_fixture.unused_port()

    def test_unused_port_falls_back_to_ephemeral_without_range(self):
        env = {k: v for k, v in os.environ.items() if k != "GATEWAY_TEST_PORT_RANGE"}
        with mock.patch.dict(os.environ, env, clear=True):
            port = gateway_fixture.unused_port()
            self.assertGreater(port, 0)
            self.assertLessEqual(port, 65535)

    def test_is_bind_collision_detects_postgres_and_java_messages(self):
        self.assertTrue(gateway_fixture._is_bind_collision("LOG: could not bind IPv4 address \"127.0.0.1\": Address already in use"))
        self.assertTrue(gateway_fixture._is_bind_collision("java.net.BindException: Address already in use"))
        self.assertFalse(gateway_fixture._is_bind_collision("server started cleanly"))


if __name__ == "__main__":
    unittest.main()
