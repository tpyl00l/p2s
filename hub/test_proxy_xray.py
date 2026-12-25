import os
import unittest
from unittest import mock

import proxy_xray


class ProxyConfigTest(unittest.TestCase):
    def test_unconfigured_by_default(self):
        with mock.patch.dict(os.environ, {}, clear=True):
            self.assertFalse(proxy_xray.configured())
            self.assertEqual(proxy_xray.proxy_path(), "")

    def test_short_path_rejected(self):
        with mock.patch.dict(os.environ, {"PROXY_WS_PATH": "/x"}):
            self.assertEqual(proxy_xray.proxy_path(), "")

    def test_build_config_from_env(self):
        env = {
            "PROXY_WS_PATH": "/px-secret-path",
            "PROXY_UUID": "11111111-1111-4111-8111-111111111111,"
                          "22222222-2222-4222-8222-222222222222",
            "PROXY_DECRYPTION": "mlkem768x25519plus.native.600s.test",
        }
        with mock.patch.dict(os.environ, env, clear=True):
            self.assertTrue(proxy_xray.configured())
            cfg = proxy_xray.build_config()
        inbound = cfg["inbounds"][0]
        self.assertEqual(inbound["listen"], "127.0.0.1")
        self.assertEqual(inbound["protocol"], "vless")
        self.assertEqual(inbound["streamSettings"]["wsSettings"]["path"],
                         "/px-secret-path")
        self.assertEqual(len(inbound["settings"]["clients"]), 2)
        self.assertTrue(inbound["settings"]["decryption"].startswith(
            "mlkem768x25519plus."))


if __name__ == "__main__":
    unittest.main()
