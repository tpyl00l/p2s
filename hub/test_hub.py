#!/usr/bin/env python3
"""Тесты p2s-hub: только stdlib, без внешних API.

Запуск из корня репозитория:  python3 -m unittest hub/test_hub.py -v
или из папки hub:             python3 -m unittest test_hub -v
"""

import http.client
import importlib.util
import json
import os
import socket
import subprocess
import sys
import time
import unittest
import urllib.parse

HUB_DIR = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HUB_DIR)

import telegram_storage as tg  # noqa: E402


def load_hub_module():
    spec = importlib.util.spec_from_file_location("hub_under_test", os.path.join(HUB_DIR, "hub.py"))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


class HubHttpTest(unittest.TestCase):
    """Поднимает настоящий hub.py подпроцессом на случайном порту."""

    @classmethod
    def setUpClass(cls):
        cls.port = free_port()
        env = dict(os.environ)
        env.update({
            "PORT": str(cls.port),
            "PANEL_PASSWORD": "test-password",
            "SESSION_SECRET": "test-secret",
            "AGENT_TOKEN": "test-agent-token",
        })
        for name in ("INSTABOX_API_KEY", "PRIZED_API_KEY",
                     "TELEGRAM_BOT_TOKEN", "TELEGRAM_CHAT_ID"):
            env.pop(name, None)
        cls.proc = subprocess.Popen(
            [sys.executable, os.path.join(HUB_DIR, "hub.py")],
            env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        deadline = time.time() + 15
        while time.time() < deadline:
            try:
                status, _headers, _body = cls.request("GET", "/health")
                if status == 200:
                    return
            except OSError:
                pass
            if cls.proc.poll() is not None:
                raise RuntimeError("hub завершился при старте:\n" + cls.proc.stdout.read())
            time.sleep(0.1)
        raise RuntimeError("hub не поднялся за 15 секунд")

    @classmethod
    def tearDownClass(cls):
        cls.proc.terminate()
        try:
            cls.proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            cls.proc.kill()

    @classmethod
    def request(cls, method, path, body=None, headers=None):
        conn = http.client.HTTPConnection("127.0.0.1", cls.port, timeout=10)
        conn.request(method, path, body=body, headers=headers or {})
        response = conn.getresponse()
        raw = response.read()
        result_headers = {k.lower(): v for k, v in response.getheaders()}
        conn.close()
        return response.status, result_headers, raw

    @classmethod
    def request_json(cls, method, path, payload=None, headers=None):
        all_headers = {"Content-Type": "application/json"}
        all_headers.update(headers or {})
        body = json.dumps(payload).encode() if payload is not None else None
        status, _headers, raw = cls.request(method, path, body=body, headers=all_headers)
        return status, json.loads(raw.decode() or "{}")

    def login_cookie(self):
        body = urllib.parse.urlencode({"password": "test-password"})
        status, headers, _raw = self.request(
            "POST", "/login", body=body,
            headers={"Content-Type": "application/x-www-form-urlencoded"})
        self.assertEqual(status, 303)
        self.assertEqual(headers.get("location"), "/panel")
        cookie = headers.get("set-cookie", "")
        self.assertIn("p2s_session=", cookie)
        return cookie.split(";")[0]

    # --- тесты -----------------------------------------------------------
    def test_health_no_auth(self):
        status, payload = self.request_json("GET", "/health")
        self.assertEqual(status, 200)
        self.assertTrue(payload["ok"])

    def test_easteregg_counter_anonymous(self):
        # GET не инкрементит и отдаёт CORS без credentials.
        status, headers, raw = self.request("GET", "/school-easteregg")
        self.assertEqual(status, 200)
        self.assertEqual(headers.get("access-control-allow-origin"), "*")
        self.assertIn("GET", headers.get("access-control-allow-methods", ""))
        self.assertIn("POST", headers.get("access-control-allow-methods", ""))
        self.assertIn("OPTIONS", headers.get("access-control-allow-methods", ""))
        self.assertEqual(headers.get("access-control-allow-headers"), "Content-Type")
        self.assertNotIn("access-control-allow-credentials", headers)
        before = json.loads(raw.decode())["count"]
        status, payload = self.request_json("GET", "/school-easteregg")
        self.assertEqual(status, 200)
        self.assertEqual(payload, {"count": before})

        # OPTIONS — preflight, счётчик не трогает.
        status, headers, raw = self.request(
            "OPTIONS", "/school-easteregg",
            headers={"Origin": "https://example.invalid",
                     "Access-Control-Request-Method": "POST",
                     "Access-Control-Request-Headers": "Content-Type"})
        self.assertEqual(status, 204)
        self.assertEqual(raw, b"")
        self.assertEqual(headers.get("access-control-allow-origin"), "*")
        _status, payload = self.request_json("GET", "/school-easteregg")
        self.assertEqual(payload["count"], before)

        # POST инкрементит ровно на 1; тело с «идентификаторами» игнорируется
        # и не эхоится в ответ.
        status, headers, raw = self.request(
            "POST", "/school-easteregg",
            body=json.dumps({"device": "secret-model", "ad_id": "secret-id"}).encode(),
            headers={"Content-Type": "application/json",
                     "Cookie": "session=secret-cookie",
                     "User-Agent": "SecretAgent/1.0"})
        self.assertEqual(status, 200)
        self.assertEqual(headers.get("access-control-allow-origin"), "*")
        self.assertNotIn(b"secret", raw)
        self.assertEqual(json.loads(raw.decode()),
                         {"ok": True, "count": before + 1})
        _status, payload = self.request_json("GET", "/school-easteregg")
        self.assertEqual(payload["count"], before + 1)

    def test_school_stats_anonymous(self):
        # GET отдаёт агрегаты и CORS без credentials, не инкрементит.
        status, headers, raw = self.request("GET", "/school-stats")
        self.assertEqual(status, 200)
        self.assertEqual(headers.get("access-control-allow-origin"), "*")
        self.assertNotIn("access-control-allow-credentials", headers)
        before = json.loads(raw.decode())
        self.assertEqual(set(before), {"installs", "launches",
                                       "last_install_at", "last_launch_at",
                                       "launches_by_hour"})
        self.assertEqual(len(before["launches_by_hour"]), 24)
        status, payload = self.request_json("GET", "/school-stats")
        self.assertEqual(status, 200)
        self.assertEqual(payload, before)

        # OPTIONS — preflight на всех путях, числа не трогает.
        for path in ("/school-stats", "/school-stats/install",
                     "/school-stats/launch"):
            status, headers, raw = self.request(
                "OPTIONS", path,
                headers={"Origin": "https://example.invalid",
                         "Access-Control-Request-Method": "POST"})
            self.assertEqual(status, 204)
            self.assertEqual(raw, b"")
            self.assertEqual(headers.get("access-control-allow-origin"), "*")
        _status, payload = self.request_json("GET", "/school-stats")
        self.assertEqual(payload, before)

        # POST install увеличивает только installs; тело с «данными
        # устройства» и заголовки игнорируются и не эхоятся.
        status, headers, raw = self.request(
            "POST", "/school-stats/install",
            body=json.dumps({"device": "secret-model",
                             "ad_id": "secret-id"}).encode(),
            headers={"Content-Type": "application/json",
                     "Cookie": "session=secret-cookie",
                     "User-Agent": "SecretAgent/1.0"})
        self.assertEqual(status, 200)
        self.assertNotIn(b"secret", raw)
        payload = json.loads(raw.decode())
        self.assertEqual(payload["installs"], before["installs"] + 1)
        self.assertEqual(payload["launches"], before["launches"])
        self.assertIsNotNone(payload["last_install_at"])

        # POST launch увеличивает только launches.
        status, payload = self.request_json("POST", "/school-stats/launch")
        self.assertEqual(status, 200)
        self.assertEqual(payload["installs"], before["installs"] + 1)
        self.assertEqual(payload["launches"], before["launches"] + 1)
        self.assertIsNotNone(payload["last_launch_at"])
        self.assertEqual(sum(payload["launches_by_hour"].values()),
                         sum(before["launches_by_hour"].values()) + 1)
        _status, payload = self.request_json("GET", "/school-stats")
        self.assertEqual(payload["installs"], before["installs"] + 1)
        self.assertEqual(payload["launches"], before["launches"] + 1)

        # Неизвестный подпуть и POST на корень статистики — 404 без инкремента.
        for method, path in (("POST", "/school-stats"),
                             ("POST", "/school-stats/device"),
                             ("GET", "/school-stats/install")):
            status, _payload = self.request_json(method, path)
            self.assertEqual(status, 404, (method, path))
        _status, payload = self.request_json("GET", "/school-stats")
        self.assertEqual(payload["installs"], before["installs"] + 1)
        self.assertEqual(payload["launches"], before["launches"] + 1)

    def test_login_wrong_and_right(self):
        body = urllib.parse.urlencode({"password": "wrong"})
        status, _headers, raw = self.request(
            "POST", "/login", body=body,
            headers={"Content-Type": "application/x-www-form-urlencoded"})
        self.assertEqual(status, 401)
        self.assertIn("Неверный пароль", raw.decode())

        cookie = self.login_cookie()
        status, _headers, raw = self.request("GET", "/panel", headers={"Cookie": cookie})
        self.assertEqual(status, 200)
        self.assertIn("серверы", raw.decode())

    def test_public_site_no_auth(self):
        status, headers, raw = self.request("GET", "/")
        self.assertEqual(status, 200)
        self.assertIn("text/html", headers.get("content-type", ""))
        page = raw.decode()
        self.assertIn("nomoonlight", page)
        self.assertIn("/panel", page)
        self.assertNotIn("Пароль панели", page)
        self.assertNotIn('type="password"', page)

    def test_public_styles(self):
        status, headers, raw = self.request("GET", "/styles.css")
        self.assertEqual(status, 200)
        self.assertIn("text/css", headers.get("content-type", ""))
        self.assertIn("--bg", raw.decode())

    def test_panel_without_session_shows_login(self):
        status, _headers, raw = self.request("GET", "/panel")
        self.assertEqual(status, 200)
        self.assertIn("Пароль панели", raw.decode())

    def test_servers_requires_session(self):
        status, payload = self.request_json("GET", "/api/servers")
        self.assertEqual(status, 401)
        self.assertIn("error", payload)

    def test_agent_auth_required(self):
        status, _payload = self.request_json(
            "POST", "/api/agent/heartbeat", {"name": "x"})
        self.assertEqual(status, 401)
        status, _payload = self.request_json(
            "POST", "/api/agent/heartbeat", {"name": "x"},
            headers={"Authorization": "Bearer wrong"})
        self.assertEqual(status, 401)
        status, _payload = self.request_json("GET", "/api/agent/messages?name=x")
        self.assertEqual(status, 401)

    def test_heartbeat_registers_server(self):
        status, payload = self.request_json(
            "POST", "/api/agent/heartbeat",
            {"name": "alpha", "hostname": "alpha-host", "ips": ["10.0.0.2"],
             "ports": [22, 8080], "uptime": 1234, "load": [0.1, 0.2, 0.3],
             "os": "Linux", "lang": "python"},
            headers={"Authorization": "Bearer test-agent-token"})
        self.assertEqual(status, 200)
        self.assertTrue(payload["ok"])
        self.assertIn("pending", payload)

        cookie = self.login_cookie()
        status, payload = self.request_json(
            "GET", "/api/servers", headers={"Cookie": cookie})
        self.assertEqual(status, 200)
        names = [s["name"] for s in payload["servers"]]
        self.assertIn("alpha", names)
        alpha = [s for s in payload["servers"] if s["name"] == "alpha"][0]
        self.assertTrue(alpha["online"])
        self.assertEqual(alpha["ports"], [22, 8080])
        self.assertFalse(payload["instabox_configured"])
        self.assertFalse(payload["prized_configured"])
        self.assertEqual(payload["prized_boxes"], [])
        self.assertIsNone(payload["prized_error"])

    def test_relay_send_and_inbox(self):
        auth = {"Authorization": "Bearer test-agent-token"}
        for name in ("alpha", "beta"):
            status, _ = self.request_json(
                "POST", "/api/agent/heartbeat", {"name": name}, headers=auth)
            self.assertEqual(status, 200)

        status, payload = self.request_json(
            "POST", "/api/agent/send",
            {"from": "alpha", "to": "beta", "payload": "привет, beta"},
            headers=auth)
        self.assertEqual(status, 200)
        self.assertEqual(payload["delivered"], 1)

        status, payload = self.request_json(
            "GET", "/api/agent/messages?name=beta", headers=auth)
        self.assertEqual(status, 200)
        self.assertEqual(len(payload["messages"]), 1)
        self.assertEqual(payload["messages"][0]["from"], "alpha")
        self.assertEqual(payload["messages"][0]["payload"], "привет, beta")

        # Очередь очистилась после чтения.
        status, payload = self.request_json(
            "GET", "/api/agent/messages?name=beta", headers=auth)
        self.assertEqual(payload["messages"], [])

    def test_relay_broadcast(self):
        auth = {"Authorization": "Bearer test-agent-token"}
        for name in ("alpha", "beta", "gamma"):
            self.request_json("POST", "/api/agent/heartbeat", {"name": name}, headers=auth)
        status, payload = self.request_json(
            "POST", "/api/agent/send",
            {"from": "alpha", "to": "*", "payload": "всем"},
            headers=auth)
        self.assertEqual(status, 200)
        self.assertGreaterEqual(payload["delivered"], 2)
        for name in ("beta", "gamma"):
            _status, inbox = self.request_json(
                "GET", "/api/agent/messages?name=" + name, headers=auth)
            payloads = [m["payload"] for m in inbox["messages"]]
            self.assertIn("всем", payloads)

    def test_wake_not_configured(self):
        cookie = self.login_cookie()
        status, payload = self.request_json(
            "POST", "/api/servers/m_test/wake", {}, headers={"Cookie": cookie})
        self.assertEqual(status, 503)
        self.assertIn("INSTABOX_API_KEY", payload["error"])

    def test_telegram_webhook_not_configured(self):
        status, payload = self.request_json("POST", "/telegram/webhook", {"message": {}})
        self.assertEqual(status, 503)
        self.assertIn("error", payload)


class EasterEggCounterTest(unittest.TestCase):
    """Глобальный rate-limit счётчика без идентификаторов игроков."""

    def test_rate_limit_and_window_expiry(self):
        hub = load_hub_module()
        counter = hub.EasterEggCounter(limit=3, window=60.0)
        self.assertEqual(counter.count(), 0)
        for expected in (1, 2, 3):
            accepted, count, retry_after = counter.increment(now=1000.0)
            self.assertTrue(accepted)
            self.assertEqual(count, expected)
            self.assertEqual(retry_after, 0)
        accepted, count, retry_after = counter.increment(now=1000.0)
        self.assertFalse(accepted)
        self.assertEqual(count, 3)  # отказ не инкрементит
        self.assertGreaterEqual(retry_after, 1)
        self.assertLessEqual(retry_after, 60)
        # Окно уехало — снова можно.
        accepted, count, _retry = counter.increment(now=1061.0)
        self.assertTrue(accepted)
        self.assertEqual(count, 4)

    def test_counter_thread_safe(self):
        import threading
        hub = load_hub_module()
        counter = hub.EasterEggCounter(limit=10000, window=60.0)

        def hit():
            for _ in range(250):
                counter.increment()

        threads = [threading.Thread(target=hit) for _ in range(8)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        self.assertEqual(counter.count(), 2000)


class SchoolStatsCounterTest(unittest.TestCase):
    """Два общих числа и суммарный rate-limit без идентификаторов."""

    def test_initial_zeros_and_separate_counts(self):
        hub = load_hub_module()
        counter = hub.SchoolStatsCounter(limit=10, window=60.0)
        wall = 1798126200.0  # 2026-12-24T15:30:00Z
        snapshot = counter.snapshot(wall_now=wall)
        self.assertEqual(snapshot["installs"], 0)
        self.assertEqual(snapshot["launches"], 0)
        self.assertIsNone(snapshot["last_install_at"])
        self.assertIsNone(snapshot["last_launch_at"])
        self.assertEqual(len(snapshot["launches_by_hour"]), 24)
        self.assertEqual(sum(snapshot["launches_by_hour"].values()), 0)
        accepted, snapshot, retry_after = counter.increment(
            "install", now=1000.0, wall_now=wall)
        self.assertTrue(accepted)
        self.assertEqual(snapshot["installs"], 1)
        self.assertEqual(snapshot["launches"], 0)
        self.assertEqual(snapshot["last_install_at"], "2026-12-24T15:30:00Z")
        self.assertIsNone(snapshot["last_launch_at"])
        self.assertEqual(retry_after, 0)
        accepted, snapshot, _retry = counter.increment(
            "launch", now=1000.0, wall_now=wall)
        self.assertTrue(accepted)
        self.assertEqual(snapshot["installs"], 1)
        self.assertEqual(snapshot["launches"], 1)
        self.assertEqual(snapshot["last_launch_at"], "2026-12-24T15:30:00Z")
        self.assertEqual(
            snapshot["launches_by_hour"]["2026-12-24T15:00:00Z"], 1)
        # Через 25 часов корзина уехала из окна, общее число осталось.
        later = counter.snapshot(wall_now=wall + 25 * 3600)
        self.assertEqual(later["launches"], 1)
        self.assertEqual(sum(later["launches_by_hour"].values()), 0)
        with self.assertRaises(ValueError):
            counter.increment("device", now=1000.0, wall_now=wall)

    def test_combined_rate_limit_and_window_expiry(self):
        hub = load_hub_module()
        counter = hub.SchoolStatsCounter(limit=3, window=60.0)
        counter.increment("install", now=1000.0)
        counter.increment("launch", now=1000.0)
        accepted, snapshot, _retry = counter.increment("launch", now=1000.0)
        self.assertTrue(accepted)
        self.assertEqual((snapshot["installs"], snapshot["launches"]), (1, 2))
        # Лимит суммарный: следующий POST любого вида отклоняется без роста.
        for kind in ("install", "launch"):
            accepted, snapshot, retry_after = counter.increment(kind, now=1000.0)
            self.assertFalse(accepted)
            self.assertEqual((snapshot["installs"], snapshot["launches"]), (1, 2))
            self.assertGreaterEqual(retry_after, 1)
            self.assertLessEqual(retry_after, 60)
        accepted, snapshot, _retry = counter.increment("install", now=1061.0)
        self.assertTrue(accepted)
        self.assertEqual((snapshot["installs"], snapshot["launches"]), (2, 2))


class WatchdogLogicTest(unittest.TestCase):
    """Логика watchdog с подменённым instabox_request, без сети."""

    def setUp(self):
        self.hub = load_hub_module()
        self.calls = []
        self.machines = []
        os.environ["INSTABOX_API_KEY"] = "test-key"

        def fake_request(method, path, body=None, timeout=20):
            self.calls.append((method, path))
            if method == "GET" and path == "/v1/machines":
                return {"machines": self.machines}
            return {"ok": True}

        self.hub.instabox_request = fake_request

    def tearDown(self):
        os.environ.pop("INSTABOX_API_KEY", None)
        os.environ.pop("INSTABOX_MODE", None)

    def test_keep_alive_wakes_auto_paused(self):
        os.environ["INSTABOX_MODE"] = "keep-alive"
        self.machines = [{"id": "m_1", "name": "s", "state": "suspended",
                          "autoSuspendedAt": "2026-12-13T00:00:00Z"}]
        actions = self.hub.watchdog_once()
        self.assertEqual(actions, [("wake", "m_1")])
        self.assertIn(("POST", "/v1/machines/m_1/wake"), self.calls)

    def test_on_demand_leaves_auto_paused(self):
        os.environ["INSTABOX_MODE"] = "on-demand"
        self.machines = [{"id": "m_1", "name": "s", "state": "suspended",
                          "autoSuspendedAt": "2026-12-13T00:00:00Z"}]
        self.assertEqual(self.hub.watchdog_once(), [])

    def test_manual_pause_and_stop_are_raised(self):
        os.environ["INSTABOX_MODE"] = "on-demand"
        self.machines = [
            {"id": "m_1", "name": "a", "state": "suspended"},
            {"id": "m_2", "name": "b", "state": "stopped"},
            {"id": "m_3", "name": "c", "state": "running"},
        ]
        actions = self.hub.watchdog_once()
        self.assertEqual(actions, [("resume", "m_1"), ("start", "m_2")])

    def test_cooldown_is_not_punched(self):
        os.environ["INSTABOX_MODE"] = "keep-alive"
        future = time.time() + 600
        from datetime import datetime, timezone
        cooldown = datetime.fromtimestamp(future, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        self.machines = [{"id": "m_1", "name": "s", "state": "suspended",
                          "autoSuspendedAt": "2026-12-13T00:00:00Z",
                          "cooldownUntil": cooldown}]
        actions = self.hub.watchdog_once()
        self.assertEqual(actions, [("cooldown-wait", "m_1")])
        self.assertFalse(any(method == "POST" for method, _ in self.calls))


class PrizedWatchdogLogicTest(unittest.TestCase):
    """Логика Prized-watchdog с подменённым prized_request, без сети."""

    def setUp(self):
        self.hub = load_hub_module()
        self.calls = []
        self.boxes = []
        os.environ["PRIZED_API_KEY"] = "test-key"

        def fake_request(method, path, body=None, timeout=20):
            self.calls.append((method, path))
            if method == "GET" and path == "/boxes?live=1":
                return {"boxes": self.boxes}
            return {"ok": True}

        self.hub.prized_request = fake_request

    def tearDown(self):
        os.environ.pop("PRIZED_API_KEY", None)
        os.environ.pop("PRIZED_MODE", None)

    def test_keep_alive_wakes_paused_box(self):
        os.environ["PRIZED_MODE"] = "keep-alive"
        self.boxes = [{"id": "box-1", "hostname": "nectarine",
                       "observedState": "paused"}]
        actions = self.hub.prized_watchdog_once()
        self.assertEqual(actions, [("wake", "box-1")])
        self.assertIn(("POST", "/boxes/box-1/wake"), self.calls)
        # Кэш для панели обновился.
        self.assertEqual(self.hub._prized_cache["boxes"], self.boxes)
        self.assertIsNone(self.hub._prized_cache["error"])

    def test_on_demand_leaves_paused_box(self):
        os.environ["PRIZED_MODE"] = "on-demand"
        self.boxes = [
            {"id": "box-1", "hostname": "a", "observedState": "paused"},
            {"id": "box-2", "hostname": "b", "observedState": "stopped"},
        ]
        self.assertEqual(self.hub.prized_watchdog_once(), [])
        self.assertFalse(any(method == "POST" for method, _ in self.calls))

    def test_running_and_transitional_untouched(self):
        os.environ["PRIZED_MODE"] = "keep-alive"
        self.boxes = [
            {"id": "box-1", "hostname": "a", "observedState": "running"},
            {"id": "box-2", "hostname": "b", "observedState": "waking"},
            {"id": "box-3", "hostname": "c", "observedState": "deleting"},
        ]
        self.assertEqual(self.hub.prized_watchdog_once(), [])
        self.assertFalse(any(method == "POST" for method, _ in self.calls))

    def test_failed_box_no_crash(self):
        os.environ["PRIZED_MODE"] = "keep-alive"
        self.boxes = [{"id": "box-1", "hostname": "a", "observedState": "failed"}]
        actions = self.hub.prized_watchdog_once()
        self.assertEqual(actions, [("error-state", "box-1")])
        self.assertFalse(any(method == "POST" for method, _ in self.calls))

    def test_unknown_state_skipped(self):
        os.environ["PRIZED_MODE"] = "keep-alive"
        self.boxes = [{"id": "box-1", "hostname": "a", "observedState": "hibernating"}]
        actions = self.hub.prized_watchdog_once()
        self.assertEqual(actions, [("unknown-state", "box-1")])
        self.assertFalse(any(method == "POST" for method, _ in self.calls))


class PrizedApiServersTest(unittest.TestCase):
    """HTTP-уровень с настроенным Prized: сервер в том же процессе, API замокано."""

    def setUp(self):
        self.hub = load_hub_module()
        self.calls = []
        self._saved_env = {name: os.environ.get(name) for name in
                           ("PANEL_PASSWORD", "SESSION_SECRET", "PRIZED_API_KEY")}
        os.environ["PANEL_PASSWORD"] = "test-password"
        os.environ["SESSION_SECRET"] = "test-secret"
        os.environ["PRIZED_API_KEY"] = "test-key"

        def fake_request(method, path, body=None, timeout=20):
            self.calls.append((method, path))
            return {"ok": True}

        self.hub.prized_request = fake_request
        with self.hub._lock:
            self.hub._prized_cache["boxes"] = [{
                "id": "box-1", "hostname": "nectarine", "observedState": "paused",
                "tier": "nano", "instanceType": "t3a.small", "region": "eu-central-1",
                "diskGb": 40, "autoPauseMin": 30,
                "vitals": {"cpu_pct": 1.5, "mem_pct": 27.0, "disk_pct": 28.0},
            }]
            self.hub._prized_cache["error"] = None

        from http.server import ThreadingHTTPServer
        import threading
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), self.hub.HubHandler)
        self.port = self.server.server_address[1]
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.cookie = "p2s_session=" + self.hub.make_session_cookie()

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        for name, value in self._saved_env.items():
            if value is None:
                os.environ.pop(name, None)
            else:
                os.environ[name] = value

    def request_json(self, method, path):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
        conn.request(method, path, body=b"{}",
                     headers={"Content-Type": "application/json",
                              "Cookie": self.cookie})
        response = conn.getresponse()
        payload = json.loads(response.read().decode() or "{}")
        conn.close()
        return response.status, payload

    def test_servers_shape_when_prized_configured(self):
        status, payload = self.request_json("GET", "/api/servers")
        self.assertEqual(status, 200)
        self.assertTrue(payload["prized_configured"])
        self.assertIsNone(payload["prized_error"])
        self.assertEqual(len(payload["prized_boxes"]), 1)
        self.assertEqual(payload["prized_boxes"][0]["hostname"], "nectarine")

    def test_prized_wake_and_restart_routing(self):
        status, payload = self.request_json(
            "POST", "/api/servers/box-1/wake?provider=prized")
        self.assertEqual(status, 200)
        self.assertTrue(payload["ok"])
        self.assertIn(("POST", "/boxes/box-1/wake"), self.calls)

        status, payload = self.request_json(
            "POST", "/api/servers/box-1/restart?provider=prized")
        self.assertEqual(status, 501)
        self.assertIn("error", payload)


class TelegramPureFunctionsTest(unittest.TestCase):
    def test_normalize_path(self):
        self.assertEqual(tg.normalize_path(""), "/")
        self.assertEqual(tg.normalize_path("/"), "/")
        self.assertEqual(tg.normalize_path("a/b/"), "/a/b")
        self.assertEqual(tg.normalize_path("/a/./b/../c"), "/a/c")
        self.assertEqual(tg.normalize_path("/../../etc"), "/etc")
        self.assertEqual(tg.parent_path("/a/b"), "/a")
        self.assertIsNone(tg.parent_path("/"))
        self.assertEqual(tg.join_path("/a", "b.txt"), "/a/b.txt")
        self.assertEqual(tg.join_path("/", "b.txt"), "/b.txt")

    def test_message_link(self):
        self.assertEqual(tg.message_link("-1001234567890", 42),
                         "https://t.me/c/1234567890/42")
        self.assertIsNone(tg.message_link("-12345", 42))
        self.assertIsNone(tg.message_link(None, 42))
        self.assertIsNone(tg.message_link("-100123", None))

    def test_index_rendering(self):
        state = tg.empty_state()
        tg.ensure_folder(state, "/docs")
        state["entries"]["/docs"]["message_id"] = 10
        tg.add_file_entry(state, "/readme.txt", message_id=11, file_id="f1")
        tg.add_file_entry(state, "/docs/a.txt", message_id=12, file_id="f2")

        lines = tg.render_index_lines(state, "/", chat_id="-100999")
        text = "\n".join(lines)
        self.assertIn("https://t.me/c/999/10", text)   # папка ссылкой на свой индекс
        self.assertIn("https://t.me/c/999/11", text)   # файл ссылкой на сообщение
        self.assertIn("docs/", text)
        self.assertIn(r"readme\.txt", text)  # точка экранирована для MarkdownV2
        self.assertNotIn(r"a\.txt", text)                # чужие дети в корень не попадают

        doc_lines = tg.render_index_lines(state, "/docs", chat_id="-100999")
        self.assertIn(r"a\.txt", "\n".join(doc_lines))

    def test_index_paging(self):
        state = tg.empty_state()
        for i in range(500):
            tg.add_file_entry(state, "/file_{:04d}.txt".format(i), message_id=1000 + i)
        pages = tg.render_index_pages(state, "/", chat_id="-100999")
        self.assertGreater(len(pages), 1)
        for page in pages:
            self.assertLessEqual(len(page), tg.MAX_MESSAGE_LEN)
        joined = "\n".join(pages)
        self.assertIn(r"file\_0000", joined)
        self.assertIn(r"file\_0499", joined)

    def test_paginate_long_line(self):
        pages = tg.paginate_lines(["x" * 5000, "short"], max_len=4096)
        for page in pages:
            self.assertLessEqual(len(page), 4096)

    def test_chunk_math(self):
        self.assertEqual(tg.chunk_ranges(0), [(0, 0)])
        self.assertEqual(tg.chunk_ranges(10, chunk_size=4), [(0, 4), (4, 4), (8, 2)])
        size = tg.CHUNK_SIZE * 2 + 5
        ranges = tg.chunk_ranges(size)
        self.assertEqual(len(ranges), 3)
        self.assertTrue(all(length <= tg.CHUNK_SIZE for _o, length in ranges))
        self.assertEqual(sum(length for _o, length in ranges), size)
        parts = tg.split_bytes(b"abcdefghij", chunk_size=4)
        self.assertEqual(parts, [b"abcd", b"efgh", b"ij"])
        self.assertEqual(b"".join(parts), b"abcdefghij")


if __name__ == "__main__":
    unittest.main(verbosity=2)
