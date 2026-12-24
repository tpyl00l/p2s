#!/usr/bin/env python3
"""Тесты мультиплеера игры (school_ws.py): только stdlib.

Запуск из корня репозитория:  python3 -m unittest hub/test_school_ws.py -v
или из папки hub:             python3 -m unittest test_school_ws -v
"""

import base64
import hashlib
import http.client
import io
import json
import os
import socket
import struct
import subprocess
import sys
import time
import unittest

HUB_DIR = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HUB_DIR)

import school_ws  # noqa: E402

# Тестовый пароль: в тестах хэш модуля временно подменяется на его хэш,
# продакшн-хэш в school_ws.py при этом не трогается.
TEST_PASSWORD = "test-multiplayer-password"
TEST_PASSWORD_SHA256 = hashlib.sha256(TEST_PASSWORD.encode()).hexdigest()


def patch_password_hash(test_case):
    original = school_ws.MULTIPLAYER_PASSWORD_SHA256
    school_ws.MULTIPLAYER_PASSWORD_SHA256 = TEST_PASSWORD_SHA256
    test_case.addCleanup(
        setattr, school_ws, "MULTIPLAYER_PASSWORD_SHA256", original)


class FakeClock:
    def __init__(self):
        self.now = 1000.0

    def __call__(self):
        return self.now


class FakeClient:
    """Соединение без сокета: собирает отправленные сообщения."""

    def __init__(self, game, auth=True):
        self.messages = []
        self.conn = school_ws.Connection(self.messages.append)
        assert game.register(self.conn)
        self.game = game
        if auth:
            self.send({"t": "auth", "password": TEST_PASSWORD})
            assert self.last("auth_ok"), self.messages
            self.clear()

    def send(self, message):
        if not isinstance(message, str):
            message = json.dumps(message)
        return self.game.handle_text(self.conn, message)

    def of_type(self, kind):
        return [m for m in self.messages if m.get("t") == kind]

    def last(self, kind):
        found = self.of_type(kind)
        return found[-1] if found else None

    def clear(self):
        self.messages.clear()


def make_room(game, name="Алекс"):
    host = FakeClient(game)
    host.send({"t": "create", "name": name})
    joined = host.last("joined")
    assert joined, host.messages
    return host, joined


class SchoolGameTest(unittest.TestCase):
    def setUp(self):
        patch_password_hash(self)
        self.clock = FakeClock()
        self.game = school_ws.SchoolGame(clock=self.clock)

    def test_create_and_join(self):
        host, joined = make_room(self.game)
        self.assertEqual(len(joined["code"]), 6)
        self.assertTrue(all(c in school_ws.CODE_ALPHABET
                            for c in joined["code"]))
        self.assertEqual(joined["hostId"], joined["selfId"])
        self.assertEqual(len(joined["players"]), 1)
        self.assertEqual(joined["events"], [])

        guest = FakeClient(self.game)
        guest.send({"t": "join", "code": joined["code"].lower(),
                    "name": "Маша"})
        guest_joined = guest.last("joined")
        self.assertEqual(guest_joined["code"], joined["code"])
        self.assertEqual(guest_joined["hostId"], joined["selfId"])
        self.assertEqual(len(guest_joined["players"]), 2)
        # Хост узнал о новом игроке.
        player_msg = host.last("player")
        self.assertEqual(player_msg["player"]["name"], "Маша")

    def test_create_join_without_auth_rejected(self):
        host, joined = make_room(self.game)
        stranger = FakeClient(self.game, auth=False)
        stranger.send({"t": "create", "name": "Гость"})
        self.assertIn("пароль", stranger.last("error")["message"])
        self.assertIsNone(stranger.last("joined"))
        stranger.clear()
        stranger.send({"t": "join", "code": joined["code"], "name": "Гость"})
        self.assertIn("пароль", stranger.last("error")["message"])
        self.assertIsNone(stranger.last("joined"))
        # ping без auth разрешён.
        stranger.send({"t": "ping"})
        self.assertIsNotNone(stranger.last("pong"))

    def test_auth_wrong_then_right_password(self):
        client = FakeClient(self.game, auth=False)
        for bad in ("wrong", "", "x" * 129, 42, None):
            client.clear()
            client.send({"t": "auth", "password": bad})
            self.assertEqual(client.last("error")["message"],
                             "Неверный пароль мультиплеера", bad)
            self.assertIsNone(client.last("auth_ok"))
        self.clock.now += 61  # 5 неверных попыток исчерпали минутный лимит
        client.clear()
        client.send({"t": "auth", "password": TEST_PASSWORD})
        self.assertIsNotNone(client.last("auth_ok"))
        # Повторная auth после успеха снова отвечает auth_ok.
        client.clear()
        client.send({"t": "auth", "password": "уже не важно"})
        self.assertIsNotNone(client.last("auth_ok"))
        # После auth create и join работают.
        client.send({"t": "create", "name": "Алекс"})
        joined = client.last("joined")
        self.assertIsNotNone(joined)
        guest = FakeClient(self.game, auth=False)
        guest.send({"t": "auth", "password": TEST_PASSWORD})
        guest.send({"t": "join", "code": joined["code"], "name": "Маша"})
        self.assertIsNotNone(guest.last("joined"))

    def test_auth_rate_limit(self):
        client = FakeClient(self.game, auth=False)
        for _ in range(5):
            client.clear()
            client.send({"t": "auth", "password": "wrong"})
            self.assertEqual(client.last("error")["message"],
                             "Неверный пароль мультиплеера")
        # Шестая попытка в ту же минуту — лимит, даже с верным паролем.
        client.clear()
        client.send({"t": "auth", "password": TEST_PASSWORD})
        self.assertIsNone(client.last("auth_ok"))
        self.assertIn("слишком много", client.last("error")["message"])
        # Через минуту окно сдвинулось — верный пароль проходит.
        self.clock.now += 61
        client.clear()
        client.send({"t": "auth", "password": TEST_PASSWORD})
        self.assertIsNotNone(client.last("auth_ok"))

    def test_join_unknown_and_full_room(self):
        _host, joined = make_room(self.game)
        stranger = FakeClient(self.game)
        stranger.send({"t": "join", "code": "ZZZZZZ", "name": "Гость"})
        self.assertIn("не найдена", stranger.last("error")["message"])

        for i in range(school_ws.MAX_PLAYERS_PER_ROOM - 1):
            guest = FakeClient(self.game)
            guest.send({"t": "join", "code": joined["code"],
                        "name": "Игрок{}".format(i)})
            self.assertIsNotNone(guest.last("joined"))
        extra = FakeClient(self.game)
        extra.send({"t": "join", "code": joined["code"], "name": "Лишний"})
        self.assertIn("заполнена", extra.last("error")["message"])

    def test_state_relay(self):
        host, joined = make_room(self.game)
        guest = FakeClient(self.game)
        guest.send({"t": "join", "code": joined["code"], "name": "Маша"})
        guest_id = guest.last("joined")["selfId"]
        host.clear()
        guest.clear()
        guest.send({"t": "state", "floor": 4, "x": 1.23456, "y": 0,
                    "z": -2.5, "yaw": 1.57, "pitch": -0.1,
                    "anim": "run", "held": "flashlight"})
        relayed = host.last("player")
        self.assertEqual(relayed["player"]["id"], guest_id)
        self.assertEqual(relayed["player"]["floor"], 4)
        self.assertEqual(relayed["player"]["x"], 1.235)
        self.assertEqual(relayed["player"]["anim"], "run")
        self.assertEqual(relayed["player"]["held"], "flashlight")
        # Отправителю своё состояние не возвращается.
        self.assertEqual(guest.of_type("player"), [])
        # Поздно вошедший видит актуальную позицию в joined.players.
        late = FakeClient(self.game)
        late.send({"t": "join", "code": joined["code"], "name": "Поздний"})
        positions = {p["name"]: p for p in late.last("joined")["players"]}
        self.assertEqual(positions["Маша"]["x"], 1.235)

    def test_event_relay_and_replay(self):
        host, joined = make_room(self.game)
        guest = FakeClient(self.game)
        guest.send({"t": "join", "code": joined["code"], "name": "Маша"})
        host.clear()
        guest.send({"t": "event", "kind": "door", "id": "door-4-12",
                    "data": {"open": True}})
        event = host.last("event")
        self.assertEqual(event["kind"], "door")
        self.assertEqual(event["data"], {"open": True})
        self.assertTrue(event["from"])

        late = FakeClient(self.game)
        late.send({"t": "join", "code": joined["code"], "name": "Поздний"})
        replayed = late.last("joined")["events"]
        self.assertEqual(len(replayed), 1)
        self.assertEqual(replayed[0]["id"], "door-4-12")

    def test_teachers_only_from_host(self):
        host, joined = make_room(self.game)
        guest = FakeClient(self.game)
        guest.send({"t": "join", "code": joined["code"], "name": "Маша"})
        teachers = [{"id": "t1", "floor": 4, "x": 1, "y": 0, "z": 2,
                     "yaw": 0.5, "state": "patrol"}]
        host.clear()
        guest.clear()
        guest.send({"t": "teachers", "list": teachers})
        self.assertEqual(host.of_type("teachers"), [])
        host.send({"t": "teachers", "list": teachers})
        relayed = guest.last("teachers")
        self.assertEqual(relayed["list"][0]["id"], "t1")
        self.assertEqual(relayed["list"][0]["state"], "patrol")

    def test_chat_and_ping(self):
        host, joined = make_room(self.game)
        guest = FakeClient(self.game)
        guest.send({"t": "join", "code": joined["code"], "name": "Маша"})
        host.clear()
        guest.clear()
        guest.send({"t": "chat", "text": "  я у   лестницы  "})
        for client in (host, guest):
            chat = client.last("chat")
            self.assertEqual(chat["name"], "Маша")
            self.assertEqual(chat["text"], "я у лестницы")
        guest.send({"t": "ping"})
        self.assertIsNotNone(guest.last("pong"))

    def test_host_migration_and_leave(self):
        host, joined = make_room(self.game)
        guest = FakeClient(self.game)
        guest.send({"t": "join", "code": joined["code"], "name": "Маша"})
        guest_id = guest.last("joined")["selfId"]
        third = FakeClient(self.game)
        third.send({"t": "join", "code": joined["code"], "name": "Третий"})
        guest.clear()
        third.clear()

        self.game.disconnect(host.conn)
        self.assertEqual(guest.last("leave")["id"], joined["selfId"])
        self.assertEqual(guest.last("host")["hostId"], guest_id)
        self.assertEqual(third.last("host")["hostId"], guest_id)

        # Новый хост теперь может слать учителей.
        guest.send({"t": "teachers", "list": []})
        self.assertIsNotNone(third.last("teachers"))

        # Последний ушёл — комната удалена, по коду уже не войти.
        self.game.disconnect(guest.conn)
        self.game.disconnect(third.conn)
        late = FakeClient(self.game)
        late.send({"t": "join", "code": joined["code"], "name": "Поздний"})
        self.assertIn("не найдена", late.last("error")["message"])

    def test_validation(self):
        client = FakeClient(self.game)
        for bad_name in ("", "   ", "x" * 25, "<script>", 42, None):
            client.clear()
            client.send({"t": "create", "name": bad_name})
            self.assertIsNotNone(client.last("error"), bad_name)
            self.assertIsNone(client.last("joined"))

        host, joined = make_room(self.game)
        guest = FakeClient(self.game)
        guest.send({"t": "join", "code": joined["code"], "name": "Маша"})
        host.clear()
        bad_states = [
            {"t": "state", "floor": 99, "x": 0, "y": 0, "z": 0, "yaw": 0},
            {"t": "state", "floor": 4, "x": float("nan"), "y": 0, "z": 0,
             "yaw": 0},
            {"t": "state", "floor": 4, "x": 10 ** 9, "y": 0, "z": 0, "yaw": 0},
            {"t": "state", "floor": 4, "x": "1", "y": 0, "z": 0, "yaw": 0},
            {"t": "state", "floor": True, "x": 0, "y": 0, "z": 0, "yaw": 0},
            {"t": "state", "floor": 4, "x": 0, "y": 0, "z": 0, "yaw": 0,
             "anim": "x" * 100},
        ]
        for bad in bad_states:
            guest.clear()
            guest.send(bad)
            self.assertIsNotNone(guest.last("error"), bad)
        self.assertEqual(host.of_type("player"), [])

        # attic/roof и числовые этажи принимаются.
        guest.send({"t": "state", "floor": "attic", "x": 0, "y": 0, "z": 0,
                    "yaw": 0})
        self.assertEqual(host.last("player")["player"]["floor"], "attic")
        guest.send({"t": "state", "floor": -1, "x": 0, "y": 0, "z": 0,
                    "yaw": 0})
        self.assertEqual(host.last("player")["player"]["floor"], -1)

        guest.clear()
        guest.send({"t": "chat", "text": "я" * 301})
        self.assertIsNotNone(guest.last("error"))
        guest.clear()
        guest.send({"t": "event", "kind": "door", "id": "d1",
                    "data": "x" * (school_ws.MAX_EVENT_DATA_BYTES + 1)})
        self.assertIsNotNone(guest.last("error"))
        guest.clear()
        guest.send({"t": "unknown-type"})
        self.assertIsNotNone(guest.last("error"))

    def test_messages_before_join_rejected(self):
        client = FakeClient(self.game)
        client.send({"t": "state", "floor": 4, "x": 0, "y": 0, "z": 0,
                     "yaw": 0})
        self.assertIn("сначала", client.last("error")["message"])
        client.clear()
        client.send({"t": "chat", "text": "привет"})
        self.assertIn("сначала", client.last("error")["message"])

    def test_malformed_json_never_crashes(self):
        client = FakeClient(self.game)
        for _ in range(school_ws.MAX_MALFORMED - 1):
            self.assertTrue(client.send("это не json"))
        self.assertFalse(client.send("{битый"))
        self.assertIsNotNone(client.last("error"))

    def test_rate_limits_drop_without_disconnect(self):
        host, joined = make_room(self.game)
        guest = FakeClient(self.game)
        guest.send({"t": "join", "code": joined["code"], "name": "Маша"})
        host.clear()
        state = {"t": "state", "floor": 4, "x": 0, "y": 0, "z": 0, "yaw": 0}
        for _ in range(100):
            self.assertTrue(guest.send(state))
        # Лимит state — 30/сек: до хоста дошло не больше 30, ошибок гостю нет.
        self.assertLessEqual(len(host.of_type("player")), 30)
        self.assertEqual(guest.of_type("error"), [])
        # Через секунду окно сдвинулось — снова проходит.
        self.clock.now += 1.1
        host.clear()
        guest.send(state)
        self.assertEqual(len(host.of_type("player")), 1)

        # Чат: лишнее дропается с редкой ошибкой, соединение живо.
        guest.clear()
        for i in range(30):
            guest.send({"t": "chat", "text": "сообщение {}".format(i)})
        self.assertLessEqual(len(guest.of_type("chat")), 10)
        self.assertLessEqual(len(guest.of_type("error")), 1)
        self.clock.now += 11
        guest.clear()
        guest.send({"t": "ping"})
        self.assertIsNotNone(guest.last("pong"))

    def test_idle_room_cleanup(self):
        _host, joined = make_room(self.game)
        self.clock.now += school_ws.ROOM_IDLE_TTL + 1
        # Следующее подключение запускает уборку протухших комнат.
        late = FakeClient(self.game)
        late.send({"t": "join", "code": joined["code"], "name": "Поздний"})
        self.assertIn("не найдена", late.last("error")["message"])


def masked_frame(payload, opcode=0x1, fin=True):
    mask = b"\x01\x02\x03\x04"
    masked = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
    first = (0x80 if fin else 0) | opcode
    if len(payload) < 126:
        header = struct.pack("!BB", first, 0x80 | len(payload))
    else:
        header = struct.pack("!BBH", first, 0x80 | 126, len(payload))
    return header + mask + masked


class FrameReaderTest(unittest.TestCase):
    def test_fragmented_message_and_ping(self):
        sent = []
        data = (masked_frame(b"ping-data", opcode=0x9)
                + masked_frame(b'{"t":"pin', fin=False)
                + masked_frame(b'g"}', opcode=0x0))
        reader = school_ws.FrameReader(io.BytesIO(data), sent.append)
        opcode, payload = reader.read_message()
        self.assertEqual(opcode, 0x1)
        self.assertEqual(payload, b'{"t":"ping"}')
        # На ping ушёл pong с тем же payload.
        self.assertEqual(sent[0][0] & 0x0F, 0xA)
        self.assertIn(b"ping-data", sent[0])

    def test_unmasked_frame_rejected(self):
        reader = school_ws.FrameReader(
            io.BytesIO(struct.pack("!BB", 0x81, 2) + b"hi"), lambda b: None)
        with self.assertRaises(school_ws.WsProtocolError):
            reader.read_message()

    def test_timeout_mid_frame_is_resumable_and_pong_is_activity(self):
        activity = []
        frame = masked_frame(b'{"t":"ping"}')
        chunks = [masked_frame(b"", opcode=0xA), frame[:3], "timeout",
                  frame[3:6], "timeout", frame[6:]]

        def source(_size):
            item = chunks.pop(0)
            if item == "timeout":
                raise socket.timeout("тишина")
            return item

        reader = school_ws.FrameReader(
            source, lambda b: None,
            on_activity=lambda: activity.append(1))
        with self.assertRaises(socket.timeout):
            reader.read_message()
        with self.assertRaises(socket.timeout):
            reader.read_message()
        opcode, payload = reader.read_message()
        self.assertEqual((opcode, payload), (0x1, b'{"t":"ping"}'))
        # pong и каждый кусок фрейма — признаки жизни.
        self.assertGreaterEqual(len(activity), 3)

    def test_oversized_frame_rejected(self):
        header = struct.pack("!BBQ", 0x81, 0x80 | 127,
                             school_ws.MAX_MESSAGE_BYTES + 1)
        reader = school_ws.FrameReader(
            io.BytesIO(header + b"\x01\x02\x03\x04"), lambda b: None)
        with self.assertRaises(school_ws.WsProtocolError) as ctx:
            reader.read_message()
        self.assertEqual(ctx.exception.code, 1009)


class DrainBufferedTest(unittest.TestCase):
    def test_leftover_after_headers_and_raw_socket_continues(self):
        server, client = socket.socketpair()
        try:
            client.sendall(b"GET /school-ws HTTP/1.1\r\n\r\nPIPE")
            rfile = server.makefile("rb")
            self.assertEqual(rfile.readline(), b"GET /school-ws HTTP/1.1\r\n")
            self.assertEqual(rfile.readline(), b"\r\n")
            self.assertEqual(school_ws.drain_buffered(rfile, server), b"PIPE")
            client.sendall(b"NEXT")
            server.settimeout(2)
            self.assertEqual(server.recv(4096), b"NEXT")
        finally:
            server.close()
            client.close()

    def test_no_leftover(self):
        server, client = socket.socketpair()
        try:
            client.sendall(b"GET / HTTP/1.1\r\n\r\n")
            rfile = server.makefile("rb")
            rfile.readline()
            rfile.readline()
            self.assertEqual(school_ws.drain_buffered(rfile, server), b"")
        finally:
            server.close()
            client.close()


class ServeConnectionTest(unittest.TestCase):
    """Мёртвый пир: ping при тишине, закрытие по silence, миграция хоста."""

    def setUp(self):
        patch_password_hash(self)
        self.clock = FakeClock()
        self.game = school_ws.SchoolGame(clock=self.clock)

    def _serve(self, client, script, step=0.3):
        sent_raw = []
        items = list(script)

        def source(_size):
            if items:
                item = items.pop(0)
                if item != "timeout":
                    return item
            self.clock.now += step
            raise socket.timeout("тишина")

        reason = school_ws.serve_connection(
            self.game, client.conn, source, sent_raw.append,
            recv_timeout=step, ping_interval=0.5, silence_timeout=1.2,
            clock=lambda: self.clock.now)
        return reason, sent_raw

    def test_silent_host_disconnected_and_host_migrates(self):
        host, joined = make_room(self.game)
        guest = FakeClient(self.game)
        guest.send({"t": "join", "code": joined["code"], "name": "Маша"})
        guest_id = guest.last("joined")["selfId"]
        guest.clear()

        # Хост замолчал навсегда (полуоткрытое соединение): сервер шлёт
        # WS ping, не получает pong и закрывает по тишине.
        reason, sent_raw = self._serve(host, ["timeout"] * 20)
        self.assertEqual(reason, "silence")
        opcodes = [frame[0] & 0x0F for frame in sent_raw]
        self.assertIn(0x9, opcodes)          # были ping'и
        self.assertEqual(opcodes[-1], 0x8)   # и финальный close
        self.assertEqual(guest.last("leave")["id"], joined["selfId"])
        self.assertEqual(guest.last("host")["hostId"], guest_id)

    def test_active_client_is_not_closed(self):
        host, _joined = make_room(self.game)
        ping_json = masked_frame(b'{"t":"ping"}')
        # Сообщения каждые 0.4с при silence=1.2: закрывать нельзя.
        script = []
        for _ in range(6):
            script.extend(["timeout", ping_json])
        script.append(masked_frame(b"", opcode=0x8))
        reason, sent_raw = self._serve(host, script, step=0.4)
        self.assertEqual(reason, "close")
        opcodes = [frame[0] & 0x0F for frame in sent_raw]
        self.assertNotIn(0x9, opcodes)  # ping не понадобился: клиент активен
        self.assertEqual(len(host.of_type("pong")), 6)


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


class WsClient:
    """Минимальный WebSocket-клиент на сыром сокете для интеграционного теста."""

    def __init__(self, port):
        self.sock = socket.create_connection(("127.0.0.1", port), timeout=10)
        self.buffer = b""
        key = base64.b64encode(os.urandom(16)).decode("ascii")
        request = (
            "GET /school-ws HTTP/1.1\r\nHost: 127.0.0.1\r\n"
            "Upgrade: websocket\r\nConnection: Upgrade\r\n"
            "Sec-WebSocket-Key: {}\r\nSec-WebSocket-Version: 13\r\n\r\n"
        ).format(key)
        self.sock.sendall(request.encode("ascii"))
        response = b""
        while b"\r\n\r\n" not in response:
            chunk = self.sock.recv(4096)
            if not chunk:
                raise RuntimeError("сервер закрыл соединение при апгрейде")
            response += chunk
        head, _, self.buffer = response.partition(b"\r\n\r\n")
        assert b"101" in head.split(b"\r\n")[0], head
        assert school_ws.accept_key(key).encode() in head

    def send_frame(self, payload, opcode=0x1):
        mask = os.urandom(4)
        masked = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
        if len(payload) < 126:
            header = struct.pack("!BB", 0x80 | opcode, 0x80 | len(payload))
        else:
            header = struct.pack("!BBH", 0x80 | opcode,
                                 0x80 | 126, len(payload))
        self.sock.sendall(header + mask + masked)

    def send_json(self, message):
        self.send_frame(json.dumps(message).encode("utf-8"))

    def auth(self):
        self.send_json({"t": "auth", "password": TEST_PASSWORD})
        assert self.recv_json()["t"] == "auth_ok"

    def _read(self, count):
        while len(self.buffer) < count:
            chunk = self.sock.recv(4096)
            if not chunk:
                raise RuntimeError("сервер закрыл соединение")
            self.buffer += chunk
        result, self.buffer = self.buffer[:count], self.buffer[count:]
        return result

    def recv_json(self):
        while True:
            first, second = self._read(2)
            opcode = first & 0x0F
            length = second & 0x7F
            if length == 126:
                (length,) = struct.unpack("!H", self._read(2))
            elif length == 127:
                (length,) = struct.unpack("!Q", self._read(8))
            payload = self._read(length) if length else b""
            if opcode == 0x1:
                return json.loads(payload.decode("utf-8"))
            if opcode == 0x9:  # серверный ping — отвечаем pong, как браузер
                self.send_frame(payload, opcode=0xA)
                continue
            if opcode == 0x8:
                raise RuntimeError("сервер закрыл WebSocket")

    def close(self):
        try:
            mask = os.urandom(4)
            self.sock.sendall(struct.pack("!BB", 0x88, 0x80) + mask)
        except OSError:
            pass
        self.sock.close()


class HubSchoolWsIntegrationTest(unittest.TestCase):
    """Настоящий hub.py подпроцессом: апгрейд, комнаты, релей, миграция хоста."""

    @classmethod
    def setUpClass(cls):
        cls.port = free_port()
        env = dict(os.environ)
        env.update({"PORT": str(cls.port), "PANEL_PASSWORD": "test-password",
                    "SESSION_SECRET": "test-secret",
                    "AGENT_TOKEN": "test-agent-token",
                    # Короткие таймауты мёртвого пира для интеграционного теста.
                    "SCHOOL_WS_RECV_TIMEOUT": "0.2",
                    "SCHOOL_WS_PING_INTERVAL": "0.3",
                    "SCHOOL_WS_SILENCE_TIMEOUT": "1.0"})
        for name in ("INSTABOX_API_KEY", "PRIZED_API_KEY",
                     "TELEGRAM_BOT_TOKEN", "TELEGRAM_CHAT_ID"):
            env.pop(name, None)
        # Хаб запускается обёрткой, которая подменяет хэш пароля на тестовый
        # (продакшн-пароль тестам неизвестен и не нужен).
        wrapper = (
            "import hashlib, school_ws;"
            "school_ws.MULTIPLAYER_PASSWORD_SHA256 ="
            " hashlib.sha256({!r}.encode()).hexdigest();"
            "import hub; hub.main()"
        ).format(TEST_PASSWORD)
        cls.proc = subprocess.Popen(
            [sys.executable, "-c", wrapper], cwd=HUB_DIR,
            env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
            text=True)
        deadline = time.time() + 15
        while time.time() < deadline:
            try:
                conn = http.client.HTTPConnection("127.0.0.1", cls.port,
                                                  timeout=5)
                conn.request("GET", "/health")
                if conn.getresponse().status == 200:
                    return
            except OSError:
                pass
            if cls.proc.poll() is not None:
                raise RuntimeError("hub завершился при старте:\n"
                                   + cls.proc.stdout.read())
            time.sleep(0.1)
        raise RuntimeError("hub не поднялся за 15 секунд")

    @classmethod
    def tearDownClass(cls):
        cls.proc.terminate()
        try:
            cls.proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            cls.proc.kill()

    def test_school_ws_without_upgrade_is_426(self):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=5)
        conn.request("GET", "/school-ws")
        response = conn.getresponse()
        self.assertEqual(response.status, 426)
        response.read()

    def test_auth_required_over_real_websocket(self):
        client = WsClient(self.port)
        try:
            client.send_json({"t": "create", "name": "Гость"})
            rejected = client.recv_json()
            self.assertEqual(rejected["t"], "error")
            self.assertIn("пароль", rejected["message"])
            client.send_json({"t": "auth", "password": "wrong"})
            wrong = client.recv_json()
            self.assertEqual(wrong["message"],
                             "Неверный пароль мультиплеера")
            client.auth()
            client.send_json({"t": "create", "name": "Алекс"})
            self.assertEqual(client.recv_json()["t"], "joined")
        finally:
            client.close()

    def test_two_players_over_real_websocket(self):
        host = WsClient(self.port)
        guest = None
        try:
            host.auth()
            host.send_json({"t": "create", "name": "Алекс"})
            joined = host.recv_json()
            self.assertEqual(joined["t"], "joined")
            code = joined["code"]

            guest = WsClient(self.port)
            guest.auth()
            guest.send_json({"t": "join", "code": code, "name": "Маша"})
            guest_joined = guest.recv_json()
            self.assertEqual(len(guest_joined["players"]), 2)
            self.assertEqual(host.recv_json()["t"], "player")

            guest.send_json({"t": "state", "floor": 4, "x": 3, "y": 0,
                             "z": 4, "yaw": 1.0, "pitch": 0,
                             "anim": "walk", "held": ""})
            relayed = host.recv_json()
            self.assertEqual(relayed["t"], "player")
            self.assertEqual(relayed["player"]["x"], 3.0)

            host.send_json({"t": "event", "kind": "gift", "id": "gift-1",
                            "data": {"opened": True}})
            event = guest.recv_json()
            self.assertEqual(event["t"], "event")
            self.assertEqual(event["kind"], "gift")

            guest.send_json({"t": "ping"})
            self.assertEqual(guest.recv_json()["t"], "pong")

            # Хост ушёл — гость становится хостом.
            host.close()
            messages = [guest.recv_json(), guest.recv_json()]
            kinds = sorted(m["t"] for m in messages)
            self.assertEqual(kinds, ["host", "leave"])
            host_msg = [m for m in messages if m["t"] == "host"][0]
            self.assertEqual(host_msg["hostId"], guest_joined["selfId"])
        finally:
            host.close()
            if guest is not None:
                guest.close()

    def test_silent_host_dropped_and_host_migrates(self):
        # Хост не закрывает сокет и не шлёт close, а просто молчит и не
        # отвечает на серверные ping (полуоткрытое соединение за прокси).
        # Сервер должен сам отключить его по тишине (~1с в тесте) и
        # передать хоста гостю, который на ping отвечает.
        host = WsClient(self.port)
        guest = None
        try:
            host.auth()
            host.send_json({"t": "create", "name": "Алекс"})
            joined = host.recv_json()
            guest = WsClient(self.port)
            guest.auth()
            guest.send_json({"t": "join", "code": joined["code"],
                             "name": "Маша"})
            guest_joined = guest.recv_json()
            self.assertEqual(host.recv_json()["t"], "player")
            # Дальше хост молчит; гость ждёт leave+host (pong'и шлёт сам).
            messages = [guest.recv_json(), guest.recv_json()]
            self.assertEqual(sorted(m["t"] for m in messages),
                             ["host", "leave"])
            host_msg = [m for m in messages if m["t"] == "host"][0]
            self.assertEqual(host_msg["hostId"], guest_joined["selfId"])
            leave_msg = [m for m in messages if m["t"] == "leave"][0]
            self.assertEqual(leave_msg["id"], joined["selfId"])
        finally:
            host.sock.close()
            if guest is not None:
                guest.close()


if __name__ == "__main__":
    unittest.main()
