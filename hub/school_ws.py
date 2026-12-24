#!/usr/bin/env python3
"""Мультиплеер игры «Побег учеников из школы»: WebSocket-сервер комнат.

Чистый stdlib: апгрейд HTTP -> WebSocket (RFC 6455) и фрейминг реализованы
вручную, новых зависимостей у хаба не появляется. Комнаты и события мира
живут только в памяти процесса хаба и теряются при его рестарте — для игры
это приемлемо: комната создаётся заново по новому коду.

Протокол — JSON-текстовые фреймы:

Клиент -> сервер:
  {t:'auth', password}                     пароль мультиплеера (обязательно первым;
                                           create/join без успешной auth запрещены)
  {t:'create', name}                       создать комнату (хост = создатель)
  {t:'join', code, name}                   войти в комнату по 6-символьному коду
  {t:'state', floor,x,y,z,yaw,pitch,anim,held}   позиция игрока, ~10 раз/сек
  {t:'event', kind, id, data}              событие мира (дверь, предмет, ...)
  {t:'teachers', list:[{id,floor,x,y,z,yaw,state}]}  только хост
  {t:'chat', text}
  {t:'ping'}

Сервер -> клиент:
  {t:'auth_ok'}           пароль принят, можно create/join
  {t:'joined', code, selfId, hostId, players:[...], events:[...]}
  {t:'player', player}    новый игрок или обновление его состояния
  {t:'leave', id}
  {t:'host', hostId}      хост сменился (старый отключился)
  {t:'event', kind, id, data, from}
  {t:'teachers', list}
  {t:'chat', from, name, text}
  {t:'error', message}
  {t:'pong'}

Всё входящее валидируется, на каждое соединение действуют лимиты частоты:
честный клиент при превышении просто теряет лишние сообщения, соединение
не рвётся. Битый JSON и мусор не роняют ни соединение (до порога), ни хаб.
"""

import base64
import hashlib
import hmac
import json
import math
import os
import re
import secrets
import socket
import struct
import threading
import time
from collections import deque

WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
WS_PATH = "/school-ws"

# SHA-256 пароля мультиплеера: сам пароль в коде и репозитории не хранится,
# сервер сравнивает хэш присланного пароля с этим значением (compare_digest).
MULTIPLAYER_PASSWORD_SHA256 = (
    "94a2ff94a84580540401247c36dce69d2880416c7e0e26c4576b4782e08bbf00"
)

MAX_MESSAGE_BYTES = 64 * 1024     # один JSON-фрейм клиента
MAX_EVENT_DATA_BYTES = 8 * 1024   # сериализованный data у события мира
MAX_PLAYERS_PER_ROOM = 8
MAX_ROOMS = 200
MAX_CONNECTIONS = 256
MAX_EVENTS_PER_ROOM = 500         # история мира для поздно вошедших
ROOM_IDLE_TTL = 4 * 3600          # комната без активности дольше — закрывается
MAX_MALFORMED = 20                # битых сообщений подряд до отключения


def _env_seconds(name, default):
    try:
        value = float(os.environ.get(name, ""))
    except ValueError:
        return default
    return value if value > 0 else default


# Обнаружение мёртвого пира: сокет читается с коротким таймаутом, при тишине
# сервер шлёт WebSocket ping (браузер сам отвечает pong), а соединение без
# единого фрейма дольше SILENCE_TIMEOUT закрывается — иначе полуоткрытое
# соединение за прокси/NAT висело бы до TCP-таймаутов, и комната не узнавала
# бы об уходе игрока и не меняла хоста. Честный клиент шлёт state ~10/сек
# или {t:'ping'} каждые 20 секунд, поэтому под закрытие не попадает.
# Значения можно переопределить окружением (тесты ставят короткие).
SOCKET_RECV_TIMEOUT = _env_seconds("SCHOOL_WS_RECV_TIMEOUT", 25.0)
PING_INTERVAL = _env_seconds("SCHOOL_WS_PING_INTERVAL", 25.0)
SILENCE_TIMEOUT = _env_seconds("SCHOOL_WS_SILENCE_TIMEOUT", 80.0)
CONNECTION_IDLE_TIMEOUT = SILENCE_TIMEOUT  # совместимость со старым именем

# Без похожих символов: нет I, L, O, 0, 1 — код диктуют голосом.
CODE_ALPHABET = "ABCDEFGHJKMNPQRSTUVWXYZ23456789"
CODE_LENGTH = 6

_NAME_RE = re.compile(r"^[\w .\-]{1,24}$", re.UNICODE)
_SHORT_RE = re.compile(r"^[\w .\-]{0,32}$", re.UNICODE)
_KIND_RE = re.compile(r"^[\w .\-]{1,64}$", re.UNICODE)
_ID_RE = re.compile(r"^[\w .\-]{1,128}$", re.UNICODE)
_FLOOR_STRINGS = {"attic", "roof"}

# Лимиты частоты: тип сообщения -> (сколько, за сколько секунд).
RATE_LIMITS = {
    "state": (30, 1.0),
    "teachers": (30, 1.0),
    "event": (20, 10.0),
    "chat": (10, 10.0),
    "create": (10, 60.0),
    "join": (10, 60.0),
    "auth": (5, 60.0),
    "ping": (30, 10.0),
    "_all": (600, 10.0),
}
# Типы, где при превышении лимита молча дропаем (ошибка только заспамит).
_SILENT_RATE_TYPES = {"state", "teachers", "ping"}


class WsProtocolError(Exception):
    """Нарушение RFC 6455; code — код закрытия соединения."""

    def __init__(self, message, code=1002):
        super().__init__(message)
        self.code = code


def accept_key(client_key):
    digest = hashlib.sha1((client_key + WS_GUID).encode("ascii")).digest()
    return base64.b64encode(digest).decode("ascii")


def encode_frame(payload, opcode=0x1):
    """Серверный фрейм: без маски, FIN=1."""
    if isinstance(payload, str):
        payload = payload.encode("utf-8")
    length = len(payload)
    if length < 126:
        header = struct.pack("!BB", 0x80 | opcode, length)
    elif length < 65536:
        header = struct.pack("!BBH", 0x80 | opcode, 126, length)
    else:
        header = struct.pack("!BBQ", 0x80 | opcode, 127, length)
    return header + payload


class FrameReader:
    """Читает клиентские фреймы из сокета/buffered reader.

    Собирает фрагментированные сообщения, отвечает на ping, следит за
    обязательной маской клиента и лимитом размера. read_message() возвращает
    (opcode, payload_bytes) для завершённого текстового/бинарного сообщения
    или None при закрытии соединения клиентом.

    Чтение возобновляемое: если сокет дал таймаут посреди фрейма или между
    фрагментами, исключение socket.timeout пробрасывается наружу, а
    следующий вызов read_message() продолжает ровно с того же места —
    частично принятые байты и фрагменты не теряются. on_activity (если
    задан) вызывается на каждый принятый кусок данных, включая pong:
    это признак жизни пира для обнаружения мёртвых соединений.
    """

    def __init__(self, source, send_raw, on_activity=None,
                 initial_buffer=b""):
        # source: сокет (recv), файл (read) или callable(size)->bytes.
        # НЕ socket.makefile: после таймаута он непригоден для чтения
        # ("cannot read from timed out object"). Байты, уже буферизованные
        # HTTP-обработчиком после заголовков, передаются initial_buffer
        # (см. drain_buffered), дальше читается сырой сокет.
        if callable(source):
            self._recv = source
        elif hasattr(source, "recv"):
            self._recv = source.recv
        elif hasattr(source, "read1"):
            self._recv = source.read1
        else:
            self._recv = source.read
        self._send_raw = send_raw  # callable(bytes), потокобезопасный
        self._on_activity = on_activity
        self._buffer = bytearray(initial_buffer)
        self._fragments = []
        self._fragment_opcode = None
        self._fragment_total = 0

    def _fill(self, count):
        """Добрать в буфер минимум count байт, ничего не потребляя.

        Таймаут сокета пробрасывается наружу, уже принятые байты остаются
        в буфере — следующий вызов продолжит с того же места.
        """
        while len(self._buffer) < count:
            chunk = self._recv(max(4096, count - len(self._buffer)))
            if not chunk:
                raise EOFError("клиент закрыл соединение")
            self._buffer.extend(chunk)
            if self._on_activity is not None:
                self._on_activity()

    def _read_frame(self):
        """Один целый фрейм: (fin, opcode, payload). Потребляет буфер только
        когда фрейм пришёл целиком, поэтому таймаут посреди фрейма безопасен."""
        self._fill(2)
        first, second = self._buffer[0], self._buffer[1]
        fin = bool(first & 0x80)
        opcode = first & 0x0F
        masked = bool(second & 0x80)
        length = second & 0x7F
        header = 2
        if length == 126:
            self._fill(4)
            (length,) = struct.unpack("!H", self._buffer[2:4])
            header = 4
        elif length == 127:
            self._fill(10)
            (length,) = struct.unpack("!Q", self._buffer[2:10])
            header = 10
        if not masked:
            raise WsProtocolError("клиентский фрейм без маски")
        if length > MAX_MESSAGE_BYTES:
            raise WsProtocolError("сообщение слишком большое", code=1009)
        total = header + 4 + length
        self._fill(total)
        mask = self._buffer[header:header + 4]
        payload = bytearray(self._buffer[header + 4:total])
        del self._buffer[:total]
        for i in range(length):
            payload[i] ^= mask[i % 4]
        return fin, opcode, bytes(payload)

    def read_message(self):
        while True:
            fin, opcode, payload = self._read_frame()
            length = len(payload)

            if opcode >= 0x8:  # управляющие фреймы не фрагментируются
                if not fin or length > 125:
                    raise WsProtocolError("битый управляющий фрейм")
                if opcode == 0x8:  # close
                    try:
                        self._send_raw(encode_frame(payload[:2], opcode=0x8))
                    except OSError:
                        pass
                    return None
                if opcode == 0x9:  # ping -> pong с тем же payload
                    self._send_raw(encode_frame(payload, opcode=0xA))
                elif opcode == 0xA:  # pong — признак жизни (on_activity уже был)
                    pass
                else:
                    raise WsProtocolError("неизвестный управляющий opcode")
                continue

            if opcode == 0x0:  # продолжение фрагментированного сообщения
                if self._fragment_opcode is None:
                    raise WsProtocolError("continuation без начала сообщения")
            elif opcode in (0x1, 0x2):
                if self._fragment_opcode is not None:
                    raise WsProtocolError("новое сообщение до конца фрагментов")
                self._fragment_opcode = opcode
            else:
                raise WsProtocolError("неизвестный opcode")

            self._fragment_total += length
            if self._fragment_total > MAX_MESSAGE_BYTES:
                raise WsProtocolError("сообщение слишком большое", code=1009)
            self._fragments.append(payload)
            if fin:
                opcode = self._fragment_opcode
                message = b"".join(self._fragments)
                self._fragments = []
                self._fragment_opcode = None
                self._fragment_total = 0
                return opcode, message


# ---------------------------------------------------------------------------
# Валидация
# ---------------------------------------------------------------------------

def clean_name(value):
    if not isinstance(value, str):
        return None
    name = " ".join(value.strip().split())
    if not name or not _NAME_RE.match(name):
        return None
    return name


def clean_floor(value):
    """Этаж: число -1..8 или строка 'attic'/'roof' (числовые строки — в int)."""
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        if not math.isfinite(value) or int(value) != value:
            return None
        floor = int(value)
        return floor if -1 <= floor <= 8 else None
    if isinstance(value, str):
        text = value.strip().lower()
        if text in _FLOOR_STRINGS:
            return text
        try:
            floor = int(text)
        except ValueError:
            return None
        return floor if -1 <= floor <= 8 else None
    return None


def clean_number(value, low, high):
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    if not math.isfinite(value) or value < low or value > high:
        return None
    return round(float(value), 3)


def clean_short(value, pattern=_SHORT_RE, default=""):
    if value is None:
        return default
    if not isinstance(value, str):
        return None
    text = value.strip()
    return text if pattern.match(text) else None


def clean_position(msg):
    """floor/x/y/z/yaw из сообщения; None, если что-то невалидно."""
    floor = clean_floor(msg.get("floor"))
    x = clean_number(msg.get("x"), -1000, 1000)
    y = clean_number(msg.get("y"), -100, 200)
    z = clean_number(msg.get("z"), -1000, 1000)
    yaw = clean_number(msg.get("yaw"), -100, 100)
    if None in (floor, x, y, z, yaw):
        return None
    return {"floor": floor, "x": x, "y": y, "z": z, "yaw": yaw}


# ---------------------------------------------------------------------------
# Комнаты и протокол игры
# ---------------------------------------------------------------------------

class Player:
    __slots__ = ("id", "name", "conn", "state")

    def __init__(self, player_id, name, conn):
        self.id = player_id
        self.name = name
        self.conn = conn
        self.state = {"floor": 4, "x": 0.0, "y": 0.0, "z": 0.0,
                      "yaw": 0.0, "pitch": 0.0, "anim": "idle", "held": ""}

    def public(self):
        result = {"id": self.id, "name": self.name}
        result.update(self.state)
        return result


class Room:
    __slots__ = ("code", "players", "host_id", "events", "last_activity")

    def __init__(self, code, now):
        self.code = code
        self.players = {}            # id -> Player, порядок = порядок входа
        self.host_id = None
        self.events = deque(maxlen=MAX_EVENTS_PER_ROOM)
        self.last_activity = now


class Connection:
    """Одно WebSocket-соединение игры. send_json задаёт транспортный слой."""

    def __init__(self, send_json):
        self.send_json = send_json
        self.room_code = None
        self.player_id = None
        self.authenticated = False
        self.malformed = 0
        self._rate = {}              # тип -> deque[timestamps]
        self._last_rate_error = 0.0

    def rate_ok(self, kind, now):
        for key in ("_all", kind):
            limit, window = RATE_LIMITS[key]
            stamps = self._rate.setdefault(key, deque())
            while stamps and stamps[0] <= now - window:
                stamps.popleft()
            if len(stamps) >= limit:
                return False
        for key in ("_all", kind):
            self._rate[key].append(now)
        return True

    def error(self, message):
        try:
            self.send_json({"t": "error", "message": message})
        except Exception:
            pass

    def rate_error(self, now):
        # Ошибка о лимите — не чаще раза в 5 секунд, иначе спам породит спам.
        if now - self._last_rate_error >= 5.0:
            self._last_rate_error = now
            self.error("слишком много сообщений, подождите немного")


class SchoolGame:
    """Все комнаты мультиплеера. Потокобезопасно: один lock на состояние,
    отправка сообщений — вне lock'а, чтобы медленный клиент не тормозил всех."""

    def __init__(self, clock=time.time):
        self._clock = clock
        self._lock = threading.Lock()
        self._rooms = {}             # code -> Room
        self._connections = set()

    # -- жизненный цикл соединения ----------------------------------------
    def register(self, conn):
        """False, если достигнут глобальный лимит соединений."""
        with self._lock:
            self._cleanup_locked(self._clock())
            if len(self._connections) >= MAX_CONNECTIONS:
                return False
            self._connections.add(conn)
            return True

    def disconnect(self, conn):
        sends = []
        with self._lock:
            self._connections.discard(conn)
            room = self._rooms.get(conn.room_code) if conn.room_code else None
            if room is not None and conn.player_id in room.players:
                del room.players[conn.player_id]
                room.last_activity = self._clock()
                sends.append((list(room.players.values()),
                              {"t": "leave", "id": conn.player_id}))
                if not room.players:
                    del self._rooms[room.code]
                elif room.host_id == conn.player_id:
                    room.host_id = next(iter(room.players))
                    sends.append((list(room.players.values()),
                                  {"t": "host", "hostId": room.host_id}))
            conn.room_code = None
            conn.player_id = None
        self._deliver(sends)

    def _cleanup_locked(self, now):
        stale = [code for code, room in self._rooms.items()
                 if not room.players or now - room.last_activity > ROOM_IDLE_TTL]
        for code in stale:
            room = self._rooms.pop(code)
            for player in room.players.values():
                player.conn.room_code = None
                player.conn.player_id = None

    # -- отправка -----------------------------------------------------------
    @staticmethod
    def _deliver(sends):
        for players, message in sends:
            for player in players:
                try:
                    player.conn.send_json(message)
                except Exception:
                    pass  # мёртвое соединение уберёт его собственный поток

    # -- входящие сообщения -------------------------------------------------
    def handle_text(self, conn, text):
        """Обработать одно текстовое сообщение. False — соединение закрыть."""
        now = self._clock()
        try:
            msg = json.loads(text)
        except (ValueError, TypeError):
            return self._malformed(conn, "не JSON")
        if not isinstance(msg, dict) or not isinstance(msg.get("t"), str):
            return self._malformed(conn, "ожидается объект с полем t")
        kind = msg["t"]
        if kind not in RATE_LIMITS:
            conn.error("неизвестный тип сообщения")
            return True
        if not conn.rate_ok(kind, now):
            if kind not in _SILENT_RATE_TYPES:
                conn.rate_error(now)
            return True
        conn.malformed = 0
        handler = getattr(self, "_msg_" + kind)
        try:
            handler(conn, msg, now)
        except Exception:
            conn.error("внутренняя ошибка сервера игры")
        return True

    def _malformed(self, conn, message):
        conn.malformed += 1
        conn.error(message)
        return conn.malformed < MAX_MALFORMED

    def _room_of(self, conn):
        if not conn.room_code:
            return None, None
        room = self._rooms.get(conn.room_code)
        if room is None or conn.player_id not in room.players:
            return None, None
        return room, room.players[conn.player_id]

    def _require_room(self, conn):
        room, player = self._room_of(conn)
        if room is None:
            conn.error("сначала создайте комнату или войдите по коду")
        return room, player

    # -- auth / create / join -------------------------------------------------
    def _msg_auth(self, conn, msg, now):
        if conn.authenticated:
            conn.send_json({"t": "auth_ok"})
            return
        password = msg.get("password")
        ok = False
        if isinstance(password, str) and 1 <= len(password) <= 128:
            digest = hashlib.sha256(password.encode("utf-8")).hexdigest()
            ok = hmac.compare_digest(digest, MULTIPLAYER_PASSWORD_SHA256)
        if not ok:
            conn.error("Неверный пароль мультиплеера")
            return
        conn.authenticated = True
        conn.send_json({"t": "auth_ok"})

    def _require_auth(self, conn):
        if not conn.authenticated:
            conn.error("сначала введите пароль мультиплеера")
            return False
        return True

    def _msg_create(self, conn, msg, now):
        if not self._require_auth(conn):
            return
        name = clean_name(msg.get("name"))
        if name is None:
            conn.error("имя: 1-24 символа, буквы, цифры, пробел, точка, дефис")
            return
        if conn.room_code:
            conn.error("вы уже в комнате")
            return
        with self._lock:
            self._cleanup_locked(now)
            if len(self._rooms) >= MAX_ROOMS:
                conn.error("сервер переполнен, попробуйте позже")
                return
            code = self._new_code_locked()
            room = Room(code, now)
            self._rooms[code] = room
            self._add_player_locked(conn, room, name, now)

    def _msg_join(self, conn, msg, now):
        if not self._require_auth(conn):
            return
        name = clean_name(msg.get("name"))
        if name is None:
            conn.error("имя: 1-24 символа, буквы, цифры, пробел, точка, дефис")
            return
        if conn.room_code:
            conn.error("вы уже в комнате")
            return
        code = msg.get("code")
        if not isinstance(code, str):
            conn.error("нужен код комнаты")
            return
        code = code.strip().upper()
        with self._lock:
            self._cleanup_locked(now)
            room = self._rooms.get(code)
            if room is None:
                conn.error("комната с таким кодом не найдена")
                return
            if len(room.players) >= MAX_PLAYERS_PER_ROOM:
                conn.error("комната заполнена")
                return
            self._add_player_locked(conn, room, name, now)

    def _new_code_locked(self):
        while True:
            code = "".join(secrets.choice(CODE_ALPHABET)
                           for _ in range(CODE_LENGTH))
            if code not in self._rooms:
                return code

    def _add_player_locked(self, conn, room, name, now):
        player = Player(secrets.token_hex(6), name, conn)
        room.players[player.id] = player
        if room.host_id is None:
            room.host_id = player.id
        room.last_activity = now
        conn.room_code = room.code
        conn.player_id = player.id
        joined = {
            "t": "joined",
            "code": room.code,
            "selfId": player.id,
            "hostId": room.host_id,
            "players": [p.public() for p in room.players.values()],
            "events": list(room.events),
        }
        others = [p for p in room.players.values() if p.id != player.id]
        # joined шлём под lock'ом ради порядка (раньше любых player-апдейтов);
        # send_json транспортного слоя неблокирующий (очередь на соединение),
        # поэтому медленный клиент lock не удерживает.
        try:
            conn.send_json(joined)
        except Exception:
            pass
        self._deliver([(others, {"t": "player", "player": player.public()})])

    # -- state / teachers -----------------------------------------------------
    def _msg_state(self, conn, msg, now):
        with self._lock:
            room, player = self._require_room(conn)
            if room is None:
                return
            position = clean_position(msg)
            pitch = clean_number(msg.get("pitch", 0), -10, 10)
            anim = clean_short(msg.get("anim"), default="idle")
            held = clean_short(msg.get("held"), default="")
            if position is None or pitch is None or anim is None or held is None:
                conn.error("невалидное состояние игрока")
                return
            player.state.update(position)
            player.state.update({"pitch": pitch, "anim": anim or "idle",
                                 "held": held})
            room.last_activity = now
            others = [p for p in room.players.values() if p.id != player.id]
            message = {"t": "player", "player": player.public()}
        self._deliver([(others, message)])

    def _msg_teachers(self, conn, msg, now):
        with self._lock:
            room, player = self._require_room(conn)
            if room is None:
                return
            if room.host_id != player.id:
                return  # учителей шлёт только хост, остальных молча игнорируем
            raw_list = msg.get("list")
            if not isinstance(raw_list, list) or len(raw_list) > 16:
                conn.error("невалидный список учителей")
                return
            teachers = []
            for item in raw_list:
                if not isinstance(item, dict):
                    conn.error("невалидный список учителей")
                    return
                position = clean_position(item)
                teacher_id = clean_short(item.get("id"), _ID_RE)
                state = clean_short(item.get("state"), default="")
                if position is None or not teacher_id or state is None:
                    conn.error("невалидный список учителей")
                    return
                teacher = {"id": teacher_id, "state": state}
                teacher.update(position)
                teachers.append(teacher)
            room.last_activity = now
            others = [p for p in room.players.values() if p.id != player.id]
        self._deliver([(others, {"t": "teachers", "list": teachers})])

    # -- event / chat / ping ----------------------------------------------------
    def _msg_event(self, conn, msg, now):
        kind = clean_short(msg.get("kind"), _KIND_RE)
        event_id = clean_short(msg.get("id"), _ID_RE)
        if not kind or not event_id:
            conn.error("событию нужны kind и id (короткие строки)")
            return
        data = msg.get("data")
        try:
            encoded = json.dumps(data, ensure_ascii=False)
        except (TypeError, ValueError):
            conn.error("data события не сериализуется в JSON")
            return
        if len(encoded.encode("utf-8")) > MAX_EVENT_DATA_BYTES:
            conn.error("data события слишком большое")
            return
        data = json.loads(encoded)  # глубокая копия, без сюрпризов типов
        with self._lock:
            room, player = self._require_room(conn)
            if room is None:
                return
            event = {"t": "event", "kind": kind, "id": event_id,
                     "data": data, "from": player.id}
            room.events.append(event)
            room.last_activity = now
            others = [p for p in room.players.values() if p.id != player.id]
        self._deliver([(others, event)])

    def _msg_chat(self, conn, msg, now):
        text = msg.get("text")
        if not isinstance(text, str):
            conn.error("нужен текст сообщения")
            return
        text = " ".join(text.strip().split())
        if not text or len(text) > 300:
            conn.error("сообщение: 1-300 символов")
            return
        with self._lock:
            room, player = self._require_room(conn)
            if room is None:
                return
            room.last_activity = now
            everyone = list(room.players.values())
            message = {"t": "chat", "from": player.id,
                       "name": player.name, "text": text}
        # Чат — всем, включая отправителя: клиент показывает своё сообщение
        # по ответу сервера и не дублирует его локально.
        self._deliver([(everyone, message)])

    def _msg_ping(self, conn, msg, now):
        try:
            conn.send_json({"t": "pong"})
        except Exception:
            pass


def drain_buffered(rfile, sock):
    """Забрать байты, уже буферизованные buffered reader'ом HTTP-обработчика
    (клиент мог прислать первый WebSocket-фрейм в одном пакете с апгрейдом).

    Дальше читать надо сырой сокет: makefile-объект после таймаута сокета
    читать больше нельзя. Сокет на мгновение делается неблокирующим, чтобы
    peek не ждал данных, которых в буфере нет.
    """
    try:
        sock.setblocking(False)
        try:
            peeked = rfile.peek(65536)
            return rfile.read(len(peeked)) if peeked else b""
        finally:
            sock.setblocking(True)
    except (OSError, ValueError):
        return b""


def serve_connection(game, conn, source, send_raw, set_timeout=None,
                     initial_buffer=b"",
                     recv_timeout=SOCKET_RECV_TIMEOUT,
                     ping_interval=PING_INTERVAL,
                     silence_timeout=SILENCE_TIMEOUT,
                     clock=time.monotonic):
    """Транспортный цикл одного соединения: чтение, ping, мёртвый пир.

    source — сокет или buffered reader обработчика; send_raw(bytes) —
    потокобезопасная отправка сырого фрейма (очередь писателя в hub.py);
    set_timeout(seconds) — необязательный колбэк установки таймаута сокета,
    чтобы просыпаться точно к сроку ping/тишины, а не только по recv_timeout.

    Возвращает причину закрытия: 'close' (клиент прислал close), 'eof'
    (сокет закрылся/оборвался), 'protocol', 'silence' (мёртвый пир: ни
    одного фрейма дольше silence_timeout, несмотря на ping'и) или
    'malformed' (игра попросила закрыть). В любом случае соединение
    снимается с игры (leave + миграция хоста) ровно один раз здесь;
    повторный disconnect у вызывающего безвреден.
    """
    last_activity = [clock()]
    last_ping = [0.0]

    def on_activity():
        last_activity[0] = clock()

    reader = FrameReader(source, send_raw, on_activity=on_activity,
                         initial_buffer=initial_buffer)
    reason = "eof"
    try:
        while True:
            if set_timeout is not None:
                now = clock()
                deadline = min(last_activity[0] + silence_timeout,
                               last_activity[0] + ping_interval
                               if last_ping[0] <= last_activity[0]
                               else last_ping[0] + ping_interval)
                set_timeout(max(0.05, min(recv_timeout, deadline - now)))
            try:
                message = reader.read_message()
            except (socket.timeout, TimeoutError):
                now = clock()
                if now - last_activity[0] >= silence_timeout:
                    reason = "silence"
                    try:
                        send_raw(encode_frame(struct.pack("!H", 1001),
                                              opcode=0x8))
                    except OSError:
                        pass
                    break
                if now - last_activity[0] >= ping_interval \
                        and now - last_ping[0] >= ping_interval:
                    last_ping[0] = now
                    try:
                        send_raw(encode_frame(b"school", opcode=0x9))
                    except OSError:
                        break
                continue
            except WsProtocolError as exc:
                reason = "protocol"
                try:
                    send_raw(encode_frame(struct.pack("!H", exc.code),
                                          opcode=0x8))
                except OSError:
                    pass
                break
            except (EOFError, OSError):
                reason = "eof"
                break
            if message is None:  # клиент прислал close
                reason = "close"
                break
            opcode, payload = message
            if opcode != 0x1:
                conn.error("нужны только текстовые JSON-сообщения")
                continue
            try:
                text = payload.decode("utf-8")
            except UnicodeDecodeError:
                if not game.handle_text(conn, ""):
                    reason = "malformed"
                    break
                continue
            if not game.handle_text(conn, text):
                reason = "malformed"
                break
    finally:
        game.disconnect(conn)
    return reason


GAME = SchoolGame()
