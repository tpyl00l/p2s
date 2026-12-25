#!/usr/bin/env python3
"""p2s-hub: один лёгкий сервис на чистом stdlib.

Роли:
- публичный сайт проекта (GET /, /styles.css) и панель администратора
  с авторизацией на том же домене (GET /panel, POST /login, /logout);
- watchdog: следит за машинами InstaBox и боксами Prized, будит/поднимает их по API;
- relay: серверы общаются peer-to-peer через хаб (heartbeat/send/inbox);
- Telegram-хранилище: webhook бота (см. telegram_storage.py);
- мультиплеер игры «Побег учеников из школы»: публичный WebSocket
  /school-ws, комнаты в памяти (см. school_ws.py);
- анонимный счётчик пасхалки игры: /school-easteregg хранит только
  общее число нажатий в памяти, без идентификаторов игроков;
- анонимная статистика игры: /school-stats хранит только два общих
  числа (первые запуски и запуски), время последних событий и часовые
  корзины запусков за 24 часа в памяти, без данных устройств;
- GET /health без авторизации — его дёргает Cloudflare Worker по cron,
  чтобы бесплатный Render-сервис не засыпал.

Состояние (реестр серверов и очереди сообщений) — в памяти и теряется
при рестарте хаба. Секреты только из переменных окружения, в логи не пишутся.
"""

import collections
import hashlib
import hmac
import html
import json
import os
import queue
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

try:
    from telegram_storage import TelegramStorage, TelegramError
    import school_ws
    import proxy_xray
except ImportError:  # запуск как модуль пакета
    from hub.telegram_storage import TelegramStorage, TelegramError
    from hub import school_ws
    from hub import proxy_xray

INSTABOX_API = "https://api.instabox.sh"
PRIZED_API = "https://api.prized.dev/api/v1"
MAX_BODY = 1024 * 1024                 # 1 МБ на запрос
MAX_QUEUE_PER_PEER = 200               # сообщений на одного получателя
MESSAGE_TTL = 3600                     # сообщения живут 1 час
ONLINE_WINDOW = 90                     # heartbeat свежее 90 c = онлайн
SESSION_TTL = 7 * 24 * 3600
EASTEREGG_PATH = "/school-easteregg"
EASTEREGG_RATE_LIMIT = 60              # инкрементов в скользящее окно
EASTEREGG_RATE_WINDOW = 60.0           # секунд
EASTEREGG_MAX_DRAIN = 64 * 1024        # тело не читаем по смыслу, только дренируем
EASTEREGG_CORS_HEADERS = {
    "Access-Control-Allow-Origin": "*",
    "Access-Control-Allow-Methods": "GET, POST, OPTIONS",
    "Access-Control-Allow-Headers": "Content-Type",
    "Access-Control-Max-Age": "86400",
    "Cache-Control": "no-store",
}
STATS_PATH = "/school-stats"
STATS_INSTALL_PATH = "/school-stats/install"
STATS_LAUNCH_PATH = "/school-stats/launch"
STATS_RATE_LIMIT = 120                # принятых POST суммарно в окно
STATS_RATE_WINDOW = 60.0              # секунд
STATS_CORS_HEADERS = dict(EASTEREGG_CORS_HEADERS)

STARTED_AT = time.time()

# Публичный сайт лежит рядом с hub.py, а не в cwd: на Render рабочая папка —
# корень репозитория, стартовая команда python3 hub/hub.py.
PUBLIC_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "public")
# Только эти два файла отдаются наружу; никаких путей от пользователя.
PUBLIC_FILES = {
    "/": ("index.html", "text/html; charset=utf-8"),
    "/styles.css": ("styles.css", "text/css; charset=utf-8"),
}
_PUBLIC_FALLBACK = {
    "index.html": ("<!DOCTYPE html><html lang=\"ru\"><head><meta charset=\"utf-8\">"
                   "<title>nomoonlight</title></head><body>"
                   "<h1>nomoonlight</h1><p>Сайт временно недоступен. "
                   "<a href=\"/panel\">Панель управления</a></p></body></html>"),
    "styles.css": "body{font-family:system-ui,sans-serif}",
}
_public_cache = {}


def public_file(name):
    """Содержимое публичного файла (кэш в памяти) или запасная страница."""
    if name not in _public_cache:
        try:
            with open(os.path.join(PUBLIC_DIR, name), "r", encoding="utf-8") as handle:
                _public_cache[name] = handle.read()
        except OSError as exc:
            log("публичный файл {} не читается: {}".format(name, exc))
            _public_cache[name] = _PUBLIC_FALLBACK.get(name, "")
    return _public_cache[name]

# --- общее состояние (в памяти) ---------------------------------------------
_lock = threading.Lock()
_servers = {}          # name -> характеристики от агента + last_seen
_queues = {}           # name -> [сообщения]
_instabox_cache = {"machines": [], "updated_at": None, "error": None}
_prized_cache = {"boxes": [], "updated_at": None, "error": None}
_telegram = None       # ленивая инициализация


def log(message):
    stamp = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    print("[{}] {}".format(stamp, message), flush=True)


def env(name, default=""):
    return os.environ.get(name, default)


class EasterEggCounter:
    """Анонимный счётчик пасхалки: только общее число и метки rate-limit.

    Никаких IP, User-Agent, кук, тел запросов или иных идентификаторов
    здесь нет и быть не должно: лимит глобальный, а не на игрока.
    Состояние только в памяти и сбрасывается при рестарте хаба.
    """

    def __init__(self, limit=EASTEREGG_RATE_LIMIT,
                 window=EASTEREGG_RATE_WINDOW):
        self.limit = limit
        self.window = float(window)
        self._count = 0
        self._hits = collections.deque()  # monotonic-метки принятых POST
        self._lock = threading.Lock()

    def count(self):
        with self._lock:
            return self._count

    def increment(self, now=None):
        """(принято, счётчик, retry_after_сек) для одного POST."""
        if now is None:
            now = time.monotonic()
        with self._lock:
            cutoff = now - self.window
            while self._hits and self._hits[0] <= cutoff:
                self._hits.popleft()
            if len(self._hits) >= self.limit:
                retry_after = max(1, int(self._hits[0] + self.window - now + 0.999))
                return False, self._count, retry_after
            self._hits.append(now)
            self._count += 1
            return True, self._count, 0


_easteregg_counter = EasterEggCounter()


class SchoolStatsCounter:
    """Анонимная статистика игры: только два общих числа в памяти.

    installs — приблизительное число первых запусков (клиент шлёт install
    один раз при первом запуске на устройстве по локальному флагу без ID;
    переустановка или очистка данных посчитается снова), launches — общее
    число запусков. Никаких IP, User-Agent, кук, тел запросов, имён/моделей
    устройств, геолокации или рекламных идентификаторов здесь нет: лимит
    глобальный, а не на игрока. Состояние сбрасывается при рестарте хаба.
    """

    def __init__(self, limit=STATS_RATE_LIMIT, window=STATS_RATE_WINDOW):
        self.limit = limit
        self.window = float(window)
        self._installs = 0
        self._launches = 0
        self._last_install_at = None   # epoch последнего принятого install
        self._last_launch_at = None    # epoch последнего принятого launch
        self._launches_by_hour = {}    # epoch начала часа UTC -> запусков
        self._hits = collections.deque()  # monotonic-метки принятых POST
        self._lock = threading.Lock()

    @staticmethod
    def _iso(epoch):
        if epoch is None:
            return None
        return datetime.fromtimestamp(
            epoch, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    def _snapshot_locked(self, wall_now):
        # Часовые корзины только за последние 24 часа, старые выбрасываем.
        current_hour = int(wall_now // 3600) * 3600
        oldest = current_hour - 23 * 3600
        self._launches_by_hour = {
            hour: count for hour, count in self._launches_by_hour.items()
            if hour >= oldest}
        by_hour = {}
        for offset in range(24):
            hour = oldest + offset * 3600
            by_hour[self._iso(hour)] = self._launches_by_hour.get(hour, 0)
        return {"installs": self._installs,
                "launches": self._launches,
                "last_install_at": self._iso(self._last_install_at),
                "last_launch_at": self._iso(self._last_launch_at),
                "launches_by_hour": by_hour}

    def snapshot(self, wall_now=None):
        if wall_now is None:
            wall_now = time.time()
        with self._lock:
            return self._snapshot_locked(wall_now)

    def increment(self, kind, now=None, wall_now=None):
        """(принято, снимок статистики, retry_after_сек) для одного POST."""
        if kind not in ("install", "launch"):
            raise ValueError("kind должен быть install или launch")
        if now is None:
            now = time.monotonic()
        if wall_now is None:
            wall_now = time.time()
        with self._lock:
            cutoff = now - self.window
            while self._hits and self._hits[0] <= cutoff:
                self._hits.popleft()
            if len(self._hits) >= self.limit:
                retry_after = max(1, int(self._hits[0] + self.window - now + 0.999))
                return False, self._snapshot_locked(wall_now), retry_after
            self._hits.append(now)
            if kind == "install":
                self._installs += 1
                self._last_install_at = wall_now
            else:
                self._launches += 1
                self._last_launch_at = wall_now
                hour = int(wall_now // 3600) * 3600
                self._launches_by_hour[hour] = \
                    self._launches_by_hour.get(hour, 0) + 1
            snapshot = self._snapshot_locked(wall_now)
            state = self._state_locked()
        _schedule_stats_save(state)
        return True, snapshot, 0

    def _state_locked(self):
        return {"installs": self._installs, "launches": self._launches,
                "last_install_at": self._last_install_at,
                "last_launch_at": self._last_launch_at,
                "launches_by_hour": {str(h): c for h, c in
                                     self._launches_by_hour.items()}}

    def state(self):
        with self._lock:
            return self._state_locked()

    def restore(self, state):
        with self._lock:
            self._installs = max(0, int(state.get("installs") or 0))
            self._launches = max(0, int(state.get("launches") or 0))
            self._last_install_at = state.get("last_install_at")
            self._last_launch_at = state.get("last_launch_at")
            self._launches_by_hour = {
                int(h): int(c) for h, c in
                (state.get("launches_by_hour") or {}).items()}


_stats_counter = SchoolStatsCounter()

# --- персистентность статистики в Backblaze B2 (опционально) ----------------
# Без B2_* в окружении поведение прежнее: счётчики только в памяти.
# С B2_* состояние пишется объектом school-stats.json (только общие числа,
# никаких данных устройств) и восстанавливается при старте хаба, поэтому
# рестарт Render больше не обнуляет статистику. Первый запуск без объекта
# в B2 берёт начальные числа из STATS_SEED_INSTALLS / STATS_SEED_LAUNCHES,
# чтобы уже накопленные значения не потерялись при включении.
_stats_save_lock = threading.Lock()
_stats_save_pending = {"state": None, "timer": None}


def _stats_b2_config():
    key_id = env("B2_KEY_ID").strip()
    app_key = env("B2_APP_KEY").strip()
    bucket = (env("STATS_B2_BUCKET") or env("B2_BUCKET")).strip()
    endpoint = env("B2_ENDPOINT").strip()
    if not all([key_id, app_key, bucket, endpoint]):
        return None
    endpoint = endpoint.replace("https://", "").replace("http://", "").strip("/")
    region = env("B2_REGION").strip()
    if not region:
        parts = endpoint.split(".")
        region = parts[1] if len(parts) > 2 and parts[0] == "s3" else "us-west-004"
    obj = (env("STATS_B2_OBJECT") or "school-stats.json").strip()
    return key_id, app_key, bucket, endpoint, region, obj


def _sigv4_headers(method, host, path, payload, region, access_key, secret_key):
    now = datetime.now(timezone.utc)
    amz_date = now.strftime("%Y%m%dT%H%M%SZ")
    date_stamp = now.strftime("%Y%m%d")
    payload_hash = hashlib.sha256(payload).hexdigest()
    canonical_headers = (
        "content-type:application/json\nhost:{}\n"
        "x-amz-content-sha256:{}\nx-amz-date:{}\n"
    ).format(host, payload_hash, amz_date)
    signed_headers = "content-type;host;x-amz-content-sha256;x-amz-date"
    canonical_request = "\n".join(
        [method, path, "", canonical_headers, signed_headers, payload_hash])
    scope = "{}/{}/s3/aws4_request".format(date_stamp, region)
    string_to_sign = "\n".join([
        "AWS4-HMAC-SHA256", amz_date, scope,
        hashlib.sha256(canonical_request.encode()).hexdigest()])

    def sign(key, msg):
        return hmac.new(key, msg.encode(), hashlib.sha256).digest()

    k = sign(("AWS4" + secret_key).encode(), date_stamp)
    k = sign(k, region)
    k = sign(k, "s3")
    k = sign(k, "aws4_request")
    signature = hmac.new(k, string_to_sign.encode(), hashlib.sha256).hexdigest()
    return {"Content-Type": "application/json",
            "x-amz-content-sha256": payload_hash,
            "x-amz-date": amz_date,
            "Authorization": (
                "AWS4-HMAC-SHA256 Credential={}/{}, SignedHeaders={}, "
                "Signature={}").format(access_key, scope, signed_headers,
                                       signature)}


def _stats_b2_request(method, payload=b""):
    cfg = _stats_b2_config()
    if cfg is None:
        return None
    key_id, app_key, bucket, endpoint, region, obj = cfg
    host = "{}.{}".format(bucket, endpoint)
    path = "/" + urllib.parse.quote(obj)
    headers = _sigv4_headers(method, host, path, payload, region,
                              key_id, app_key)
    request = urllib.request.Request(
        "https://{}{}".format(host, path),
        data=payload if method == "PUT" else None,
        headers=headers, method=method)
    with urllib.request.urlopen(request, timeout=20) as response:
        return response.read()


def _restore_stats_seed():
    seed = {"installs": env("STATS_SEED_INSTALLS"),
            "launches": env("STATS_SEED_LAUNCHES")}
    if seed["installs"] or seed["launches"]:
        _stats_counter.restore(seed)
        log("статистика игры: начальные числа взяты из STATS_SEED_*")
        return True
    return False


def load_stats_from_b2():
    if _stats_b2_config() is None:
        # B2 ещё не подключён: seed всё равно применяем, иначе рестарт
        # при деплое обнулит уже накопленные счётчики.
        return _restore_stats_seed()
    try:
        raw = _stats_b2_request("GET")
        _stats_counter.restore(json.loads(raw.decode("utf-8")))
        log("статистика игры восстановлена из B2")
        return True
    except urllib.error.HTTPError as exc:
        if exc.code != 404:
            log("статистика игры: B2 GET HTTP {}, старт с нуля".format(exc.code))
            return False
    except Exception as exc:  # сеть/JSON: не роняем хаб ради счётчиков
        log("статистика игры: не удалось прочитать B2 ({}), старт с нуля"
            .format(type(exc).__name__))
        return False
    if _restore_stats_seed():
        _schedule_stats_save(_stats_counter.state())
    return True


def _flush_stats_save():
    with _stats_save_lock:
        state = _stats_save_pending["state"]
        _stats_save_pending["state"] = None
        _stats_save_pending["timer"] = None
    if state is None:
        return
    try:
        _stats_b2_request("PUT", json.dumps(state).encode("utf-8"))
    except Exception as exc:
        log("статистика игры: не удалось записать в B2 ({})"
            .format(type(exc).__name__))


def _schedule_stats_save(state):
    if _stats_b2_config() is None:
        return
    with _stats_save_lock:
        _stats_save_pending["state"] = state
        if _stats_save_pending["timer"] is None:
            timer = threading.Timer(5.0, _flush_stats_save)
            timer.daemon = True
            _stats_save_pending["timer"] = timer
            timer.start()


# ---------------------------------------------------------------------------
# Сессии панели
# ---------------------------------------------------------------------------

def _session_secret():
    secret = env("SESSION_SECRET")
    if secret:
        return secret.encode("utf-8")
    # Fallback: выводим из пароля панели, чтобы работало без отдельной настройки.
    return hashlib.sha256(("p2s-session:" + env("PANEL_PASSWORD")).encode("utf-8")).digest()


def make_session_cookie():
    expires = str(int(time.time()) + SESSION_TTL)
    signature = hmac.new(_session_secret(), expires.encode(), hashlib.sha256).hexdigest()
    return "{}.{}".format(expires, signature)


def check_session_cookie(value):
    if not value or "." not in value or not env("PANEL_PASSWORD"):
        return False
    expires, _, signature = value.partition(".")
    try:
        if int(expires) < time.time():
            return False
    except ValueError:
        return False
    expected = hmac.new(_session_secret(), expires.encode(), hashlib.sha256).hexdigest()
    return hmac.compare_digest(signature, expected)


# ---------------------------------------------------------------------------
# InstaBox API
# ---------------------------------------------------------------------------

def instabox_request(method, path, body=None, timeout=20):
    """Запрос к InstaBox API. Ключ не логируется. Бросает RuntimeError при ошибке."""
    key = env("INSTABOX_API_KEY")
    if not key:
        raise RuntimeError("INSTABOX_API_KEY не задан")
    data = json.dumps(body).encode("utf-8") if body is not None else None
    headers = {
        "Authorization": "Bearer " + key,
        "Accept": "application/json",
        "Content-Type": "application/json",
    }
    if method in ("POST", "PUT", "PATCH", "DELETE"):
        headers["Idempotency-Key"] = str(uuid.uuid4())
    request = urllib.request.Request(INSTABOX_API + path, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            raw = response.read()
            return json.loads(raw.decode("utf-8")) if raw.strip() else {}
    except urllib.error.HTTPError as exc:
        detail = exc.read().decode("utf-8", "replace")[:500]
        raise RuntimeError("InstaBox {} {} HTTP {}: {}".format(method, path, exc.code, detail))
    except (urllib.error.URLError, TimeoutError, ValueError) as exc:
        raise RuntimeError("InstaBox {} {} failed: {}".format(method, path, exc))


def list_instabox_machines():
    result = instabox_request("GET", "/v1/machines")
    machines = result.get("machines", []) if isinstance(result, dict) else []
    with _lock:
        _instabox_cache["machines"] = machines
        _instabox_cache["updated_at"] = time.time()
        _instabox_cache["error"] = None
    return machines


def parse_iso_time(value):
    if not value:
        return None
    try:
        return datetime.fromisoformat(str(value).replace("Z", "+00:00")).timestamp()
    except ValueError:
        return None


def watchdog_once(now=None):
    """Один проход watchdog. Возвращает список выполненных действий (для тестов/логов).

    keep-alive: будим заснувшие сами (wake) и поднимаем остановленные вручную
    (resume/start). on-demand: заснувшие сами не трогаем, поднимаем только
    вручную остановленные. Cooldown не пробиваем — ждём.
    """
    actions = []
    if not env("INSTABOX_API_KEY"):
        return actions
    mode = env("INSTABOX_MODE", "keep-alive").strip().lower()
    if mode not in ("keep-alive", "on-demand"):
        log("watchdog: неизвестный INSTABOX_MODE={!r}, использую keep-alive".format(mode))
        mode = "keep-alive"
    now = time.time() if now is None else now
    machines = list_instabox_machines()
    for machine in machines:
        machine_id = machine.get("id")
        name = machine.get("name") or machine_id
        state = str(machine.get("state") or "").lower()
        if not machine_id or state in ("running", "starting", "resuming", "creating"):
            continue
        cooldown_until = parse_iso_time(machine.get("cooldownUntil"))
        if cooldown_until and cooldown_until > now:
            wait = int(cooldown_until - now)
            log("watchdog: {} в cooldown ещё {} c, ждём".format(name, wait))
            actions.append(("cooldown-wait", machine_id))
            continue
        auto_paused = bool(machine.get("autoSuspendedAt"))
        verb = None
        if state in ("suspended", "paused"):
            if auto_paused:
                if mode == "keep-alive":
                    verb = "wake"
            else:
                verb = "resume"
        elif state == "stopped":
            verb = "start"
        elif state in ("error", "failed"):
            log("watchdog: {} в состоянии {}, вручную через дашборд InstaBox".format(name, state))
            actions.append(("error-state", machine_id))
            continue
        if verb:
            instabox_request("POST", "/v1/machines/{}/{}".format(
                urllib.parse.quote(str(machine_id), safe=""), verb), {})
            log("watchdog: {} ({}) -> {}".format(name, state, verb))
            actions.append((verb, machine_id))
    return actions


# ---------------------------------------------------------------------------
# Prized API
# ---------------------------------------------------------------------------

def prized_request(method, path, body=None, timeout=20):
    """Запрос к Prized API. Ключ не логируется. Бросает RuntimeError при ошибке."""
    key = env("PRIZED_API_KEY")
    if not key:
        raise RuntimeError("PRIZED_API_KEY не задан")
    data = json.dumps(body).encode("utf-8") if body is not None else None
    headers = {
        "Authorization": "Bearer " + key,
        "Accept": "application/json",
        "Content-Type": "application/json",
    }
    if method in ("POST", "PUT", "PATCH", "DELETE"):
        headers["Idempotency-Key"] = str(uuid.uuid4())
    request = urllib.request.Request(PRIZED_API + path, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            raw = response.read()
            return json.loads(raw.decode("utf-8")) if raw.strip() else {}
    except urllib.error.HTTPError as exc:
        detail = exc.read().decode("utf-8", "replace")[:500]
        raise RuntimeError("Prized {} {} HTTP {}: {}".format(method, path, exc.code, detail))
    except (urllib.error.URLError, TimeoutError, ValueError) as exc:
        raise RuntimeError("Prized {} {} failed: {}".format(method, path, exc))


def list_prized_boxes():
    result = prized_request("GET", "/boxes?live=1")
    boxes = result.get("boxes", []) if isinstance(result, dict) else []
    with _lock:
        _prized_cache["boxes"] = boxes
        _prized_cache["updated_at"] = time.time()
        _prized_cache["error"] = None
    return boxes


# Состояния Prized, при которых бокс уже работает, переходит между
# состояниями или удаляется: watchdog их не трогает.
_PRIZED_SKIP_STATES = (
    "running", "starting", "resuming", "waking", "suspending", "pausing",
    "stopping", "creating", "deleting", "deleted",
)
_PRIZED_ASLEEP_STATES = ("paused", "suspended", "stopped")


def prized_watchdog_once(now=None):
    """Один проход watchdog по Prized. Возвращает список выполненных действий.

    keep-alive: будим заснувшие боксы (wake). on-demand: спящие не трогаем,
    пробуждение только вручную из панели. Cooldown у Prized нет, но работающий
    бокс сжигает баланс аккаунта, поэтому keep-alive — это расход денег.
    """
    actions = []
    if not env("PRIZED_API_KEY"):
        return actions
    mode = env("PRIZED_MODE", "keep-alive").strip().lower()
    if mode not in ("keep-alive", "on-demand"):
        log("watchdog: неизвестный PRIZED_MODE={!r}, использую keep-alive".format(mode))
        mode = "keep-alive"
    boxes = list_prized_boxes()
    for box in boxes:
        if not isinstance(box, dict):
            continue
        box_id = box.get("id")
        name = box.get("hostname") or box_id
        state = str(box.get("observedState") or "").lower()
        if not box_id or state in _PRIZED_SKIP_STATES:
            continue
        if state in ("error", "failed"):
            log("watchdog: Prized {} в состоянии {}, вручную через дашборд Prized".format(name, state))
            actions.append(("error-state", box_id))
            continue
        if state not in _PRIZED_ASLEEP_STATES:
            log("watchdog: Prized {} в неизвестном состоянии {!r}, пропускаю".format(name, state))
            actions.append(("unknown-state", box_id))
            continue
        if mode == "keep-alive":
            prized_request("POST", "/boxes/{}/wake".format(
                urllib.parse.quote(str(box_id), safe="")), {})
            log("watchdog: Prized {} ({}) -> wake".format(name, state))
            actions.append(("wake", box_id))
    return actions


def watchdog_loop():
    interval = 60
    try:
        interval = max(15, int(env("WATCHDOG_INTERVAL", "60")))
    except ValueError:
        pass
    # Каждый провайдер в своём try/except: падение одного не блокирует другого,
    # ошибка записывается в кэш именно этого провайдера для панели.
    providers = (
        ("InstaBox", "INSTABOX_API_KEY", watchdog_once, _instabox_cache),
        ("Prized", "PRIZED_API_KEY", prized_watchdog_once, _prized_cache),
    )
    while True:
        for label, key_name, run_once, cache in providers:
            if not env(key_name):
                continue
            try:
                run_once()
            except Exception as exc:  # watchdog никогда не должен ронять хаб
                with _lock:
                    cache["error"] = str(exc)
                log("watchdog {} error: {}".format(label, exc))
        time.sleep(interval)


# ---------------------------------------------------------------------------
# Реестр серверов и relay-очереди
# ---------------------------------------------------------------------------

def _prune_queue(queue, now):
    queue[:] = [m for m in queue if m["expires_at"] > now]
    if len(queue) > MAX_QUEUE_PER_PEER:
        del queue[: len(queue) - MAX_QUEUE_PER_PEER]


def register_heartbeat(data):
    now = time.time()
    name = str(data.get("name") or "").strip()
    if not name:
        raise ValueError("name обязателен")
    with _lock:
        _servers[name] = {
            "name": name,
            "hostname": data.get("hostname"),
            "ips": data.get("ips") or [],
            "ports": data.get("ports") or [],
            "uptime": data.get("uptime"),
            "load": data.get("load"),
            "os": data.get("os"),
            "lang": data.get("lang"),
            "last_seen": now,
        }
        queue = _queues.setdefault(name, [])
        _prune_queue(queue, now)
        return len(queue)


def queue_message(sender, recipient, payload):
    """Кладёт сообщение получателю (или всем известным при to='*'). Возвращает число доставок."""
    now = time.time()
    message = {
        "id": uuid.uuid4().hex,
        "from": sender,
        "to": recipient,
        "payload": payload,
        "ts": now,
        "expires_at": now + MESSAGE_TTL,
    }
    with _lock:
        if recipient == "*":
            targets = [name for name in _servers if name != sender]
        else:
            targets = [recipient]
        for target in targets:
            queue = _queues.setdefault(target, [])
            _prune_queue(queue, now)
            queue.append(dict(message, to=target))
            _prune_queue(queue, now)
        return len(targets)


def pop_messages(name):
    now = time.time()
    with _lock:
        queue = _queues.get(name, [])
        _prune_queue(queue, now)
        messages = list(queue)
        queue.clear()
        return messages


def servers_snapshot():
    now = time.time()
    with _lock:
        servers = []
        for server in _servers.values():
            item = dict(server)
            item["online"] = (now - server["last_seen"]) <= ONLINE_WINDOW
            item["last_seen_ago"] = int(now - server["last_seen"])
            servers.append(item)
        cache = dict(_instabox_cache)
        prized_cache = dict(_prized_cache)
    servers.sort(key=lambda s: s["name"].lower())
    return servers, cache, prized_cache


def get_telegram():
    global _telegram
    if _telegram is None:
        _telegram = TelegramStorage()
    return _telegram


# ---------------------------------------------------------------------------
# HTML панели (один файл, тёмная тема, русский UI)
# ---------------------------------------------------------------------------

_PAGE_CSS = """
body{background:#0f1115;color:#e6e6e6;font-family:system-ui,sans-serif;margin:0;padding:24px}
h1{font-size:22px} .card{background:#171a21;border:1px solid #262b36;border-radius:12px;
padding:16px;margin:12px 0} .muted{color:#9aa3b2} .ok{color:#4ade80} .bad{color:#f87171}
button{background:#2563eb;color:#fff;border:0;border-radius:8px;padding:8px 14px;cursor:pointer}
button.secondary{background:#262b36} input{background:#0f1115;color:#e6e6e6;
border:1px solid #262b36;border-radius:8px;padding:10px;width:100%;box-sizing:border-box}
table{width:100%;border-collapse:collapse} td,th{padding:6px 8px;text-align:left;
border-bottom:1px solid #262b36;vertical-align:top} code{color:#93c5fd}
"""

LOGIN_PAGE = """<!DOCTYPE html><html lang="ru"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>p2s — вход</title><style>{css}</style></head><body>
<div class="card" style="max-width:360px;margin:10vh auto">
<h1>🖥️ p2s панель</h1>
{error}
<form method="post" action="/login">
<p><input type="password" name="password" placeholder="Пароль панели" autofocus></p>
<p><button type="submit" style="width:100%">Войти</button></p>
</form></div></body></html>"""

DASHBOARD_PAGE = """<!DOCTYPE html><html lang="ru"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>p2s — серверы</title><style>{css}</style></head><body>
<h1>🖥️ p2s — серверы</h1>
<p class="muted">Хаб работает <span id="hub-uptime">…</span>.
<button class="secondary" onclick="load()">Обновить</button>
<button class="secondary" onclick="logout()">Выйти</button></p>
<div id="content">Загрузка…</div>
<script>
function esc(s){{return String(s==null?'':s).replace(/[&<>"']/g,
  c=>({{'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}}[c]))}}
function fmtUptime(s){{if(s==null)return '—';s=Math.floor(s);
  const d=Math.floor(s/86400),h=Math.floor(s%86400/3600),m=Math.floor(s%3600/60);
  return (d?d+'д ':'')+(h?h+'ч ':'')+m+'м'}}
async function act(id,verb,provider){{const q=provider?'?provider='+encodeURIComponent(provider):'';
  const r=await fetch('/api/servers/'+encodeURIComponent(id)+'/'+verb+q,
  {{method:'POST'}});const j=await r.json().catch(()=>({{}}));
  alert(r.ok?'Готово: '+verb:('Ошибка: '+(j.error||r.status)));load()}}
function fmtPct(v){{return v==null?'—':Math.round(v)+'%'}} 
async function logout(){{await fetch('/logout',{{method:'POST'}});location.href='/panel'}}
async function load(){{
  const r=await fetch('/api/servers');
  if(!r.ok){{document.getElementById('content').textContent='Нет доступа, перезагрузите страницу.';return}}
  const j=await r.json();
  document.getElementById('hub-uptime').textContent=fmtUptime(j.hub_uptime);
  let h='<div class="card"><h2>Серверы (агенты)</h2>';
  if(!j.servers.length)h+='<p class="muted">Пока никто не прислал heartbeat.</p>';
  else{{h+='<table><tr><th>Имя</th><th>Статус</th><th>Hostname</th><th>IP</th><th>Порты</th>'+
    '<th>Аптайм</th><th>Load</th><th>ОС / агент</th><th>Видели</th></tr>';
    for(const s of j.servers){{h+='<tr><td><b>'+esc(s.name)+'</b></td><td class="'+
      (s.online?'ok':'bad')+'">'+(s.online?'онлайн':'офлайн')+'</td><td>'+esc(s.hostname)+
      '</td><td><code>'+esc((s.ips||[]).join(', '))+'</code></td><td><code>'+
      esc((s.ports||[]).join(', '))+'</code></td><td>'+fmtUptime(s.uptime)+'</td><td>'+
      esc(Array.isArray(s.load)?s.load.join(' '):s.load)+'</td><td>'+esc(s.os)+' / '+
      esc(s.lang)+'</td><td>'+s.last_seen_ago+' c назад</td></tr>'}}
    h+='</table>'}}
  h+='</div><div class="card"><h2>Машины InstaBox</h2>';
  if(!j.instabox_configured)h+='<p class="muted">INSTABOX_API_KEY не задан.</p>';
  else if(j.instabox_error)h+='<p class="bad">Ошибка InstaBox: '+esc(j.instabox_error)+'</p>';
  else if(!j.instabox_machines.length)h+='<p class="muted">Машин нет или watchdog ещё не опросил API.</p>';
  else{{h+='<table><tr><th>Имя</th><th>Состояние</th><th>CPU / RAM</th><th>Cooldown до</th><th></th></tr>';
    for(const m of j.instabox_machines){{const spec=m.spec||{{}};
      h+='<tr><td><b>'+esc(m.name||m.id)+'</b><br><code>'+esc(m.id)+'</code></td><td>'+
      esc(m.state)+'</td><td>'+esc(spec.vcpus)+' / '+esc(spec.memMiB)+' MiB</td><td>'+
      esc(m.cooldownUntil||'—')+'</td><td>'+
      '<button onclick="act(\\''+esc(m.id)+'\\',\\'wake\\')">Разбудить</button> '+
      '<button class="secondary" onclick="act(\\''+esc(m.id)+'\\',\\'restart\\')">Перезапуск</button>'+
      '</td></tr>'}}
    h+='</table>'}}
  h+='</div><div class="card"><h2>Боксы Prized</h2>';
  if(!j.prized_configured)h+='<p class="muted">PRIZED_API_KEY не задан.</p>';
  else if(j.prized_error)h+='<p class="bad">Ошибка Prized: '+esc(j.prized_error)+'</p>';
  else if(!j.prized_boxes.length)h+='<p class="muted">Боксов нет или watchdog ещё не опросил API.</p>';
  else{{h+='<table><tr><th>Имя</th><th>Состояние</th><th>Тариф / тип</th><th>Регион</th>'+
    '<th>Диск</th><th>Авто-сон</th><th>CPU / RAM / диск</th><th></th></tr>';
    for(const b of j.prized_boxes){{const v=b.vitals||{{}};
      h+='<tr><td><b>'+esc(b.hostname||b.id)+'</b><br><code>'+esc(b.id)+'</code></td><td>'+
      esc(b.observedState)+'</td><td>'+esc(b.tier)+' / '+esc(b.instanceType)+'</td><td>'+
      esc(b.region)+'</td><td>'+esc(b.diskGb)+' GiB</td><td>'+
      (b.autoPauseMin==null?'—':esc(b.autoPauseMin)+' мин')+'</td><td>'+
      fmtPct(v.cpu_pct)+' / '+fmtPct(v.mem_pct)+' / '+fmtPct(v.disk_pct)+'</td><td>'+
      '<button onclick="act(\\''+esc(b.id)+'\\',\\'wake\\',\\'prized\\')">Разбудить</button>'+
      '</td></tr>'}}
    h+='</table>'}}
  h+='</div>';
  document.getElementById('content').innerHTML=h;
}}
load();setInterval(load,15000);
</script></body></html>"""


# ---------------------------------------------------------------------------
# HTTP-обработчик
# ---------------------------------------------------------------------------

class HubHandler(BaseHTTPRequestHandler):
    server_version = "p2s-hub/1.0"

    def log_message(self, fmt, *args):  # тихий лог без query-строк с секретами
        path = urllib.parse.urlparse(self.path).path
        if path == EASTEREGG_PATH or path == STATS_PATH \
                or path.startswith(STATS_PATH + "/"):
            return  # пасхалка и статистика анонимны: факт запроса не логируем
        if proxy_xray.proxy_path() and path == proxy_xray.proxy_path():
            return  # секретный путь прокси в логи не пишем
        log("{} {} {}".format(self.command, urllib.parse.urlparse(self.path).path, fmt % args))

    # --- помощники -------------------------------------------------------
    def _send(self, code, body, content_type="application/json; charset=utf-8", headers=None):
        if isinstance(body, (dict, list)):
            body = json.dumps(body, ensure_ascii=False).encode("utf-8")
        elif isinstance(body, str):
            body = body.encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        for key, value in (headers or {}).items():
            self.send_header(key, value)
        self.end_headers()
        self.wfile.write(body)

    def _read_body(self):
        length = int(self.headers.get("Content-Length") or 0)
        if length > MAX_BODY:
            raise ValueError("тело запроса больше 1 МБ")
        return self.rfile.read(length) if length else b""

    def _read_json(self):
        raw = self._read_body()
        if not raw:
            return {}
        data = json.loads(raw.decode("utf-8"))
        if not isinstance(data, dict):
            raise ValueError("ожидается JSON-объект")
        return data

    def _drain_ignored_body(self):
        """Слить тело запроса пасхалки, не разбирая и не сохраняя его.

        Возвращает False, если тело слишком большое или длина битая:
        тогда соединение закрываем, чтобы не читать чужой мусор дальше.
        """
        try:
            length = int(self.headers.get("Content-Length") or 0)
        except ValueError:
            self.close_connection = True
            return False
        if length < 0 or length > EASTEREGG_MAX_DRAIN:
            self.close_connection = True
            return False
        remaining = length
        while remaining:
            chunk = self.rfile.read(min(remaining, 8192))
            if not chunk:
                self.close_connection = True
                return False
            remaining -= len(chunk)
        return True

    def _handle_easteregg(self, method):
        """Анонимный счётчик пасхалки: GET читает, POST считает, OPTIONS — CORS.

        Тело, куки и заголовки игрока игнорируются полностью; в памяти
        только общее число и глобальный rate-limit без идентификаторов.
        """
        if not self._drain_ignored_body():
            self._send(413, {"ok": False, "error": "тело запроса слишком большое"},
                       headers=dict(EASTEREGG_CORS_HEADERS))
            return
        if method == "OPTIONS":
            self._send(204, b"", headers=dict(EASTEREGG_CORS_HEADERS))
        elif method == "GET":
            self._send(200, {"count": _easteregg_counter.count()},
                       headers=dict(EASTEREGG_CORS_HEADERS))
        else:  # POST
            accepted, count, retry_after = _easteregg_counter.increment()
            if accepted:
                self._send(200, {"ok": True, "count": count},
                           headers=dict(EASTEREGG_CORS_HEADERS))
            else:
                headers = dict(EASTEREGG_CORS_HEADERS)
                headers["Retry-After"] = str(retry_after)
                self._send(429, {"ok": False, "error": "rate limit",
                                 "count": count, "retry_after": retry_after},
                           headers=headers)

    def _handle_stats(self, method, path):
        """Анонимная статистика игры: GET читает, POST считает, OPTIONS — CORS.

        Тело, куки и заголовки игрока игнорируются полностью; в памяти
        только два общих числа и глобальный rate-limit без идентификаторов.
        """
        if not self._drain_ignored_body():
            self._send(413, {"ok": False, "error": "тело запроса слишком большое"},
                       headers=dict(STATS_CORS_HEADERS))
            return
        if method == "OPTIONS":
            self._send(204, b"", headers=dict(STATS_CORS_HEADERS))
        elif method == "GET" and path == STATS_PATH:
            self._send(200, _stats_counter.snapshot(),
                       headers=dict(STATS_CORS_HEADERS))
        elif method == "POST" and path in (STATS_INSTALL_PATH,
                                           STATS_LAUNCH_PATH):
            kind = "install" if path == STATS_INSTALL_PATH else "launch"
            accepted, snapshot, retry_after = _stats_counter.increment(kind)
            if accepted:
                self._send(200, snapshot, headers=dict(STATS_CORS_HEADERS))
            else:
                headers = dict(STATS_CORS_HEADERS)
                headers["Retry-After"] = str(retry_after)
                body = {"ok": False, "error": "rate limit",
                        "retry_after": retry_after}
                body.update(snapshot)
                self._send(429, body, headers=headers)
        else:
            self._send(404, {"ok": False, "error": "не найдено"},
                       headers=dict(STATS_CORS_HEADERS))

    def _session_ok(self):
        cookie = self.headers.get("Cookie") or ""
        for part in cookie.split(";"):
            name, _, value = part.strip().partition("=")
            if name == "p2s_session":
                return check_session_cookie(value)
        return False

    def _agent_ok(self):
        token = env("AGENT_TOKEN")
        if not token:
            return False
        header = self.headers.get("Authorization") or ""
        return hmac.compare_digest(header, "Bearer " + token)

    # --- WebSocket мультиплеера игры --------------------------------------
    def _handle_school_ws(self):
        """GET /school-ws с апгрейдом до WebSocket (протокол — school_ws.py).

        Публичный эндпоинт без авторизации: игра подключается с телефона
        и из браузера, комнатный код — единственный «ключ». Панель и
        публичный сайт этот путь не используют.
        """
        upgrade = (self.headers.get("Upgrade") or "").lower()
        connection = (self.headers.get("Connection") or "").lower()
        key = self.headers.get("Sec-WebSocket-Key") or ""
        version = self.headers.get("Sec-WebSocket-Version") or ""
        if upgrade != "websocket" or "upgrade" not in connection or not key \
                or version != "13":
            self._send(426, {"error": "нужен WebSocket-апгрейд (RFC 6455)"},
                       headers={"Upgrade": "websocket"})
            return
        self.close_connection = True
        # Исходящая очередь на соединение: send_json никогда не блокируется
        # на медленном клиенте, пишет в сокет отдельный поток. Переполнилась
        # очередь — клиент безнадёжно отстал, соединение закрываем.
        outbox = queue.Queue(maxsize=256)
        writer_stop = threading.Event()

        def send_raw(data):
            try:
                outbox.put_nowait(data)
            except queue.Full:
                try:
                    self.connection.shutdown(2)
                except OSError:
                    pass

        def send_json(message):
            send_raw(school_ws.encode_frame(
                json.dumps(message, ensure_ascii=False)))

        def writer():
            while not writer_stop.is_set():
                try:
                    data = outbox.get(timeout=1.0)
                except queue.Empty:
                    continue
                if data is None:
                    return
                try:
                    self.wfile.write(data)
                    self.wfile.flush()
                except OSError:
                    # Писать некому — будим читателя, чтобы соединение
                    # снялось с игры (leave/миграция хоста), а не висело.
                    try:
                        self.connection.shutdown(2)
                    except OSError:
                        pass
                    return

        conn = school_ws.Connection(send_json)
        if not school_ws.GAME.register(conn):
            self._send(503, {"error": "сервер игры переполнен"})
            return
        try:
            self.connection.settimeout(school_ws.SOCKET_RECV_TIMEOUT)
            handshake = (
                "HTTP/1.1 101 Switching Protocols\r\n"
                "Upgrade: websocket\r\n"
                "Connection: Upgrade\r\n"
                "Sec-WebSocket-Accept: {}\r\n\r\n"
            ).format(school_ws.accept_key(key))
            self.wfile.write(handshake.encode("ascii"))
            self.wfile.flush()
            # Байты после заголовков апгрейда могли уже осесть в буфере
            # rfile; забираем их и дальше читаем сырой сокет (makefile
            # после таймаута читать нельзя — см. school_ws.drain_buffered).
            leftover = school_ws.drain_buffered(self.rfile, self.connection)
            self.connection.settimeout(school_ws.SOCKET_RECV_TIMEOUT)
            threading.Thread(target=writer, daemon=True,
                             name="school-ws-writer").start()
            log("school-ws: подключение {}".format(self.client_address[0]))
            # Чтение, WebSocket ping при тишине и закрытие мёртвого пира
            # (полуоткрытое соединение за прокси) — в school_ws; цикл сам
            # снимает игрока с комнаты при любом исходе.
            reason = school_ws.serve_connection(
                school_ws.GAME, conn, self.connection, send_raw,
                set_timeout=self.connection.settimeout,
                initial_buffer=leftover)
            if reason == "silence":
                log("school-ws: {} молчал дольше {}с, отключён".format(
                    self.client_address[0], int(school_ws.SILENCE_TIMEOUT)))
                try:
                    self.connection.shutdown(2)
                except OSError:
                    pass
        finally:
            school_ws.GAME.disconnect(conn)
            writer_stop.set()
            try:
                outbox.put_nowait(None)
            except queue.Full:
                pass

    # --- GET -------------------------------------------------------------
    def do_GET(self):
        parsed = urllib.parse.urlparse(self.path)
        path = parsed.path
        if proxy_xray.proxy_path() and path == proxy_xray.proxy_path():
            # Личный прокси: WebSocket-апгрейд прозрачно уходит в Xray.
            # Без апгрейда путь неотличим от несуществующего.
            upgrade = (self.headers.get("Upgrade") or "").lower()
            if upgrade != "websocket":
                self._send(404, {"error": "не найдено"})
                return
            try:
                proxy_xray.handle_ws_upgrade(
                    self, school_ws.drain_buffered)
            except Exception as exc:
                log("proxy ws error: {}".format(type(exc).__name__))
            return
        if path == school_ws.WS_PATH:
            try:
                self._handle_school_ws()
            except Exception as exc:
                log("GET {} error: {}".format(path, exc))
            return
        if path == EASTEREGG_PATH:
            try:
                self._handle_easteregg("GET")
            except Exception:
                self._send(500, {"ok": False, "error": "внутренняя ошибка"},
                           headers=dict(EASTEREGG_CORS_HEADERS))
            return
        if path == STATS_PATH or path.startswith(STATS_PATH + "/"):
            try:
                self._handle_stats("GET", path)
            except Exception:
                self._send(500, {"ok": False, "error": "внутренняя ошибка"},
                           headers=dict(STATS_CORS_HEADERS))
            return
        try:
            if path == "/health":
                self._send(200, {"ok": True, "service": "p2s-hub",
                                 "uptime": int(time.time() - STARTED_AT)})
            elif path in PUBLIC_FILES:
                filename, content_type = PUBLIC_FILES[path]
                self._send(200, public_file(filename), content_type,
                           {"Cache-Control": "public, max-age=300"})
            elif path == "/panel":
                if self._session_ok():
                    self._send(200, DASHBOARD_PAGE.format(css=_PAGE_CSS),
                               "text/html; charset=utf-8")
                else:
                    error = ""
                    if not env("PANEL_PASSWORD"):
                        error = '<p class="bad">PANEL_PASSWORD не задан на сервере.</p>'
                    self._send(200, LOGIN_PAGE.format(css=_PAGE_CSS, error=error),
                               "text/html; charset=utf-8")
            elif path == "/api/servers":
                if not self._session_ok():
                    self._send(401, {"error": "нужна авторизация панели"})
                    return
                servers, cache, prized_cache = servers_snapshot()
                self._send(200, {
                    "ok": True,
                    "hub_uptime": int(time.time() - STARTED_AT),
                    "servers": servers,
                    "instabox_configured": bool(env("INSTABOX_API_KEY")),
                    "instabox_machines": cache["machines"],
                    "instabox_error": cache["error"],
                    "prized_configured": bool(env("PRIZED_API_KEY")),
                    "prized_boxes": prized_cache["boxes"],
                    "prized_error": prized_cache["error"],
                })
            elif path == "/api/agent/messages":
                if not self._agent_ok():
                    self._send(401, {"error": "неверный AGENT_TOKEN"})
                    return
                name = (urllib.parse.parse_qs(parsed.query).get("name") or [""])[0]
                if not name:
                    self._send(400, {"error": "нужен параметр name"})
                    return
                self._send(200, {"ok": True, "messages": pop_messages(name)})
            else:
                self._send(404, {"error": "не найдено"})
        except Exception as exc:
            log("GET {} error: {}".format(path, exc))
            self._send(500, {"error": "внутренняя ошибка"})

    # --- POST ------------------------------------------------------------
    def do_POST(self):
        parsed = urllib.parse.urlparse(self.path)
        path = parsed.path
        if path == EASTEREGG_PATH:
            try:
                self._handle_easteregg("POST")
            except Exception:
                self._send(500, {"ok": False, "error": "внутренняя ошибка"},
                           headers=dict(EASTEREGG_CORS_HEADERS))
            return
        if path == STATS_PATH or path.startswith(STATS_PATH + "/"):
            try:
                self._handle_stats("POST", path)
            except Exception:
                self._send(500, {"ok": False, "error": "внутренняя ошибка"},
                           headers=dict(STATS_CORS_HEADERS))
            return
        try:
            if path == "/login":
                form = urllib.parse.parse_qs(self._read_body().decode("utf-8", "replace"))
                password = (form.get("password") or [""])[0]
                expected = env("PANEL_PASSWORD")
                if not expected:
                    self._send(503, {"error": "PANEL_PASSWORD не задан"})
                elif hmac.compare_digest(password, expected):
                    cookie = ("p2s_session={}; Path=/; HttpOnly; SameSite=Lax; Max-Age={}"
                              .format(make_session_cookie(), SESSION_TTL))
                    self._send(303, b"", "text/html; charset=utf-8",
                               {"Location": "/panel", "Set-Cookie": cookie})
                else:
                    page = LOGIN_PAGE.format(
                        css=_PAGE_CSS, error='<p class="bad">Неверный пароль.</p>')
                    self._send(401, page, "text/html; charset=utf-8")
            elif path == "/logout":
                self._read_body()
                self._send(200, {"ok": True}, headers={
                    "Set-Cookie": "p2s_session=; Path=/; HttpOnly; SameSite=Lax; Max-Age=0"})
            elif path.startswith("/api/servers/") and (
                    path.endswith("/wake") or path.endswith("/restart")):
                self._read_body()
                if not self._session_ok():
                    self._send(401, {"error": "нужна авторизация панели"})
                    return
                parts = path.strip("/").split("/")
                machine_id = urllib.parse.unquote(parts[2]) if len(parts) == 4 else ""
                verb = parts[3] if len(parts) == 4 else ""
                if not machine_id:
                    self._send(400, {"error": "нужен id машины"})
                    return
                # ?provider=prized — бокс Prized, без параметра — машина InstaBox.
                provider = (urllib.parse.parse_qs(parsed.query).get("provider")
                            or ["instabox"])[0].lower()
                if provider not in ("instabox", "prized"):
                    self._send(400, {"error": "неизвестный provider: {}".format(provider)})
                    return
                if provider == "prized":
                    if verb == "restart":
                        # У Prized нет restart; suspend+wake не имитируем.
                        self._send(501, {"error": "перезапуск для Prized не поддерживается, "
                                                  "доступно только пробуждение"})
                        return
                    if not env("PRIZED_API_KEY"):
                        self._send(503, {"error": "Prized не настроен: задайте PRIZED_API_KEY"})
                        return
                    try:
                        result = prized_request(
                            "POST", "/boxes/{}/wake".format(
                                urllib.parse.quote(machine_id, safe="")), {})
                    except RuntimeError as exc:
                        self._send(502, {"error": str(exc)})
                        return
                    log("panel: Prized {} -> wake".format(machine_id))
                    self._send(200, {"ok": True, "action": verb,
                                     "provider": provider, "result": result})
                    return
                if not env("INSTABOX_API_KEY"):
                    self._send(503, {"error": "InstaBox не настроен: задайте INSTABOX_API_KEY"})
                    return
                try:
                    if verb == "wake":
                        # wake будит только заснувшую саму; для остальных watchdog
                        # и панель используют resume/start — пробуем по состоянию.
                        result = self._wake_machine(machine_id)
                    else:
                        result = instabox_request(
                            "POST", "/v1/machines/{}/restart".format(
                                urllib.parse.quote(machine_id, safe="")), {})
                except RuntimeError as exc:
                    self._send(502, {"error": str(exc)})
                    return
                log("panel: {} -> {}".format(machine_id, verb))
                self._send(200, {"ok": True, "action": verb, "result": result})
            elif path == "/api/agent/heartbeat":
                if not self._agent_ok():
                    self._send(401, {"error": "неверный AGENT_TOKEN"})
                    return
                data = self._read_json()
                try:
                    pending = register_heartbeat(data)
                except ValueError as exc:
                    self._send(400, {"error": str(exc)})
                    return
                self._send(200, {"ok": True, "pending": pending})
            elif path == "/api/agent/send":
                if not self._agent_ok():
                    self._send(401, {"error": "неверный AGENT_TOKEN"})
                    return
                data = self._read_json()
                sender = str(data.get("from") or "").strip()
                recipient = str(data.get("to") or "").strip()
                if not sender or not recipient or "payload" not in data:
                    self._send(400, {"error": "нужны from, to и payload"})
                    return
                delivered = queue_message(sender, recipient, data["payload"])
                self._send(200, {"ok": True, "delivered": delivered})
            elif path == "/telegram/webhook":
                secret = env("TELEGRAM_WEBHOOK_SECRET")
                if secret and not hmac.compare_digest(
                        self.headers.get("X-Telegram-Bot-Api-Secret-Token") or "", secret):
                    self._send(401, {"error": "неверный webhook secret"})
                    return
                storage = get_telegram()
                if not storage.configured:
                    self._read_body()
                    self._send(503, {"error": "Telegram не настроен"})
                    return
                update = self._read_json()
                try:
                    result = storage.handle_update(update)
                except TelegramError as exc:
                    log("telegram webhook error: {}".format(exc))
                    self._send(200, {"ok": False, "error": str(exc)})
                    return
                self._send(200, result)
            else:
                self._read_body()
                self._send(404, {"error": "не найдено"})
        except ValueError as exc:
            self._send(400, {"error": str(exc)})
        except Exception as exc:
            log("POST {} error: {}".format(path, exc))
            self._send(500, {"error": "внутренняя ошибка"})

    def do_OPTIONS(self):
        path = urllib.parse.urlparse(self.path).path
        if path == EASTEREGG_PATH:
            try:
                self._handle_easteregg("OPTIONS")
            except Exception:
                self._send(500, {"ok": False, "error": "внутренняя ошибка"},
                           headers=dict(EASTEREGG_CORS_HEADERS))
            return
        if path == STATS_PATH or path.startswith(STATS_PATH + "/"):
            try:
                self._handle_stats("OPTIONS", path)
            except Exception:
                self._send(500, {"ok": False, "error": "внутренняя ошибка"},
                           headers=dict(STATS_CORS_HEADERS))
            return
        self._send(404, {"error": "не найдено"})

    def _wake_machine(self, machine_id):
        """Кнопка «Разбудить»: выбирает wake/resume/start по текущему состоянию."""
        quoted = urllib.parse.quote(machine_id, safe="")
        machine = {}
        try:
            result = instabox_request("GET", "/v1/machines/{}".format(quoted))
            machine = result.get("machine", result) if isinstance(result, dict) else {}
        except RuntimeError:
            machine = {}
        cooldown_until = parse_iso_time(machine.get("cooldownUntil"))
        if cooldown_until and cooldown_until > time.time():
            raise RuntimeError("машина в cooldown до {}, разбудить нельзя".format(
                machine.get("cooldownUntil")))
        state = str(machine.get("state") or "").lower()
        if state in ("suspended", "paused"):
            verb = "wake" if machine.get("autoSuspendedAt") else "resume"
        elif state == "stopped":
            verb = "start"
        elif state == "running":
            return {"state": "running", "note": "уже работает"}
        else:
            verb = "wake"
        return instabox_request("POST", "/v1/machines/{}/{}".format(quoted, verb), {})


def main():
    port = int(env("PORT", "10000"))
    watched = []
    if env("INSTABOX_API_KEY"):
        watched.append("InstaBox ({})".format(env("INSTABOX_MODE", "keep-alive")))
    if env("PRIZED_API_KEY"):
        watched.append("Prized ({})".format(env("PRIZED_MODE", "keep-alive")))
    if watched:
        thread = threading.Thread(target=watchdog_loop, daemon=True, name="watchdog")
        thread.start()
        log("watchdog запущен, следит за: {}".format(", ".join(watched)))
    else:
        log("INSTABOX_API_KEY и PRIZED_API_KEY не заданы, watchdog выключен")
    if not env("PANEL_PASSWORD"):
        log("ВНИМАНИЕ: PANEL_PASSWORD не задан, вход в панель невозможен")
    if not env("AGENT_TOKEN"):
        log("ВНИМАНИЕ: AGENT_TOKEN не задан, агенты не смогут подключиться")
    load_stats_from_b2()
    proxy_xray.start_proxy()
    server = ThreadingHTTPServer(("0.0.0.0", port), HubHandler)
    # Долгие WebSocket-подключения игры не должны мешать остановке процесса.
    server.daemon_threads = True
    log("p2s-hub слушает порт {}".format(port))
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
