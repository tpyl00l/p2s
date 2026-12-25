#!/usr/bin/env python3
"""Личный прокси хаба: VLESS + WebSocket + постквантовое шифрование Xray.

Схема: клиент -> TLS (терминирует Render на домене) -> хаб принимает
WebSocket-апгрейд на секретном пути из PROXY_WS_PATH и прозрачно
ретранслирует TCP на локальный Xray-core (127.0.0.1:PROXY_XRAY_PORT).
Xray слушает VLESS inbound с decryption-строкой из PROXY_DECRYPTION
(mlkem768x25519plus: гибрид ML-KEM-768 + X25519, аутентификация
ML-KEM-768) и клиентами из PROXY_UUID. Исходящий трафик — freedom,
то есть выход с IP Render (регион хаба).

Бинарь Xray-core скачивается при старте из официального релиза
XTLS/Xray-core, версия и sha256 архива закреплены ниже; при несовпадении
хеша прокси не запускается, хаб продолжает работу без него.
Секреты только из env, в логи не пишутся (путь тоже секрет).
"""

import hashlib
import io
import json
import os
import socket
import subprocess
import threading
import time
import urllib.request
import zipfile

XRAY_VERSION = "v26.12.22"
XRAY_ZIP_URL = ("https://github.com/XTLS/Xray-core/releases/download/"
                "{}/Xray-linux-64.zip".format(XRAY_VERSION))
XRAY_ZIP_SHA256 = ("70d9c5eaee8950b117c1a00ee118ae1e65d3bfd4217c7447a4b37"
                   "b0cb9d7d34e")
XRAY_DIR = os.environ.get("PROXY_XRAY_DIR", "/tmp/p2s-xray")
DEFAULT_PORT = 18080

_lock = threading.Lock()
_process = None
_started = False


def _log(message):
    print("[proxy] {}".format(message), flush=True)


def proxy_path():
    path = os.environ.get("PROXY_WS_PATH", "").strip()
    return path if path.startswith("/") and len(path) > 8 else ""


def proxy_port():
    try:
        return int(os.environ.get("PROXY_XRAY_PORT", str(DEFAULT_PORT)))
    except ValueError:
        return DEFAULT_PORT


def configured():
    return bool(proxy_path() and os.environ.get("PROXY_UUID", "").strip()
                and os.environ.get("PROXY_DECRYPTION", "").strip())


def build_config():
    """Конфиг Xray из env. UUID может быть несколько через запятую."""
    uuids = [u.strip() for u in os.environ.get("PROXY_UUID", "").split(",")
             if u.strip()]
    return {
        "log": {"loglevel": "warning"},
        "inbounds": [{
            "tag": "vless-ws-in",
            "listen": "127.0.0.1",
            "port": proxy_port(),
            "protocol": "vless",
            "settings": {
                "clients": [{"id": u} for u in uuids],
                "decryption": os.environ.get("PROXY_DECRYPTION", "").strip(),
            },
            "streamSettings": {
                "network": "ws",
                "wsSettings": {"path": proxy_path()},
            },
            "sniffing": {"enabled": True,
                         "destOverride": ["http", "tls", "quic"]},
        }],
        "outbounds": [
            {"tag": "direct", "protocol": "freedom"},
            {"tag": "block", "protocol": "blackhole"},
        ],
        "dns": {"servers": ["https://cloudflare-dns.com/dns-query",
                            "1.1.1.1"]},
    }


def _download_xray():
    """Скачать и распаковать Xray с проверкой sha256. Возвращает путь."""
    os.makedirs(XRAY_DIR, exist_ok=True)
    binary = os.path.join(XRAY_DIR, "xray")
    if os.path.isfile(binary) and os.access(binary, os.X_OK):
        return binary
    _log("скачиваю Xray-core {} из официального релиза".format(XRAY_VERSION))
    request = urllib.request.Request(
        XRAY_ZIP_URL, headers={"User-Agent": "p2s-hub"})
    with urllib.request.urlopen(request, timeout=120) as response:
        data = response.read()
    digest = hashlib.sha256(data).hexdigest()
    if digest != XRAY_ZIP_SHA256:
        raise RuntimeError("sha256 архива Xray не совпал, не запускаю")
    with zipfile.ZipFile(io.BytesIO(data)) as archive:
        for name in ("xray", "geoip.dat", "geosite.dat"):
            if name in archive.namelist():
                archive.extract(name, XRAY_DIR)
    os.chmod(binary, 0o755)
    return binary


def _supervise():
    global _process
    backoff = 5
    while True:
        try:
            binary = _download_xray()
            config_path = os.path.join(XRAY_DIR, "config.json")
            with open(config_path, "w", encoding="utf-8") as handle:
                json.dump(build_config(), handle)
            os.chmod(config_path, 0o600)
            _process = subprocess.Popen(
                [binary, "run", "-c", config_path],
                stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                text=True, bufsize=1)
            _log("Xray запущен (pid {}), VLESS+WS на 127.0.0.1:{}"
                 .format(_process.pid, proxy_port()))
            for line in _process.stdout:
                line = line.strip()
                if line:
                    _log("xray: {}".format(line[:300]))
            code = _process.wait()
            _log("Xray завершился с кодом {}, перезапуск через {} c"
                 .format(code, backoff))
        except Exception as exc:
            _log("ошибка запуска Xray: {}: {}, повтор через {} c"
                 .format(type(exc).__name__, exc, backoff))
        time.sleep(backoff)
        backoff = min(backoff * 2, 120)


def start_proxy():
    """Запустить супервизор Xray в фоне, если env заданы. Идемпотентно."""
    global _started
    with _lock:
        if _started:
            return True
        if not configured():
            _log("PROXY_WS_PATH/PROXY_UUID/PROXY_DECRYPTION не заданы, "
                 "прокси выключен")
            return False
        _started = True
    thread = threading.Thread(target=_supervise, daemon=True,
                              name="proxy-xray")
    thread.start()
    return True


def _relay(source, target):
    try:
        while True:
            data = source.recv(65536)
            if not data:
                break
            target.sendall(data)
    except OSError:
        pass
    finally:
        for sock in (source, target):
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass


def handle_ws_upgrade(handler, drain_buffered):
    """Прозрачно ретранслировать WebSocket-апгрейд на локальный Xray.

    handler — HubHandler с уже распарсенными заголовками запроса;
    drain_buffered — school_ws.drain_buffered для байтов после заголовков.
    Возвращает True, если соединение обслужено (успешно или с ошибкой
    апстрима), вызывающий код больше ничего не пишет.
    """
    handler.close_connection = True
    try:
        upstream = socket.create_connection(
            ("127.0.0.1", proxy_port()), timeout=10)
    except OSError:
        handler._send(502, {"error": "прокси временно недоступен"})
        return True
    # Восстанавливаем исходный запрос как есть: метод, путь с query,
    # заголовки клиента (включая Sec-WebSocket-* и Host).
    lines = ["{} {} {}".format(handler.command, handler.path,
                               handler.request_version)]
    for name, value in handler.headers.items():
        lines.append("{}: {}".format(name, value))
    request_bytes = ("\r\n".join(lines) + "\r\n\r\n").encode(
        "latin-1", "replace")
    try:
        upstream.sendall(request_bytes)
        leftover = drain_buffered(handler.rfile, handler.connection)
        if leftover:
            upstream.sendall(leftover)
    except OSError:
        upstream.close()
        return True
    handler.connection.settimeout(None)
    upstream.settimeout(None)
    thread = threading.Thread(target=_relay,
                              args=(upstream, handler.connection),
                              daemon=True, name="proxy-relay-down")
    thread.start()
    _relay(handler.connection, upstream)
    thread.join(timeout=5)
    upstream.close()
    return True
