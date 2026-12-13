#!/usr/bin/env python3
"""Агент p2s (Python, только стандартная библиотека).

Переменные окружения:
    HUB_URL            базовый URL хаба, например https://hub.example.com
    AGENT_TOKEN        токен агента (передаётся как Authorization: Bearer ...)
    AGENT_NAME         имя этого агента/пира
    HEARTBEAT_INTERVAL интервал heartbeat в секундах (необязательно, по умолчанию 30)

Команды:
    run                цикл: heartbeat + опрос входящих сообщений
    send <peer> <text...>  отправить сообщение пиру ("*" — всем)
    inbox              забрать и напечатать входящие сообщения
"""

import argparse
import json
import os
import platform
import socket
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

LANG = "python"
DEFAULT_HEARTBEAT_INTERVAL = 30
HTTP_TIMEOUT = 10


def get_config():
    """Прочитать обязательные переменные окружения или выйти с понятной ошибкой."""
    hub_url = os.environ.get("HUB_URL", "").strip().rstrip("/")
    token = os.environ.get("AGENT_TOKEN", "").strip()
    name = os.environ.get("AGENT_NAME", "").strip()

    missing = [
        var
        for var, value in (
            ("HUB_URL", hub_url),
            ("AGENT_TOKEN", token),
            ("AGENT_NAME", name),
        )
        if not value
    ]
    if missing:
        print(
            "Ошибка: не заданы обязательные переменные окружения: "
            + ", ".join(missing),
            file=sys.stderr,
        )
        print(
            "Пример: HUB_URL=https://hub.example.com AGENT_TOKEN=... "
            "AGENT_NAME=my-server python3 agent.py run",
            file=sys.stderr,
        )
        sys.exit(1)

    return hub_url, token, name


def get_heartbeat_interval():
    raw = os.environ.get("HEARTBEAT_INTERVAL", "").strip()
    if not raw:
        return DEFAULT_HEARTBEAT_INTERVAL
    try:
        interval = float(raw)
    except ValueError:
        print(
            f"Предупреждение: некорректный HEARTBEAT_INTERVAL={raw!r}, "
            f"использую {DEFAULT_HEARTBEAT_INTERVAL} с",
            file=sys.stderr,
        )
        return DEFAULT_HEARTBEAT_INTERVAL
    if interval <= 0:
        print(
            "Предупреждение: HEARTBEAT_INTERVAL должен быть > 0, "
            f"использую {DEFAULT_HEARTBEAT_INTERVAL} с",
            file=sys.stderr,
        )
        return DEFAULT_HEARTBEAT_INTERVAL
    return interval


def collect_ips():
    """Собрать IP-адреса хоста, не падая при ошибках DNS/сокетов."""
    ips = []
    try:
        hostname = socket.gethostname()
        for ip in socket.gethostbyname_ex(hostname)[2]:
            if ip not in ips:
                ips.append(ip)
    except OSError:
        pass

    return ips


def listening_ports():
    """Слушающие TCP-порты из /proc/net/tcp и /proc/net/tcp6 (состояние 0A = LISTEN)."""
    ports = set()
    for path in ("/proc/net/tcp", "/proc/net/tcp6"):
        try:
            with open(path, "r", encoding="utf-8", errors="ignore") as fh:
                lines = fh.readlines()
        except OSError:
            continue  # не Linux или нет доступа — просто пропускаем

        for line in lines[1:]:  # первая строка — заголовок
            fields = line.split()
            if len(fields) < 4:
                continue
            local_address, state = fields[1], fields[3]
            if state != "0A":
                continue
            try:
                port_hex = local_address.rsplit(":", 1)[1]
                ports.add(int(port_hex, 16))
            except (IndexError, ValueError):
                continue

    return sorted(ports)


def uptime_seconds():
    try:
        with open("/proc/uptime", "r", encoding="utf-8") as fh:
            return float(fh.read().split()[0])
    except (OSError, ValueError, IndexError):
        return 0.0


def load_average():
    try:
        return float(os.getloadavg()[0])
    except (OSError, AttributeError, IndexError):
        return 0.0


def http_request(method, url, token, payload=None):
    """Выполнить HTTP-запрос к хабу и вернуть распарсенный JSON (или {})."""
    data = None
    headers = {
        "Authorization": f"Bearer {token}",
        "Accept": "application/json",
    }
    if payload is not None:
        data = json.dumps(payload).encode("utf-8")
        headers["Content-Type"] = "application/json"

    request = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(request, timeout=HTTP_TIMEOUT) as response:
            body = response.read().decode("utf-8", errors="replace").strip()
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", errors="replace").strip() if exc.fp else ""
        raise RuntimeError(f"хаб вернул HTTP {exc.code}: {body or exc.reason}") from exc
    except urllib.error.URLError as exc:
        raise RuntimeError(f"не удалось подключиться к хабу ({url}): {exc.reason}") from exc

    if not body:
        return {}
    try:
        return json.loads(body)
    except json.JSONDecodeError:
        return {"raw": body}


def heartbeat(hub_url, token, name):
    payload = {
        "name": name,
        "hostname": socket.gethostname(),
        "ips": collect_ips(),
        "ports": listening_ports(),
        "uptime": uptime_seconds(),
        "load": load_average(),
        "os": f"{platform.system()} {platform.release()}".strip(),
        "lang": LANG,
    }
    return http_request("POST", f"{hub_url}/api/agent/heartbeat", token, payload)


def send_message(hub_url, token, name, peer, text):
    payload = {"from": name, "to": peer, "payload": text}
    return http_request("POST", f"{hub_url}/api/agent/send", token, payload)


def fetch_inbox(hub_url, token, name):
    query = urllib.parse.urlencode({"name": name})
    result = http_request("GET", f"{hub_url}/api/agent/messages?{query}", token)
    if isinstance(result, dict):
        messages = result.get("messages", [])
        return messages if isinstance(messages, list) else []
    return []


def print_messages(messages):
    if not messages:
        print("Входящих сообщений нет.")
        return
    for message in messages:
        if isinstance(message, dict):
            sender = message.get("from", "?")
            ts = message.get("ts", "")
            payload = message.get("payload", "")
            prefix = f"[{ts}] " if ts else ""
            print(f"{prefix}{sender}: {payload}")
        else:
            print(message)


def cmd_run(args):
    hub_url, token, name = get_config()
    interval = get_heartbeat_interval()
    print(
        f"Агент '{name}' запущен, хаб: {hub_url}, heartbeat каждые {interval:g} с. "
        "Ctrl+C — выход."
    )
    try:
        while True:
            try:
                result = heartbeat(hub_url, token, name)
                pending = result.get("pending") if isinstance(result, dict) else None
                if pending is not None:
                    print(f"heartbeat ok, ожидающих сообщений: {pending}")
                else:
                    print(f"heartbeat ok: {json.dumps(result, ensure_ascii=False)}")

                messages = fetch_inbox(hub_url, token, name)
                if messages:
                    print_messages(messages)
            except RuntimeError as exc:
                print(f"Ошибка: {exc}", file=sys.stderr)
            time.sleep(interval)
    except KeyboardInterrupt:
        print("\nОстановлено.")
    return 0


def cmd_send(args):
    hub_url, token, name = get_config()
    text = " ".join(args.text)
    try:
        result = send_message(hub_url, token, name, args.peer, text)
    except RuntimeError as exc:
        print(f"Ошибка: {exc}", file=sys.stderr)
        return 1
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0


def cmd_inbox(args):
    hub_url, token, name = get_config()
    try:
        messages = fetch_inbox(hub_url, token, name)
    except RuntimeError as exc:
        print(f"Ошибка: {exc}", file=sys.stderr)
        return 1
    print_messages(messages)
    return 0


def build_parser():
    parser = argparse.ArgumentParser(
        prog="agent.py",
        description="Агент p2s: heartbeat, отправка и получение сообщений через хаб.",
    )
    subparsers = parser.add_subparsers(dest="command")

    subparsers.add_parser(
        "run", help="цикл: heartbeat каждые HEARTBEAT_INTERVAL с + опрос сообщений"
    )

    send_parser = subparsers.add_parser(
        "send", help='отправить сообщение пиру ("*" — всем)'
    )
    send_parser.add_argument("peer", help='имя получателя или "*" для рассылки всем')
    send_parser.add_argument("text", nargs="+", help="текст сообщения")

    subparsers.add_parser("inbox", help="забрать и напечатать входящие сообщения")

    return parser


def main(argv=None):
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.command == "run":
        return cmd_run(args)
    if args.command == "send":
        return cmd_send(args)
    if args.command == "inbox":
        return cmd_inbox(args)

    parser.print_help()
    return 0


if __name__ == "__main__":
    sys.exit(main())
