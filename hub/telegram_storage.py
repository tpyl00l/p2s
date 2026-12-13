#!/usr/bin/env python3
"""Telegram-хранилище файлов для p2s-hub.

Идея: файлы лежат сообщениями в группе, бот ведёт индекс.
Закреплённое сообщение — индекс корня "/", у каждой папки своё
сообщение-индекс. В индексе только имена: файл — ссылка на сообщение
с файлом, папка — ссылка на её сообщение-индекс (если оно уже есть).

Ограничения Bot API: загрузка до 50 МБ, скачивание через getFile
только до 20 МБ, поэтому файлы режутся на куски по 19 МБ.
Сообщение-индекс ограничено 4096 символами — длинные списки делятся
на страницы.

Состояние (путь -> запись) хранится в JSON-файле. На Render free
диск эфемерный, поэтому после рестарта хаба состояние может
потеряться; сами файлы в группе при этом остаются.

Модуль инертен, пока не заданы TELEGRAM_BOT_TOKEN и TELEGRAM_CHAT_ID.
Чистые функции (пути, индекс, страницы, куски) тестируются без сети.
"""

import json
import os
import re
import threading
import urllib.error
import urllib.parse
import urllib.request
import uuid

CHUNK_SIZE = 19 * 1024 * 1024          # < 20 МБ лимита getFile
MAX_MESSAGE_LEN = 4096                 # лимит текста сообщения Telegram
API_BASE = "https://api.telegram.org"


# ---------------------------------------------------------------------------
# Пути
# ---------------------------------------------------------------------------

def normalize_path(path):
    """Приводит путь к виду '/a/b' ('/' для корня). '..' не выпускает выше корня."""
    if not path:
        return "/"
    parts = []
    for part in str(path).replace("\\", "/").split("/"):
        if part in ("", "."):
            continue
        if part == "..":
            if parts:
                parts.pop()
            continue
        parts.append(part)
    return "/" + "/".join(parts)


def parent_path(path):
    path = normalize_path(path)
    if path == "/":
        return None
    parent = path.rsplit("/", 1)[0]
    return parent or "/"


def join_path(folder, name):
    folder = normalize_path(folder)
    name = str(name).strip().strip("/")
    if not name:
        return folder
    return normalize_path(folder.rstrip("/") + "/" + name)


# ---------------------------------------------------------------------------
# Состояние: {путь: {type, message_id, file_id, chunks[], size}}
# ---------------------------------------------------------------------------

def empty_state():
    return {"entries": {"/": {"type": "folder", "message_id": None}}}


def ensure_folder(state, path):
    """Создаёт запись папки и всех её родителей, если их ещё нет."""
    path = normalize_path(path)
    entries = state.setdefault("entries", {})
    current = "/"
    entries.setdefault("/", {"type": "folder", "message_id": None})
    for part in [p for p in path.split("/") if p]:
        current = join_path(current, part)
        if current not in entries:
            entries[current] = {"type": "folder", "message_id": None}
    return entries[path]


def add_file_entry(state, path, message_id=None, file_id=None, chunks=None, size=None):
    path = normalize_path(path)
    ensure_folder(state, parent_path(path) or "/")
    entry = {
        "type": "file",
        "message_id": message_id,
        "file_id": file_id,
        "chunks": chunks or [],
        "size": size,
    }
    state["entries"][path] = entry
    return entry


def list_dir(state, path="/"):
    """Прямые дети папки: [(имя, полный_путь, запись)], папки первыми."""
    path = normalize_path(path)
    prefix = "/" if path == "/" else path + "/"
    children = []
    for entry_path, entry in state.get("entries", {}).items():
        if entry_path == path or not entry_path.startswith(prefix):
            continue
        rest = entry_path[len(prefix):]
        if not rest or "/" in rest:
            continue
        children.append((rest, entry_path, entry))
    children.sort(key=lambda item: (item[2].get("type") != "folder", item[0].lower()))
    return children


# ---------------------------------------------------------------------------
# Индекс папки
# ---------------------------------------------------------------------------

def message_link(chat_id, message_id):
    """Ссылка https://t.me/c/<внутренний_id>/<message_id> для супергруппы.

    Работает только для участников группы. Для обычных чатов и каналов
    без username такой ссылки нет — возвращаем None.
    """
    if chat_id is None or message_id is None:
        return None
    text = str(chat_id).strip()
    if text.startswith("-100") and text[4:].isdigit():
        return "https://t.me/c/{}/{}".format(text[4:], message_id)
    return None


def _escape_md(text):
    return re.sub(r"([\\`*_\[\]()~>#+\-=|{}.!])", r"\\\1", str(text))


def render_index_lines(state, path="/", chat_id=None):
    """Строки индекса папки: заголовок + имена (файлы и папки ссылками)."""
    path = normalize_path(path)
    lines = ["📂 *{}*".format(_escape_md(path))]
    children = list_dir(state, path)
    if not children:
        lines.append("_(пусто)_")
    for name, _full, entry in children:
        link = message_link(chat_id, entry.get("message_id"))
        if entry.get("type") == "folder":
            label = "📁 {}/".format(name)
        else:
            label = "📄 {}".format(name)
        if link:
            lines.append("[{}]({})".format(_escape_md(label), link))
        else:
            lines.append(_escape_md(label))
    parent = parent_path(path)
    if parent is not None:
        parent_entry = state.get("entries", {}).get(parent, {})
        link = message_link(chat_id, parent_entry.get("message_id"))
        if link:
            lines.append("[⬆️ ..]({})".format(link))
    return lines


def paginate_lines(lines, max_len=MAX_MESSAGE_LEN):
    """Делит строки на страницы <= max_len символов, не разрезая строки.

    Слишком длинная одна строка обрезается, чтобы страница не превысила лимит.
    """
    pages = []
    current = ""
    for line in lines:
        if len(line) > max_len:
            line = line[: max_len - 1] + "…"
        candidate = line if not current else current + "\n" + line
        if len(candidate) <= max_len:
            current = candidate
        else:
            pages.append(current)
            current = line
    if current or not pages:
        pages.append(current)
    return pages


def render_index_pages(state, path="/", chat_id=None, max_len=MAX_MESSAGE_LEN):
    return paginate_lines(render_index_lines(state, path, chat_id), max_len)


# ---------------------------------------------------------------------------
# Куски файлов
# ---------------------------------------------------------------------------

def chunk_ranges(size, chunk_size=CHUNK_SIZE):
    """[(offset, length), ...] для файла размером size. Пустой файл — один кусок 0."""
    if size < 0:
        raise ValueError("size must be >= 0")
    if chunk_size <= 0:
        raise ValueError("chunk_size must be > 0")
    if size == 0:
        return [(0, 0)]
    ranges = []
    offset = 0
    while offset < size:
        length = min(chunk_size, size - offset)
        ranges.append((offset, length))
        offset += length
    return ranges


def split_bytes(data, chunk_size=CHUNK_SIZE):
    return [data[o:o + n] for o, n in chunk_ranges(len(data), chunk_size)]


# ---------------------------------------------------------------------------
# Клиент Bot API и хранилище
# ---------------------------------------------------------------------------

class TelegramError(RuntimeError):
    pass


class TelegramStorage:
    """Хранилище поверх Bot API. Без токена/чата — configured=False, всё inert."""

    def __init__(self, token=None, chat_id=None, state_file=None):
        self.token = token if token is not None else os.environ.get("TELEGRAM_BOT_TOKEN", "")
        self.chat_id = chat_id if chat_id is not None else os.environ.get("TELEGRAM_CHAT_ID", "")
        self.state_file = state_file or os.environ.get(
            "TELEGRAM_STATE_FILE",
            os.path.join(os.path.dirname(os.path.abspath(__file__)), "telegram_state.json"),
        )
        self._lock = threading.Lock()
        self.state = self._load_state()

    @property
    def configured(self):
        return bool(self.token and self.chat_id)

    # --- состояние -------------------------------------------------------
    def _load_state(self):
        try:
            with open(self.state_file, "r", encoding="utf-8") as fh:
                state = json.load(fh)
            if isinstance(state, dict) and isinstance(state.get("entries"), dict):
                ensure_folder(state, "/")
                return state
        except (OSError, ValueError):
            pass
        return empty_state()

    def _save_state(self):
        tmp = self.state_file + ".tmp"
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(self.state, fh, ensure_ascii=False, indent=2)
        os.replace(tmp, self.state_file)

    # --- Bot API ---------------------------------------------------------
    def _api(self, method, params=None, files=None, timeout=60):
        """Вызов Bot API. Токен в URL — никогда не логировать URL целиком."""
        if not self.configured:
            raise TelegramError("Telegram не настроен (нет TELEGRAM_BOT_TOKEN/TELEGRAM_CHAT_ID)")
        url = "{}/bot{}/{}".format(API_BASE, self.token, method)
        if files:
            boundary = "p2s-" + uuid.uuid4().hex
            body = b""
            for key, value in (params or {}).items():
                body += ("--{}\r\nContent-Disposition: form-data; name=\"{}\"\r\n\r\n{}\r\n"
                         .format(boundary, key, value)).encode("utf-8")
            for key, (filename, data) in files.items():
                body += ("--{}\r\nContent-Disposition: form-data; name=\"{}\"; "
                         "filename=\"{}\"\r\nContent-Type: application/octet-stream\r\n\r\n"
                         .format(boundary, key, filename)).encode("utf-8")
                body += data + b"\r\n"
            body += "--{}--\r\n".format(boundary).encode("utf-8")
            headers = {"Content-Type": "multipart/form-data; boundary=" + boundary}
        else:
            body = urllib.parse.urlencode(params or {}).encode("utf-8")
            headers = {"Content-Type": "application/x-www-form-urlencoded"}
        request = urllib.request.Request(url, data=body, headers=headers, method="POST")
        try:
            with urllib.request.urlopen(request, timeout=timeout) as response:
                payload = json.loads(response.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            detail = exc.read().decode("utf-8", "replace")[:500]
            raise TelegramError("Bot API {} HTTP {}: {}".format(method, exc.code, detail))
        except (urllib.error.URLError, TimeoutError, ValueError) as exc:
            raise TelegramError("Bot API {} failed: {}".format(method, exc))
        if not payload.get("ok"):
            raise TelegramError("Bot API {} error: {}".format(method, payload.get("description")))
        return payload.get("result")

    # --- индекс ----------------------------------------------------------
    def publish_index(self, path="/"):
        """Отправляет/обновляет сообщение-индекс папки. Корень закрепляет."""
        path = normalize_path(path)
        with self._lock:
            ensure_folder(self.state, path)
            pages = render_index_pages(self.state, path, self.chat_id)
            entry = self.state["entries"][path]
            message_id = entry.get("message_id")
            # Первая страница — основное сообщение папки, остальные отдельными.
            if message_id:
                try:
                    self._api("editMessageText", {
                        "chat_id": self.chat_id, "message_id": message_id,
                        "text": pages[0], "parse_mode": "MarkdownV2",
                        "disable_web_page_preview": "true",
                    })
                except TelegramError:
                    message_id = None  # сообщение удалили — отправим заново
            if not message_id:
                result = self._api("sendMessage", {
                    "chat_id": self.chat_id, "text": pages[0],
                    "parse_mode": "MarkdownV2", "disable_web_page_preview": "true",
                })
                message_id = result["message_id"]
                entry["message_id"] = message_id
                if path == "/":
                    try:
                        self._api("pinChatMessage", {
                            "chat_id": self.chat_id, "message_id": message_id,
                            "disable_notification": "true",
                        })
                    except TelegramError:
                        pass  # нет прав на закреп — индекс всё равно отправлен
            for page in pages[1:]:
                self._api("sendMessage", {
                    "chat_id": self.chat_id, "text": page,
                    "parse_mode": "MarkdownV2", "disable_web_page_preview": "true",
                })
            self._save_state()
            return message_id

    # --- файлы -----------------------------------------------------------
    def upload_bytes(self, data, dest_path):
        """Загружает байты кусками по 19 МБ и регистрирует файл в индексе."""
        dest_path = normalize_path(dest_path)
        name = dest_path.rsplit("/", 1)[-1]
        chunks = []
        parts = split_bytes(data)
        for index, part in enumerate(parts):
            filename = name if len(parts) == 1 else "{}.part{:03d}".format(name, index + 1)
            result = self._api(
                "sendDocument",
                {"chat_id": self.chat_id,
                 "caption": "{} (часть {}/{})".format(dest_path, index + 1, len(parts))},
                files={"document": (filename, part)},
                timeout=300,
            )
            document = result.get("document") or {}
            chunks.append({
                "message_id": result.get("message_id"),
                "file_id": document.get("file_id"),
                "size": len(part),
            })
        with self._lock:
            add_file_entry(
                self.state, dest_path,
                message_id=chunks[0]["message_id"] if chunks else None,
                file_id=chunks[0]["file_id"] if chunks else None,
                chunks=chunks, size=len(data),
            )
            self._save_state()
        self.publish_index(parent_path(dest_path) or "/")
        return chunks

    def upload_file(self, local_path, dest_path=None):
        with open(local_path, "rb") as fh:
            data = fh.read()
        if dest_path is None:
            dest_path = "/" + os.path.basename(local_path)
        return self.upload_bytes(data, dest_path)

    def download_bytes(self, path):
        """Скачивает файл по кускам через getFile (каждый кусок < 20 МБ)."""
        path = normalize_path(path)
        entry = self.state.get("entries", {}).get(path)
        if not entry or entry.get("type") != "file":
            raise TelegramError("Файл не найден в индексе: {}".format(path))
        chunks = entry.get("chunks") or (
            [{"file_id": entry.get("file_id")}] if entry.get("file_id") else [])
        if not chunks:
            raise TelegramError("У файла нет file_id, скачать через Bot API нельзя: {}".format(path))
        out = b""
        for chunk in chunks:
            info = self._api("getFile", {"file_id": chunk["file_id"]})
            file_path = info.get("file_path")
            if not file_path:
                raise TelegramError("getFile не вернул file_path")
            url = "{}/file/bot{}/{}".format(API_BASE, self.token, file_path)
            try:
                with urllib.request.urlopen(url, timeout=300) as response:
                    out += response.read()
            except (urllib.error.URLError, TimeoutError) as exc:
                raise TelegramError("Скачивание куска не удалось: {}".format(exc))
        return out

    # --- webhook ---------------------------------------------------------
    def handle_update(self, update):
        """Обрабатывает update от Telegram. Возвращает словарь-описание действия."""
        if not self.configured:
            return {"ok": False, "error": "telegram not configured"}
        message = (update or {}).get("message") or {}
        text = (message.get("text") or "").strip()
        document = message.get("document")

        if document:
            # Подпись к документу трактуем как папку назначения, по умолчанию корень.
            folder = normalize_path(message.get("caption") or "/")
            name = document.get("file_name") or "file_{}".format(document.get("file_unique_id", "x"))
            path = join_path(folder, name)
            with self._lock:
                add_file_entry(
                    self.state, path,
                    message_id=message.get("message_id"),
                    file_id=document.get("file_id"),
                    chunks=[{"message_id": message.get("message_id"),
                             "file_id": document.get("file_id"),
                             "size": document.get("file_size")}],
                    size=document.get("file_size"),
                )
                self._save_state()
            self.publish_index(folder)
            return {"ok": True, "action": "stored", "path": path}

        if text.startswith("/ls"):
            parts = text.split(maxsplit=1)
            path = normalize_path(parts[1] if len(parts) > 1 else "/")
            with self._lock:
                ensure_folder(self.state, path)
                self._save_state()
            self.publish_index(path)
            return {"ok": True, "action": "ls", "path": path}

        if text.startswith("/start") or text.startswith("/help"):
            self._api("sendMessage", {
                "chat_id": self.chat_id,
                "text": "Хранилище p2s. Команды: /ls [папка] — индекс папки. "
                        "Пришли документ с подписью-папкой (например /docs), "
                        "чтобы положить его в эту папку.",
            })
            return {"ok": True, "action": "help"}

        return {"ok": True, "action": "ignored"}
