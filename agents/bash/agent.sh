#!/usr/bin/env bash
# Агент p2s (bash + curl, jq не требуется).
#
# Переменные окружения:
#   HUB_URL            базовый URL хаба, например https://hub.example.com
#   AGENT_TOKEN        токен агента (передаётся как Authorization: Bearer ...)
#   AGENT_NAME         имя этого агента/пира
#   HEARTBEAT_INTERVAL интервал heartbeat в секундах (необязательно, по умолчанию 30)
#
# Команды:
#   run                    цикл: heartbeat + опрос входящих сообщений
#   send <peer> <text...>  отправить сообщение пиру ("*" — всем)
#   inbox                  забрать и напечатать входящие сообщения
#   help                   справка

set -u

LANG_TAG="bash"
DEFAULT_HEARTBEAT_INTERVAL=30

print_help() {
    cat <<'EOF'
Агент p2s: heartbeat, отправка и получение сообщений через хаб.

Использование:
  agent.sh run                    цикл: heartbeat + опрос сообщений
  agent.sh send <peer> <text...>  отправить сообщение ("*" — всем)
  agent.sh inbox                  забрать и напечатать входящие сообщения
  agent.sh help                   эта справка

Переменные окружения:
  HUB_URL             базовый URL хаба, например https://hub.example.com
  AGENT_TOKEN         токен агента
  AGENT_NAME          имя этого агента/пира
  HEARTBEAT_INTERVAL  интервал heartbeat в секундах (по умолчанию 30)
EOF
}

# Проверить обязательные переменные окружения; при отсутствии — понятная ошибка.
require_config() {
    local missing=""
    [ -z "${HUB_URL:-}" ] && missing="$missing HUB_URL"
    [ -z "${AGENT_TOKEN:-}" ] && missing="$missing AGENT_TOKEN"
    [ -z "${AGENT_NAME:-}" ] && missing="$missing AGENT_NAME"
    if [ -n "$missing" ]; then
        echo "Ошибка: не заданы обязательные переменные окружения:$missing" >&2
        echo "Пример: HUB_URL=https://hub.example.com AGENT_TOKEN=... AGENT_NAME=my-server ./agent.sh run" >&2
        exit 1
    fi
    # Убрать завершающие слэши у HUB_URL, чтобы не было двойных // в путях.
    HUB_URL="${HUB_URL%/}"
    while [ "${HUB_URL%/}" != "$HUB_URL" ]; do
        HUB_URL="${HUB_URL%/}"
    done
    if ! command -v curl >/dev/null 2>&1; then
        echo "Ошибка: не найден curl, он необходим для работы агента." >&2
        exit 1
    fi
}

heartbeat_interval() {
    local interval="${HEARTBEAT_INTERVAL:-$DEFAULT_HEARTBEAT_INTERVAL}"
    case "$interval" in
        ''|*[!0-9]*)
            echo "Предупреждение: некорректный HEARTBEAT_INTERVAL='$interval', использую $DEFAULT_HEARTBEAT_INTERVAL с" >&2
            interval="$DEFAULT_HEARTBEAT_INTERVAL"
            ;;
    esac
    if [ "$interval" -le 0 ] 2>/dev/null; then
        interval="$DEFAULT_HEARTBEAT_INTERVAL"
    fi
    printf '%s' "$interval"
}

# Экранировать строку для вставки в JSON (без jq).
json_escape() {
    local s="$1"
    s="${s//\\/\\\\}"
    s="${s//\"/\\\"}"
    s="${s//$'\n'/\\n}"
    s="${s//$'\r'/\\r}"
    s="${s//$'\t'/\\t}"
    printf '%s' "$s"
}

collect_hostname() {
    hostname 2>/dev/null || printf 'unknown'
}

collect_ips() {
    # Печатает IP-адреса по одному в строке; пустой вывод — если не удалось.
    local ips=""
    if command -v hostname >/dev/null 2>&1; then
        ips="$(hostname -I 2>/dev/null || true)"
        if [ -z "$ips" ]; then
            ips="$(hostname -i 2>/dev/null || true)"
        fi
    fi
    # hostname -i может вернуть "127.0.1.1" и т.п. — оставляем как есть,
    # но отбрасываем явно не-IP токены.
    local ip
    for ip in $ips; do
        case "$ip" in
            *[!0-9a-fA-F.:]*) ;;  # не похоже на IP — пропустить
            *) printf '%s\n' "$ip" ;;
        esac
    done
}

collect_ports_from_proc() {
    # Слушающие TCP-порты из /proc/net/tcp и /proc/net/tcp6 (состояние 0A = LISTEN).
    local file sl local_addr rem_addr state rest port_hex
    for file in /proc/net/tcp /proc/net/tcp6; do
        [ -r "$file" ] || continue
        while read -r sl local_addr rem_addr state rest; do
            [ "$state" = "0A" ] || continue
            port_hex="${local_addr##*:}"
            case "$port_hex" in
                ''|*[!0-9a-fA-F]*) continue ;;
            esac
            printf '%s\n' "$((16#$port_hex))"
        done < "$file"
    done
}

collect_ports() {
    # Печатает слушающие TCP-порты по одному в строке, без дублей.
    local ports=""
    if command -v ss >/dev/null 2>&1; then
        ports="$(ss -tlnH 2>/dev/null | awk '{print $4}' | sed 's/.*://' | grep -E '^[0-9]+$' || true)"
    fi
    if [ -z "$ports" ]; then
        ports="$(collect_ports_from_proc)"
    fi
    if [ -n "$ports" ]; then
        printf '%s\n' "$ports" | sort -n -u
    fi
}

collect_uptime() {
    local up=""
    if [ -r /proc/uptime ]; then
        up="$(cut -d' ' -f1 /proc/uptime 2>/dev/null || true)"
    fi
    case "$up" in
        ''|*[!0-9.]*) up=0 ;;
    esac
    printf '%s' "$up"
}

collect_load() {
    local load=""
    if [ -r /proc/loadavg ]; then
        load="$(cut -d' ' -f1 /proc/loadavg 2>/dev/null || true)"
    fi
    case "$load" in
        ''|*[!0-9.]*) load=0 ;;
    esac
    printf '%s' "$load"
}

collect_os() {
    local os_name os_release
    os_name="$(uname -s 2>/dev/null || printf 'unknown')"
    os_release="$(uname -r 2>/dev/null || printf '')"
    printf '%s %s' "$os_name" "$os_release"
}

# Собрать JSON-массив строк из stdin (по одному значению в строке).
json_string_array() {
    local first=1 item
    printf '['
    while IFS= read -r item; do
        [ -n "$item" ] || continue
        [ "$first" -eq 1 ] || printf ','
        first=0
        printf '"%s"' "$(json_escape "$item")"
    done
    printf ']'
}

# Собрать JSON-массив чисел из stdin (по одному значению в строке).
json_number_array() {
    local first=1 item
    printf '['
    while IFS= read -r item; do
        case "$item" in
            ''|*[!0-9]*) continue ;;
        esac
        [ "$first" -eq 1 ] || printf ','
        first=0
        printf '%s' "$item"
    done
    printf ']'
}

# POST JSON на хаб; тело ответа — в stdout, код возврата curl сохраняется.
hub_post() {
    local path="$1" json="$2"
    curl -sS --max-time 10 -X POST \
        -H "Authorization: Bearer $AGENT_TOKEN" \
        -H "Content-Type: application/json" \
        -H "Accept: application/json" \
        --data "$json" \
        "$HUB_URL$path"
}

heartbeat() {
    local ips_json ports_json json
    ips_json="$(collect_ips | json_string_array)"
    ports_json="$(collect_ports | json_number_array)"
    json="$(printf '{"name":"%s","hostname":"%s","ips":%s,"ports":%s,"uptime":%s,"load":%s,"os":"%s","lang":"%s"}' \
        "$(json_escape "$AGENT_NAME")" \
        "$(json_escape "$(collect_hostname)")" \
        "$ips_json" \
        "$ports_json" \
        "$(collect_uptime)" \
        "$(collect_load)" \
        "$(json_escape "$(collect_os)")" \
        "$LANG_TAG")"
    hub_post "/api/agent/heartbeat" "$json"
}

send_message() {
    local peer="$1" text="$2" json
    json="$(printf '{"from":"%s","to":"%s","payload":"%s"}' \
        "$(json_escape "$AGENT_NAME")" \
        "$(json_escape "$peer")" \
        "$(json_escape "$text")")"
    hub_post "/api/agent/send" "$json"
}

fetch_inbox() {
    curl -sS --max-time 10 -G \
        -H "Authorization: Bearer $AGENT_TOKEN" \
        -H "Accept: application/json" \
        --data-urlencode "name=$AGENT_NAME" \
        "$HUB_URL/api/agent/messages"
}

print_inbox() {
    local body
    body="$(fetch_inbox)" || return 1
    if command -v jq >/dev/null 2>&1; then
        printf '%s\n' "$body" | jq . 2>/dev/null || printf '%s\n' "$body"
    else
        printf '%s\n' "$body"
    fi
}

cmd_run() {
    require_config
    local interval
    interval="$(heartbeat_interval)"
    echo "Агент '$AGENT_NAME' запущен, хаб: $HUB_URL, heartbeat каждые $interval с. Ctrl+C — выход."
    while true; do
        local response
        if response="$(heartbeat)"; then
            echo "heartbeat ok: $response"
        else
            echo "Ошибка heartbeat (curl код $?)" >&2
        fi
        print_inbox || echo "Ошибка получения сообщений (curl код $?)" >&2
        sleep "$interval"
    done
}

cmd_send() {
    if [ "$#" -lt 2 ]; then
        echo "Ошибка: использование: agent.sh send <peer> <text...>" >&2
        exit 2
    fi
    require_config
    local peer="$1"
    shift
    local text="$*"
    send_message "$peer" "$text"
    echo
}

cmd_inbox() {
    require_config
    print_inbox
}

main() {
    local command="${1:-help}"
    case "$command" in
        run)
            cmd_run
            ;;
        send)
            shift
            cmd_send "$@"
            ;;
        inbox)
            cmd_inbox
            ;;
        help|--help|-h)
            print_help
            ;;
        *)
            echo "Ошибка: неизвестная команда: $command" >&2
            echo >&2
            print_help >&2
            exit 2
            ;;
    esac
}

main "$@"
