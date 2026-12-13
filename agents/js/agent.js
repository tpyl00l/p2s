#!/usr/bin/env node
'use strict';

/**
 * Агент p2s (Node.js, без зависимостей: глобальный fetch + модуль os).
 *
 * Переменные окружения:
 *   HUB_URL            базовый URL хаба, например https://hub.example.com
 *   AGENT_TOKEN        токен агента (передаётся как Authorization: Bearer ...)
 *   AGENT_NAME         имя этого агента/пира
 *   HEARTBEAT_INTERVAL интервал heartbeat в секундах (необязательно, по умолчанию 30)
 *
 * Команды:
 *   run                    цикл: heartbeat + опрос входящих сообщений
 *   send <peer> <text...>  отправить сообщение пиру ("*" — всем)
 *   inbox                  забрать и напечатать входящие сообщения
 */

const fs = require('fs');
const os = require('os');

const LANG = 'js';
const DEFAULT_HEARTBEAT_INTERVAL = 30;

function printHelp() {
  console.log(`Агент p2s: heartbeat, отправка и получение сообщений через хаб.

Использование:
  node agent.js run                  цикл: heartbeat + опрос сообщений
  node agent.js send <peer> <text...>  отправить сообщение ("*" — всем)
  node agent.js inbox                забрать и напечатать входящие сообщения
  node agent.js --help               эта справка

Переменные окружения:
  HUB_URL             базовый URL хаба, например https://hub.example.com
  AGENT_TOKEN         токен агента
  AGENT_NAME          имя этого агента/пира
  HEARTBEAT_INTERVAL  интервал heartbeat в секундах (по умолчанию 30)`);
}

function getConfig() {
  const hubUrl = (process.env.HUB_URL || '').trim().replace(/\/+$/, '');
  const token = (process.env.AGENT_TOKEN || '').trim();
  const name = (process.env.AGENT_NAME || '').trim();

  const missing = [];
  if (!hubUrl) missing.push('HUB_URL');
  if (!token) missing.push('AGENT_TOKEN');
  if (!name) missing.push('AGENT_NAME');

  if (missing.length > 0) {
    console.error(
      `Ошибка: не заданы обязательные переменные окружения: ${missing.join(', ')}`
    );
    console.error(
      'Пример: HUB_URL=https://hub.example.com AGENT_TOKEN=... ' +
        'AGENT_NAME=my-server node agent.js run'
    );
    process.exit(1);
  }

  return { hubUrl, token, name };
}

function getHeartbeatInterval() {
  const raw = (process.env.HEARTBEAT_INTERVAL || '').trim();
  if (!raw) return DEFAULT_HEARTBEAT_INTERVAL;
  const interval = Number(raw);
  if (!Number.isFinite(interval) || interval <= 0) {
    console.error(
      `Предупреждение: некорректный HEARTBEAT_INTERVAL=${raw}, ` +
        `использую ${DEFAULT_HEARTBEAT_INTERVAL} с`
    );
    return DEFAULT_HEARTBEAT_INTERVAL;
  }
  return interval;
}

function collectIps() {
  const external = [];
  const internal = [];
  try {
    const interfaces = os.networkInterfaces();
    for (const addresses of Object.values(interfaces)) {
      for (const addr of addresses || []) {
        if (!addr || !addr.address) continue;
        const list = addr.internal ? internal : external;
        if (!list.includes(addr.address)) list.push(addr.address);
      }
    }
  } catch (_) {
    // Не удалось получить интерфейсы — вернём пустой список.
  }
  return external.length > 0 ? external : internal;
}

function listeningPorts() {
  // Слушающие TCP-порты из /proc/net/tcp и /proc/net/tcp6 (состояние 0A = LISTEN).
  const ports = new Set();
  for (const path of ['/proc/net/tcp', '/proc/net/tcp6']) {
    let content;
    try {
      content = fs.readFileSync(path, 'utf8');
    } catch (_) {
      continue; // не Linux или нет доступа — просто пропускаем
    }
    const lines = content.split('\n').slice(1); // первая строка — заголовок
    for (const line of lines) {
      const fields = line.trim().split(/\s+/);
      if (fields.length < 4) continue;
      const localAddress = fields[1];
      const state = fields[3];
      if (state !== '0A') continue;
      const portHex = localAddress.split(':').pop();
      const port = parseInt(portHex, 16);
      if (Number.isInteger(port)) ports.add(port);
    }
  }
  return [...ports].sort((a, b) => a - b);
}

async function httpRequest(method, url, token, payload) {
  const options = {
    method,
    headers: {
      Authorization: `Bearer ${token}`,
      Accept: 'application/json',
    },
  };
  if (payload !== undefined) {
    options.headers['Content-Type'] = 'application/json';
    options.body = JSON.stringify(payload);
  }

  let response;
  try {
    response = await fetch(url, options);
  } catch (err) {
    throw new Error(`не удалось подключиться к хабу (${url}): ${err.message}`);
  }

  const body = (await response.text()).trim();
  if (!response.ok) {
    throw new Error(`хаб вернул HTTP ${response.status}: ${body || response.statusText}`);
  }
  if (!body) return {};
  try {
    return JSON.parse(body);
  } catch (_) {
    return { raw: body };
  }
}

async function heartbeat(config) {
  const payload = {
    name: config.name,
    hostname: os.hostname(),
    ips: collectIps(),
    ports: listeningPorts(),
    uptime: os.uptime(),
    load: os.loadavg()[0],
    os: `${os.type()} ${os.release()}`.trim(),
    lang: LANG,
  };
  return httpRequest('POST', `${config.hubUrl}/api/agent/heartbeat`, config.token, payload);
}

async function sendMessage(config, peer, text) {
  const payload = { from: config.name, to: peer, payload: text };
  return httpRequest('POST', `${config.hubUrl}/api/agent/send`, config.token, payload);
}

async function fetchInbox(config) {
  const query = new URLSearchParams({ name: config.name }).toString();
  const result = await httpRequest(
    'GET',
    `${config.hubUrl}/api/agent/messages?${query}`,
    config.token
  );
  if (result && Array.isArray(result.messages)) return result.messages;
  return [];
}

function printMessages(messages) {
  if (!messages || messages.length === 0) {
    console.log('Входящих сообщений нет.');
    return;
  }
  for (const message of messages) {
    if (message && typeof message === 'object') {
      const prefix = message.ts ? `[${message.ts}] ` : '';
      const payload =
        typeof message.payload === 'string'
          ? message.payload
          : JSON.stringify(message.payload);
      console.log(`${prefix}${message.from || '?'}: ${payload}`);
    } else {
      console.log(message);
    }
  }
}

function sleep(seconds) {
  return new Promise((resolve) => setTimeout(resolve, seconds * 1000));
}

async function cmdRun() {
  const config = getConfig();
  const interval = getHeartbeatInterval();
  console.log(
    `Агент '${config.name}' запущен, хаб: ${config.hubUrl}, ` +
      `heartbeat каждые ${interval} с. Ctrl+C — выход.`
  );
  // eslint-disable-next-line no-constant-condition
  while (true) {
    try {
      const result = await heartbeat(config);
      if (result && result.pending !== undefined) {
        console.log(`heartbeat ok, ожидающих сообщений: ${result.pending}`);
      } else {
        console.log(`heartbeat ok: ${JSON.stringify(result)}`);
      }
      const messages = await fetchInbox(config);
      if (messages.length > 0) printMessages(messages);
    } catch (err) {
      console.error(`Ошибка: ${err.message}`);
    }
    await sleep(interval);
  }
}

async function cmdSend(peer, textParts) {
  if (!peer || textParts.length === 0) {
    console.error('Ошибка: использование: node agent.js send <peer> <text...>');
    process.exit(2);
  }
  const config = getConfig();
  try {
    const result = await sendMessage(config, peer, textParts.join(' '));
    console.log(JSON.stringify(result, null, 2));
  } catch (err) {
    console.error(`Ошибка: ${err.message}`);
    process.exit(1);
  }
}

async function cmdInbox() {
  const config = getConfig();
  try {
    const messages = await fetchInbox(config);
    printMessages(messages);
  } catch (err) {
    console.error(`Ошибка: ${err.message}`);
    process.exit(1);
  }
}

async function main() {
  const [command, ...rest] = process.argv.slice(2);

  switch (command) {
    case 'run':
      await cmdRun();
      break;
    case 'send':
      await cmdSend(rest[0], rest.slice(1));
      break;
    case 'inbox':
      await cmdInbox();
      break;
    case '--help':
    case '-h':
    case 'help':
    case undefined:
      printHelp();
      break;
    default:
      console.error(`Ошибка: неизвестная команда: ${command}\n`);
      printHelp();
      process.exit(2);
  }
}

main().catch((err) => {
  console.error(`Ошибка: ${err && err.message ? err.message : err}`);
  process.exit(1);
});
