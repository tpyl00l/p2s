// Cloudflare Worker "p2s-keeper".
//
// Задача: по cron-расписанию (см. wrangler.toml) дёргать {HUB_URL}/health
// и корень {KEY_URL}, чтобы хаб и key-receiver на Render не засыпали.
// key-receiver на GET / отвечает 404 по дизайну, но сам запрос будит
// сервис, поэтому первый настоящий POST не ждёт холодный старт.
// Обычный HTTP-запрос к воркеру возвращает небольшой JSON со статусом.
//
// HUB_URL и KEY_URL задаются в wrangler.toml ([vars]) или в настройках
// воркера. Секретов здесь нет и не требуется: секретный путь приёма
// воркер не знает и не использует.

async function pingHub(env) {
  const hubUrl = (env.HUB_URL || '').trim().replace(/\/+$/, '');

  if (!hubUrl) {
    console.error('p2s-keeper: HUB_URL не задан, пропускаю проверку хаба');
    return { ok: false, error: 'HUB_URL is not set' };
  }

  const url = `${hubUrl}/health`;
  try {
    const response = await fetch(url, {
      method: 'GET',
      headers: { Accept: 'application/json' },
    });
    const body = await response.text();
    console.log(
      `p2s-keeper: GET ${url} -> HTTP ${response.status}` +
        (body ? ` ${body.slice(0, 200)}` : '')
    );
    return { ok: response.ok, status: response.status, url };
  } catch (err) {
    console.error(`p2s-keeper: ошибка запроса к ${url}: ${err.message}`);
    return { ok: false, error: err.message, url };
  }
}

async function pingKeyReceiver(env) {
  const keyUrl = (env.KEY_URL || '').trim().replace(/\/+$/, '');

  if (!keyUrl) {
    console.error('p2s-keeper: KEY_URL не задан, пропускаю проверку key-receiver');
    return { ok: false, error: 'KEY_URL is not set' };
  }

  const url = `${keyUrl}/`;
  try {
    const response = await fetch(url, { method: 'GET' });
    await response.text();
    // 404 — нормальный ответ key-receiver на GET; сервис при этом проснулся.
    const ok = response.status === 404 || response.ok;
    console.log(`p2s-keeper: GET ${url} -> HTTP ${response.status}`);
    return { ok, status: response.status, url };
  } catch (err) {
    console.error(`p2s-keeper: ошибка запроса к ${url}: ${err.message}`);
    return { ok: false, error: err.message, url };
  }
}

export default {
  // Вызывается по cron-триггеру из wrangler.toml.
  async scheduled(event, env, ctx) {
    console.log(
      `p2s-keeper: scheduled, cron=${event.cron}, ` +
        `scheduledTime=${new Date(event.scheduledTime).toISOString()}`
    );
    ctx.waitUntil(Promise.all([pingHub(env), pingKeyReceiver(env)]));
  },

  // Обычный HTTP-запрос: просто статус воркера (хаб при этом не дёргаем).
  async fetch(request, env) {
    const hubUrl = (env.HUB_URL || '').trim().replace(/\/+$/, '');
    const keyUrl = (env.KEY_URL || '').trim().replace(/\/+$/, '');
    return Response.json({
      ok: true,
      service: 'p2s-keeper',
      hub: hubUrl || null,
      keyReceiver: keyUrl || null,
      ts: new Date().toISOString(),
    });
  },
};
