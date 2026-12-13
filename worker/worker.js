// Cloudflare Worker "p2s-keeper".
//
// Задача: по cron-расписанию (см. wrangler.toml) дёргать {HUB_URL}/health,
// чтобы хаб на Render не засыпал. Обычный HTTP-запрос к воркеру возвращает
// небольшой JSON со статусом.
//
// HUB_URL задаётся в wrangler.toml ([vars]) или в настройках воркера.
// Секретов здесь нет и не требуется.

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

export default {
  // Вызывается по cron-триггеру из wrangler.toml.
  async scheduled(event, env, ctx) {
    console.log(
      `p2s-keeper: scheduled, cron=${event.cron}, ` +
        `scheduledTime=${new Date(event.scheduledTime).toISOString()}`
    );
    ctx.waitUntil(pingHub(env));
  },

  // Обычный HTTP-запрос: просто статус воркера (хаб при этом не дёргаем).
  async fetch(request, env) {
    const hubUrl = (env.HUB_URL || '').trim().replace(/\/+$/, '');
    return Response.json({
      ok: true,
      service: 'p2s-keeper',
      hub: hubUrl || null,
      ts: new Date().toISOString(),
    });
  },
};
