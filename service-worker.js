// Service worker «Электронной очереди».
//
// Как он работает:
//  • Файлы приложения (index.html, style.css, app.js, картинки) при каждом запуске берутся С СЕРВЕРА.
//    Кэш — только запасной вариант: связи нет, сервер ответил ошибкой или молчит дольше
//    NETWORK_TIMEOUT_MS. Поэтому новые файлы видны уже при следующем запуске, а чистить кэш
//    и переустанавливать приложение не нужно.
//  • Новая версия самого воркера включается сразу (skipWaiting), а не ждёт, пока закроются все окна.
//  • Приложение (см. конец app.js) периодически просит воркер сверить index.html / style.css / app.js
//    с сервером и, если они изменились, показывает плашку «Вышла новая версия».
//
// CACHE_VERSION при обычных правках менять НЕ нужно. Меняйте её (например, на новую дату) только
// чтобы принудительно сбросить кэш у всех пользователей.

const CACHE_PREFIX = 'queue-cache-';
const CACHE_VERSION = '2026-12-18';
const CACHE_NAME = CACHE_PREFIX + CACHE_VERSION;

// Сколько ждать сервер, прежде чем показать копию из кэша (плохая связь на мероприятии)
const NETWORK_TIMEOUT_MS = 4000;

// Кладутся в кэш при установке. Файла нет на сервере — он просто пропускается. Раньше cache.addAll
// отклонялся целиком, и новый воркер не устанавливался, если хотя бы одного файла из списка не было.
const PRECACHE = ['./', './index.html', './style.css', './app.js', './manifest.json', './icon.png', './background.png'];

// Эти файлы сверяются с сервером при проверке обновлений
const WATCHED = ['./index.html', './style.css', './app.js'];
const WATCHED_URLS = new Set(['./'].concat(WATCHED).map(u => new URL(u, self.location.href).href));

// Сторонние хосты, чьи файлы можно держать в кэше (библиотека mqtt.js)
const CDN_HOSTS = ['unpkg.com', 'cdn.jsdelivr.net', 'cdnjs.cloudflare.com'];

self.addEventListener('install', event => {
    self.skipWaiting();
    event.waitUntil(precache());
});

self.addEventListener('activate', event => {
    event.waitUntil((async () => {
        // Удаляем кэши прежних версий (только свои: на одном домене могут жить и другие приложения)
        const names = await caches.keys();
        await Promise.all(names
            .filter(n => n.startsWith(CACHE_PREFIX) && n !== CACHE_NAME)
            .map(n => caches.delete(n)));
        await self.clients.claim();
    })());
});

self.addEventListener('fetch', event => {
    const req = event.request;
    if (req.method !== 'GET') return;
    let url;
    try { url = new URL(req.url); } catch (e) { return; }
    if (url.origin === self.location.origin) {
        event.respondWith(networkFirst(event, req));
    } else if (CDN_HOSTS.includes(url.hostname)) {
        event.respondWith(cdnCacheFirst(event, req));
    }
    // Остальное (например, переход по ссылке на Telegram) — без нашего участия
});

self.addEventListener('message', event => {
    const data = event.data;
    if (data && data.type === 'CHECK_UPDATE') event.waitUntil(checkForChanges());
});

// ---------------------------------------------------------------------------------------------

// Ответ, который уходит странице. Копия с заголовком Cache-Control: no-cache — по двум причинам:
//  1) если хостинг разрешает кэшировать файл на 10 минут (GitHub Pages: max-age=600), Chrome все эти
//     10 минут отдаёт CSS и JS странице из своей памяти и вообще не спрашивает воркер — новая версия не видна;
//  2) копия не помечена как «пришла после редиректа» (такой ответ браузер не принимает на переход по ссылке).
// Content-Encoding / Content-Length убираем: тело уже распаковано, и они бы не совпали с ним.
function toPage(res) {
    const headers = new Headers(res.headers);
    headers.set('Cache-Control', 'no-cache');
    headers.delete('Content-Encoding');
    headers.delete('Content-Length');
    return new Response(res.body, { status: res.status, statusText: res.statusText, headers });
}

// cache: 'no-cache' — каждый раз сверяться с сервером (если файл не менялся, он ответит 304 без тела),
// даже когда хостинг разрешает браузеру держать файл у себя (GitHub Pages: 10 минут).
// cache: 'reload' — при установке: гарантированно скачать заново.
function fresh(url, cacheMode) {
    return fetch(new Request(url, { cache: cacheMode }));
}

function withTimeout(promise, ms) {
    return new Promise((resolve, reject) => {
        const timer = setTimeout(() => reject(new Error('timeout')), ms);
        promise.then(v => { clearTimeout(timer); resolve(v); }, e => { clearTimeout(timer); reject(e); });
    });
}

async function precache() {
    const cache = await caches.open(CACHE_NAME);
    await Promise.all(PRECACHE.map(async url => {
        try {
            const res = await fresh(url, 'reload');
            if (res.ok) await cache.put(url, res);
        } catch (e) { /* нет файла или связи — не страшно, закэшируется при первом обращении */ }
    }));
}

async function networkFirst(event, req) {
    const cache = await caches.open(CACHE_NAME);
    const isNavigation = req.mode === 'navigate';

    const network = fresh(req.url, 'no-cache').then(async res => {
        if (res.ok) {
            try { await cache.put(req.url, res.clone()); } catch (e) { /* кэш переполнен — не критично */ }
        }
        return res;
    });

    const fromCache = async () =>
        (await cache.match(req.url)) ||
        (await cache.match(req.url, { ignoreSearch: true })) ||
        (isNavigation ? await cache.match('./index.html') : undefined);

    try {
        const res = await withTimeout(network, NETWORK_TIMEOUT_MS);
        if (res.ok) return toPage(res);
        return toPage((await fromCache()) || res);  // сервер ответил ошибкой (404/5xx): пробуем кэш
    } catch (err) {
        const cached = await fromCache();
        if (cached) {
            const served = cached.clone();
            // Кэш обновится в фоне, когда сервер всё же ответит. Если файл на сервере оказался другим
            // (а страница показана из кэша), предлагаем обновиться — иначе человек и не узнает о новой версии.
            event.waitUntil(network.then(async res => {
                if (res.ok && WATCHED_URLS.has(req.url) && (await res.clone().text()) !== (await served.text())) await notifyUpdate();
            }).catch(() => {}));
            return toPage(cached);
        }
        return network.then(toPage);                 // кэша нет: ждём сеть до конца (или отдаём ошибку)
    }
}

// Библиотека с CDN: сразу из кэша, а свежую копию подтягиваем в фоне. Первый запуск без связи — без неё никак.
async function cdnCacheFirst(event, req) {
    const cache = await caches.open(CACHE_NAME);
    const cached = await cache.match(req);
    const refresh = fetch(req).then(async res => {
        if (res.ok || res.type === 'opaque') {
            try { await cache.put(req, res.clone()); } catch (e) { /* ignore */ }
        }
        return res;
    });
    if (cached) {
        event.waitUntil(refresh.catch(() => {}));
        return cached;
    }
    return refresh;
}

// Сверяет index.html / style.css / app.js с сервером. Изменились — обновляет кэш и сообщает окнам.
async function checkForChanges() {
    const cache = await caches.open(CACHE_NAME);
    let changed = false;
    for (const url of WATCHED) {
        try {
            const res = await fresh(url, 'no-cache');
            if (!res.ok) continue;
            const old = await cache.match(url);
            if (!old) { await cache.put(url, res); continue; }   // сравнивать не с чем
            if ((await old.clone().text()) !== (await res.clone().text())) {
                changed = true;
                await cache.put(url, res);
            }
        } catch (e) { /* нет связи — проверим в следующий раз */ }
    }
    if (changed) await notifyUpdate();
}

async function notifyUpdate() {
    const windows = await self.clients.matchAll({ type: 'window', includeUncontrolled: true });
    windows.forEach(w => w.postMessage({ type: 'UPDATE_AVAILABLE' }));
}
