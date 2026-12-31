/*
 * Электронная очередь для офлайн-ивентов — веб-версия (PWA).
 *
 * Полный паритет с Python-версией (main.py): те же топики и форматы сообщений MQTT, та же логика
 * координатора (админа), те же тексты. Обе версии работают на одном брокере и видят друг друга.
 *
 * Транспорт: браузер не умеет «сырой» TCP (порт 1883), поэтому тот же брокер broker.emqx.io
 * подключается по WebSocket (WSS, порт 8084). Нужна библиотека mqtt.js (глобальный `mqtt`).
 */
'use strict';

// =============================================================================
// Конфигурация
// =============================================================================
const EVENTS = [
    {
        id: 'vkusno_i_tochka_genshin_2026',
        name: 'Вкусно и точка x Genshin Impact',
        cities: ['msk', 'spb'],
        startTime: new Date('2026-12-30T15:00:00+03:00').getTime()   // мс
    },
    // ТЕСТОВЫЕ ИВЕНТЫ — только для проверки на телефоне. После теста удалите эти три строки
    // (в Python-версии такие же три записи в списке EVENTS).
    { id: 'aranara_test_1', name: 'Тестовый ивент 1', cities: ['msk', 'spb'], startTime: new Date('2027-01-02T12:00:00+03:00').getTime() },
    { id: 'aranara_test_2', name: 'Тестовый ивент 2', cities: ['msk', 'spb'], startTime: new Date('2027-01-02T13:00:00+03:00').getTime() },
    { id: 'aranara_test_3', name: 'Тестовый ивент 3', cities: ['msk', 'spb'], startTime: new Date('2027-01-02T14:00:00+03:00').getTime() },
];
const EVENT = EVENTS[0];      // выбран по умолчанию

const ADMIN_PASSWORD = 'PodAranarami';

const MQTT_BROKER = 'wss://broker.emqx.io:8084/mqtt';
const MQTT_KEEPALIVE = 30;                 // сек

const HEARTBEAT_MAX_AGE = 60;              // сек: возраст проверяем только у retained-heartbeat
const HEARTBEAT_INTERVAL = 5000;           // мс
const COORDINATOR_TIMEOUT = 25000;         // мс: 5 пропущенных heartbeat

// --- Пакетная выдача номеров ---
// Заявки, пришедшие админу в одну и ту же секунду (по часам админа), образуют «пакет».
// Внутри пакета номера раздаются случайно, а сами пакеты идут строго по времени.
const BATCH_SETTLE = 500;                  // мс: после конца секунды ждём «опоздавшие» по сети заявки
const SEEN_JOINS_MAX = 4000;               // сколько последних join помним для защиты от дублей QoS 1

// --- Защита публичного брокера broker.emqx.io ---
const SNAPSHOT_MIN_INTERVAL = 1500;        // снапшот — не чаще, чем раз в N мс (изменения копятся)
const SNAPSHOT_BYTES_PER_SEC = 20000;      // ...и не больше ~20 КБ/с с одного клиента
const SNAPSHOT_MAX_INTERVAL = 6000;        // верхняя граница этого интервала
const PUBLISH_QUEUE_MAX = 300;             // потолок исходящей очереди клиента
const COORD_TICK = 250;                    // период цикла координатора, мс
const WORKER_TICK = 50;                    // период отправки из исходящей очереди, мс
const STATE_SAVE_INTERVAL = 3000;          // состояние админа пишем не чаще, чем раз в N мс
const RESYNC_MIN_INTERVAL = 10000;         // как часто клиент может заново запросить retained-снапшот
const RECONNECT_HARD_AFTER = 60000;        // «жёсткий» перезапуск MQTT, только если связи нет дольше N мс

// =============================================================================
// Утилиты
// =============================================================================
function jdumps(obj) {
    // Компактный JSON без пробелов; кириллица остаётся UTF-8 (как в Python-версии).
    return JSON.stringify(obj);
}

function randInt(n) {
    // Равномерное целое 0..n-1 без «смещения по модулю» (rejection sampling).
    if (n <= 1) return 0;
    const limit = Math.floor(0x100000000 / n) * n;
    const a = new Uint32Array(1);
    let x;
    do { crypto.getRandomValues(a); x = a[0]; } while (x >= limit);
    return x % n;
}

function shuffleInPlace(arr) {
    // Fisher–Yates на криптографическом источнике случайности (аналог SystemRandom.shuffle).
    for (let i = arr.length - 1; i > 0; i--) {
        const j = randInt(i + 1);
        const t = arr[i]; arr[i] = arr[j]; arr[j] = t;
    }
}

function randomNonce() {
    // 53-битное целое — максимум, который JS хранит без потерь (в Python это getrandbits(64)).
    const a = new Uint32Array(2);
    crypto.getRandomValues(a);
    return a[0] * 0x200000 + (a[1] >>> 11);
}

function randomHex(nBytes) {
    const a = new Uint8Array(nBytes);
    crypto.getRandomValues(a);
    let s = '';
    for (let i = 0; i < a.length; i++) s += a[i].toString(16).padStart(2, '0');
    return s;
}

function generateUUID() {
    if (typeof crypto.randomUUID === 'function') return crypto.randomUUID();
    const h = randomHex(16).split('');
    h[12] = '4';
    h[16] = '89ab'[parseInt(h[16], 16) & 3];
    const s = h.join('');
    return `${s.slice(0, 8)}-${s.slice(8, 12)}-${s.slice(12, 16)}-${s.slice(16, 20)}-${s.slice(20)}`;
}

function formatRemaining(totalSeconds) {
    const h = Math.floor(totalSeconds / 3600);
    const m = Math.floor((totalSeconds % 3600) / 60);
    const s = totalSeconds % 60;
    return `${String(h).padStart(2, '0')}:${String(m).padStart(2, '0')}:${String(s).padStart(2, '0')}`;
}

const _utf8Enc = (typeof TextEncoder !== 'undefined') ? new TextEncoder() : null;
const _utf8Dec = (typeof TextDecoder !== 'undefined') ? new TextDecoder('utf-8') : null;

function byteLength(str) {
    return _utf8Enc ? _utf8Enc.encode(str).length : new Blob([str]).size;
}

function decodePayload(payload) {
    if (typeof payload === 'string') return payload;
    if (_utf8Dec) return _utf8Dec.decode(payload);
    return payload.toString('utf-8');
}

function has(obj, ...keys) {
    return keys.every(k => Object.prototype.hasOwnProperty.call(obj, k));
}

function lsGet(key) { try { return localStorage.getItem(key); } catch (e) { return null; } }
function lsSet(key, value) { try { localStorage.setItem(key, value); return true; } catch (e) { return false; } }

// =============================================================================
// Языки интерфейса: RU / EN / CN
// =============================================================================
// Русские тексты, что уже есть на странице (index.html и экран админа), берутся из самой страницы, поэтому
// правки index.html видны сразу. Отсюда — переводы и тексты, которые подставляет скрипт.
const I18N = {
    ru: {
        "app_title": "Электронная очередь",
        "disclaimer_title": "Отказ от ответственности",
        "disclaimer_text": 
            "Не является официальным приложением очереди. Уважительно относитесь к тем, кто не хочет поддержать инициативу и проходит мероприятие по официальным условиям.\n" +
            "\n" +
            "Приложение не собирает данные о вас и не передаёт их разработчикам, а также не передаёт намеренно третьим лицам.\n" +
            "\n" +
            "Приложение не было создано с целью и/или не имеет каких-либо средств/инструментов для монетизации/заработка.\n" +
            "\n" +
            "Подключение осуществляется через broker.emqx.io и github.com.\n" +
            "\n" +
            "Изображения, использованные в приложении, сгенерированы нейросетями.",
        "disclaimer_accept": "Принять и продолжить",
        "choose_event": "Выберите событие:",
        "event_name.vkusno_i_tochka_genshin_2026": "Вкусно и точка x Genshin Impact",
        "event_name.aranara_test_1": "Тестовый ивент 1",
        "event_name.aranara_test_2": "Тестовый ивент 2",
        "event_name.aranara_test_3": "Тестовый ивент 3",
        "username_hint": 
            "Введите ваш Telegram username (например, @ivan)\n" +
            "Вы можете написать после @ всё что хотите, если нет желания чтобы другие знали ваш аккаунт в telegram",
        "username_required": "Обязательно введите username!",
        "next": "Далее",
        "info_btn": "Подробная информация и правила события/ивента",
        "info_title": "Информация и правила",
        "info_text": 
            "Объявлены оффлайн-дни коллаборации Genshin Impact и «Вкусно и Точка» в Москве и Санкт-Петербурге!\n" +
            "Москва: 25 августа 12:00-18:00 ул. Азовская, д. 36\n" +
            "26 августа с 12:00-18:00 ул. Азовская, д. 36 и ул. Складочная 1стр 31 26го (2 точки)\n" +
            "Санкт-Петербург: 25 и 26 августа с 12:00-18:00 пл. Стачек, д. 9, стр. 1\n" +
            "Косплееры будут присутствовать на точках с 12:00 до 18:00",
        "merch": "Открыть фотографии мерча",
        "close": "Закрыть",
        "choose_city": "Выберите город:",
        "city_msk": "Москва",
        "city_spb": "Санкт-Петербург",
        "join": "Встать в очередь",
        "received_btn": "Получил заказ",
        "here_btn": "Я здесь",
        "leave_btn": "Покинуть очередь",
        "participants_btn": "Список участников",
        "queue_note": "*Просим вас не забывать нажать кнопку \"Покинуть очередь\" или \"Забрал заказ\" для корректной работы приложения. Убедительная просьба не закрывать приложение если вы находитесь в очереди, для корректной работы. Свернуть приложение можно :)",
        "queue_paused": "Очередь на паузе",
        "opens_in": "Очередь откроется через {t}",
        "wait_cd": "Подождите {m}:{s}",
        "join_again": "Встать в очередь снова",
        "in_queue": "Вы в очереди",
        "inactive_btn": "Вы неактивны",
        "already_in": "Вы уже в очереди",
        "dup_username": "Этот username уже в очереди",
        "joining": "Мы уже ставим вас в очередь...",
        "syncing": "Синхронизация очереди...",
        "timer_before": "До начала: {t}",
        "timer_open": "Очередь открыта",
        "st_waiting": "Ожидает",
        "st_received": "Получил",
        "st_afk": "Неактивен",
        "st_repeat": "Ожидает повторно",
        "your_status": "Ваш статус: {status}",
        "your_number": "Ваш номер: {pos}",
        "not_in_queue": "Вы не в очереди",
        "admin_status_open": "Статус очереди: открыта",
        "admin_status_pause": "Статус очереди: пауза",
        "admin_status_early": "Статус очереди: открыта досрочно",
        "admin_status_closed": "Статус очереди: ещё не открыта",
        "admin_open_early": "Открыть очередь досрочно",
        "admin_pause": "Пауза",
        "admin_resume": "Возобновить",
        "admin_participants": "Список участников",
        "admin_hint": "Кликайте по кнопкам действия (остановить/возобновить) несколько раз, для гарантированного срабатывания",
        "participants_title": "Список участников",
        "back": "Назад",
        "refresh": "Обновить",
        "footer": "Обновления и обратная связь",
        "banner_new": "Вышла новая версия",
        "banner_update": "Обновить",
        "banner_later": "Позже",
    },
    en: {
        "app_title": "Electronic Queue",
        "disclaimer_title": "Disclaimer",
        "disclaimer_text": 
            "This is not an official queue app. Please be respectful to those who do not want to support this initiative and attend the event under the official conditions.\n" +
            "\n" +
            "The app does not collect any data about you and does not pass it to the developers, nor does it intentionally pass it to third parties.\n" +
            "\n" +
            "The app was not created for monetization or profit and has no means or tools for earning money.\n" +
            "\n" +
            "The connection is made through broker.emqx.io and github.com.\n" +
            "\n" +
            "The images used in the app were generated by neural networks.",
        "disclaimer_accept": "Accept and continue",
        "choose_event": "Choose an event:",
        "event_name.vkusno_i_tochka_genshin_2026": "Vkusno i Tochka x Genshin Impact",
        "event_name.aranara_test_1": "Test event 1",
        "event_name.aranara_test_2": "Test event 2",
        "event_name.aranara_test_3": "Test event 3",
        "username_hint": "Telegram username, e.g. @ivan. To stay anonymous, write @ and anything",
        "username_required": "Please enter a username!",
        "next": "Next",
        "info_btn": "Details and rules of the event",
        "info_title": "Information and rules",
        "info_text": 
            "The offline days of the Genshin Impact x \"Vkusno i Tochka\" collaboration have been announced in Moscow and Saint Petersburg!\n" +
            "Moscow: August 25, 12:00-18:00, Azovskaya St., 36\n" +
            "August 26, 12:00-18:00, Azovskaya St., 36 and Skladochnaya St., 1, bldg. 31 (2 locations)\n" +
            "Saint Petersburg: August 25 and 26, 12:00-18:00, Stachek Sq., 9, bldg. 1\n" +
            "Cosplayers will be at the locations from 12:00 to 18:00",
        "merch": "Open merch photos",
        "close": "Close",
        "choose_city": "Choose a city:",
        "city_msk": "Moscow",
        "city_spb": "Saint Petersburg",
        "join": "Join the queue",
        "received_btn": "I got my order",
        "here_btn": "I'm here",
        "leave_btn": "Leave the queue",
        "participants_btn": "Participant list",
        "queue_note": "*Please don't forget to tap \"Leave the queue\" or \"I got my order\" so that the app works correctly. Please do not close the app while you are in the queue, so that it keeps working correctly. You can minimize the app :)",
        "queue_paused": "Queue is paused",
        "opens_in": "Queue opens in {t}",
        "wait_cd": "Please wait {m}:{s}",
        "join_again": "Join the queue again",
        "in_queue": "You're in the queue",
        "inactive_btn": "You're inactive",
        "already_in": "You're already in the queue",
        "dup_username": "Username already in the queue",
        "joining": "We're adding you to the queue...",
        "syncing": "Syncing the queue...",
        "timer_before": "Starts in: {t}",
        "timer_open": "Queue is open",
        "st_waiting": "Waiting",
        "st_received": "Received",
        "st_afk": "Inactive",
        "st_repeat": "Waiting again",
        "your_status": "Your status: {status}",
        "your_number": "Your number: {pos}",
        "not_in_queue": "You're not in the queue",
        "admin_status_open": "Queue status: open",
        "admin_status_pause": "Queue status: paused",
        "admin_status_early": "Queue status: opened early",
        "admin_status_closed": "Queue status: not open yet",
        "admin_open_early": "Open the queue early",
        "admin_pause": "Pause",
        "admin_resume": "Resume",
        "admin_participants": "Participant list",
        "admin_hint": "Tap the action buttons (pause/resume) several times to make sure they take effect",
        "participants_title": "Participant list",
        "back": "Back",
        "refresh": "Refresh",
        "footer": "Updates and feedback",
        "banner_new": "A new version is available",
        "banner_update": "Update",
        "banner_later": "Later",
    },
    zh: {
        "app_title": "电子排队",
        "disclaimer_title": "免责声明",
        "disclaimer_text": 
            "本应用不是官方排队应用。请尊重那些不愿支持这一倡议、按官方规定参加活动的人。\n" +
            "\n" +
            "本应用不会收集您的任何数据，也不会将数据传给开发者，更不会有意传给第三方。\n" +
            "\n" +
            "本应用并非出于变现或盈利目的而开发，也没有任何用于变现或赚钱的手段或工具。\n" +
            "\n" +
            "应用通过 broker.emqx.io 和 github.com 进行连接。\n" +
            "\n" +
            "应用中使用的图片均由神经网络生成。",
        "disclaimer_accept": "接受并继续",
        "choose_event": "请选择活动：",
        "event_name.vkusno_i_tochka_genshin_2026": "Vkusno i Tochka × 原神",
        "event_name.aranara_test_1": "测试活动 1",
        "event_name.aranara_test_2": "测试活动 2",
        "event_name.aranara_test_3": "测试活动 3",
        "username_hint": 
            "Telegram 用户名，如 @ivan\n" +
            "想匿名可在 @ 后随意填写",
        "username_required": "请务必输入用户名！",
        "next": "下一步",
        "info_btn": "活动详细信息与规则",
        "info_title": "信息与规则",
        "info_text": 
            "已公布原神与“Vkusno i Tochka”联动的线下活动日，地点为莫斯科和圣彼得堡！\n" +
            "莫斯科：8月25日 12:00-18:00，阿佐夫斯卡亚街（Azovskaya St.）36号\n" +
            "8月26日 12:00-18:00，阿佐夫斯卡亚街（Azovskaya St.）36号和斯克拉多奇纳亚街（Skladochnaya St.）1号31栋（共2个地点）\n" +
            "圣彼得堡：8月25日和26日 12:00-18:00，斯塔切克广场（Stachek Sq.）9号1栋\n" +
            "Cosplay 爱好者将在各活动地点现身，时间为 12:00-18:00",
        "merch": "查看周边照片",
        "close": "关闭",
        "choose_city": "请选择城市：",
        "city_msk": "莫斯科",
        "city_spb": "圣彼得堡",
        "join": "加入队列",
        "received_btn": "已领取订单",
        "here_btn": "我在这里",
        "leave_btn": "退出队列",
        "participants_btn": "参与者名单",
        "queue_note": "*请别忘了点击“退出队列”或“已领取订单”按钮，以保证应用正常运行。排队期间请不要关闭应用，以保证应用正常运行。可以将应用切换到后台 :)",
        "queue_paused": "队列已暂停",
        "opens_in": "队列将在 {t} 后开放",
        "wait_cd": "请等待 {m}:{s}",
        "join_again": "重新加入队列",
        "in_queue": "您已在队列中",
        "inactive_btn": "您当前不活跃",
        "already_in": "您已在队列中",
        "dup_username": "该用户名已在队列中",
        "joining": "正在将您加入队列...",
        "syncing": "正在同步队列...",
        "timer_before": "距开始还有：{t}",
        "timer_open": "队列已开放",
        "st_waiting": "等待中",
        "st_received": "已领取",
        "st_afk": "不活跃",
        "st_repeat": "再次等待中",
        "your_status": "您的状态：{status}",
        "your_number": "您的号码：{pos}",
        "not_in_queue": "您不在队列中",
        "admin_status_open": "队列状态：已开放",
        "admin_status_pause": "队列状态：已暂停",
        "admin_status_early": "队列状态：已提前开放",
        "admin_status_closed": "队列状态：尚未开放",
        "admin_open_early": "提前开放队列",
        "admin_pause": "暂停",
        "admin_resume": "恢复",
        "admin_participants": "参与者名单",
        "admin_hint": "请多次点击操作按钮（暂停/恢复），以确保指令生效",
        "participants_title": "参与者名单",
        "back": "返回",
        "refresh": "刷新",
        "footer": "更新与反馈",
        "banner_new": "有新版本可用",
        "banner_update": "更新",
        "banner_later": "稍后",
    },
};

const LANGS = ['ru', 'en', 'zh'];
const LANG_BUTTONS = [['ru', 'RU'], ['en', 'EN'], ['zh', 'CN']];   // надписи на квадратах не переводятся
const LANG_HTML = { ru: 'ru', en: 'en', zh: 'zh-CN' };
const savedLang = lsGet('lang');                                    // null — язык на этом устройстве ещё не выбирали
let currentLang = LANGS.includes(savedLang) ? savedLang : 'ru';

function t(key, params) {
    let s = I18N[currentLang][key];
    if (s === undefined) s = I18N.ru[key] !== undefined ? I18N.ru[key] : key;
    return params ? s.replace(/\{(\w+)\}/g, (m, name) => (name in params ? String(params[name]) : m)) : s;
}

function eventTitle(ev) {
    const key = 'event_name.' + ev.id;
    return I18N.ru[key] !== undefined ? t(key) : ev.name;
}

function statusWord(status) {
    const keys = { waiting: 'st_waiting', received: 'st_received', afk: 'st_afk' };
    return keys[status] ? t(keys[status]) : status;
}

// =============================================================================
// Фоновый «тикер»
// =============================================================================
// Браузер замедляет таймеры вкладки, ушедшей в фон (до 1 раза в секунду, а потом и до раза в минуту):
// для админа это значило бы пропавший heartbeat и замершую раздачу номеров. Таймеры внутри Web Worker
// такому замедлению не подвержены, поэтому «пульс» идёт из воркера. Если воркер недоступен
// (например, запрещён политикой безопасности) или замолчал — тикаем обычным setInterval.
class Ticker {
    constructor(ms, fn) {
        this.ms = ms;
        this.fn = fn;
        this.running = false;
        this.worker = null;
        this.timer = null;
        this.lastFire = 0;
        this.lastWorkerFire = 0;
    }

    start() {
        if (this.running) return;
        this.running = true;
        this.lastWorkerFire = Date.now();
        this._startWorker();
        this.timer = setInterval(() => {
            if (!this.running) return;
            if (this.worker && Date.now() - this.lastWorkerFire < this.ms * 4 + 1000) return;  // воркер жив
            this._fire();
        }, this.ms);
    }

    _startWorker() {
        try {
            if (typeof Worker === 'undefined' || typeof Blob === 'undefined' ||
                typeof URL === 'undefined' || typeof URL.createObjectURL !== 'function') return;
            const src = 'var t=null;onmessage=function(e){var d=e.data||{};' +
                'if(d.cmd==="start"){if(t)clearInterval(t);t=setInterval(function(){postMessage(1)},d.ms)}' +
                'else if(d.cmd==="stop"){if(t)clearInterval(t);t=null}};';
            const url = URL.createObjectURL(new Blob([src], { type: 'text/javascript' }));
            const w = new Worker(url);
            setTimeout(() => { try { URL.revokeObjectURL(url); } catch (e) {} }, 5000);
            w.onmessage = () => {
                if (!this.running) return;
                const now = Date.now();
                this.lastWorkerFire = now;
                if (now - this.lastFire >= this.ms * 0.5) this._fire();   // без «пачки» догоняющих тиков
            };
            w.onerror = () => {
                try { w.terminate(); } catch (e) {}
                if (this.worker === w) this.worker = null;
            };
            w.postMessage({ cmd: 'start', ms: this.ms });
            this.worker = w;
        } catch (e) {
            this.worker = null;
        }
    }

    _fire() {
        this.lastFire = Date.now();
        try { this.fn(); } catch (e) { console.error('Ticker:', e); }
    }

    stop() {
        this.running = false;
        if (this.timer) { clearInterval(this.timer); this.timer = null; }
        if (this.worker) {
            try { this.worker.postMessage({ cmd: 'stop' }); this.worker.terminate(); } catch (e) {}
            this.worker = null;
        }
    }
}

// =============================================================================
// Экран не должен гаснуть у админа (Screen Wake Lock API; работает не во всех браузерах)
// =============================================================================
let _wakeLock = null;

function acquireWakeLock() {
    try {
        if (!navigator.wakeLock || (_wakeLock && !_wakeLock.released)) return;
        navigator.wakeLock.request('screen')
            .then(l => { _wakeLock = l; })
            .catch(e => console.warn('WakeLock недоступен:', (e && e.message) || e));
    } catch (e) { /* нет поддержки — не страшно */ }
}

function releaseWakeLock() {
    try { if (_wakeLock) _wakeLock.release(); } catch (e) {}
    _wakeLock = null;
}

// =============================================================================
// Идентификация и локальное состояние (аналог файлов client_id / username / queue_state)
// =============================================================================
let myClientId = lsGet('client_id');
if (!myClientId) {
    myClientId = generateUUID();
    lsSet('client_id', myClientId);
}

let myUsername = lsGet('username') || '';
if (myUsername && !myUsername.startsWith('@')) myUsername = '@' + myUsername;

function loadQueueState() {
    try { return JSON.parse(lsGet('queue_state')) || {}; } catch (e) { return {}; }
}
function saveQueueState(st) { lsSet('queue_state', JSON.stringify(st)); }

// Пауза после получения заказа и пометка «повторно» — свои у каждого ивента
function eventFlags(st) {
    const id = (app.selectedEvent || EVENT).id;
    st.events = st.events || {};
    return (st.events[id] = st.events[id] || {});
}

function getCooldownRemaining() {
    return Math.max(0, Math.floor((eventFlags(loadQueueState()).cooldown_until || 0) - Date.now() / 1000));
}
function setCooldown(sec) {
    const st = loadQueueState();
    eventFlags(st).cooldown_until = Math.floor(Date.now() / 1000 + sec);
    saveQueueState(st);
}
function isRepeatFlagSet() { return !!eventFlags(loadQueueState()).repeat_flag; }
function setRepeatFlag() {
    const st = loadQueueState();
    eventFlags(st).repeat_flag = true;
    saveQueueState(st);
}

// =============================================================================
// Журнал (в консоль браузера; подробный режим включается LOG_DEBUG = true)
// =============================================================================
const LOG_DEBUG = false;
const log = {
    debug: (...a) => { if (LOG_DEBUG) console.debug(...a); },
    info: (...a) => console.log(...a),
    warn: (...a) => console.warn(...a),
    error: (...a) => console.error(...a),
};

// =============================================================================
// Логика очереди (аналог QueueLogic из Python-версии)
// =============================================================================
class QueueLogic {
    constructor(clientId) {
        this.participants = new Map();      // client_id -> {client_id, username, status, ts, nonce}
        this.leftClients = new Set();
        this.snapshotVersion = 0;
        this.lastTs = 0;
        this.lastNonce = 0;
        this.myClientId = clientId;
        this.myUsername = '';
        this.myCity = null;
        this.currentEventId = null;
        this.inQueue = false;
        this.lastChangeTime = 0;

        this.isAdmin = false;
        this.coordinatorActive = false;
        this.lastCoordinatorHeartbeat = 0;  // мс
        this.controlPause = false;
        this.controlOpenEarly = false;
        this.ticketCounter = 0;

        this.pendingAdminActions = [];      // [{type, client_id}]
        this.pendingAdminJoins = [];        // [{client_id, username, arrival_ts, second_bucket}]
        this.isSyncing = false;

        this._seenJoins = new Map();        // «client_id:nonce» последних заявок — защита от дублей QoS 1
        this._adminStateLoaded = false;
        this._gapHits = 0;                  // клиент: сколько heartbeat подряд говорят «есть снапшот новее»
        this._lastResync = 0;               // мс

        log.info('QueueLogic создан. client_id=%s', clientId);
    }

    // ---------- состояние админа (аналог admin_state.json) ----------

    _stateKey() {
        // В Python файл один на оба города; здесь состояние хранится отдельно для каждого города,
        // чтобы очередь Москвы не «подтекала» в очередь Петербурга.
        return `admin_state:${this.currentEventId}:${this.myCity}`;
    }

    saveAdminState() {
        if (!this.isAdmin || !this.currentEventId || !this.myCity) return;
        try {
            const data = {
                snapshot_version: this.snapshotVersion,
                ticket_counter: this.ticketCounter,
                participants: Array.from(this.participants.values()),
                last_ts: this.lastTs,
                last_nonce: this.lastNonce,
                pending_admin_actions: this.pendingAdminActions.slice(),
                pending_admin_joins: this.pendingAdminJoins.slice(),
            };
            if (!lsSet(this._stateKey(), JSON.stringify(data))) log.error('save_admin_state: хранилище недоступно');
        } catch (e) {
            log.error('save_admin_state:', e);
        }
    }

    loadAdminState(force = false) {
        // Читаем один раз за запуск: сохранение троттлится, и повторная загрузка (например, при возврате
        // со списка участников) откатила бы свежие изменения из памяти.
        const key = this._stateKey();
        if (this._adminStateLoaded === key && !force) return;
        this._adminStateLoaded = key;
        const raw = lsGet(this._stateKey());
        if (!raw) { log.info('ADMIN STATE LOAD: сохранённого состояния нет'); return; }
        try {
            const data = JSON.parse(raw);
            this.snapshotVersion = data.snapshot_version || 0;
            this.ticketCounter = data.ticket_counter || 0;
            this.lastTs = data.last_ts || 0;
            this.lastNonce = data.last_nonce || 0;
            this.participants = new Map();
            for (const p of (data.participants || [])) this.participants.set(p.client_id, p);
            this.pendingAdminActions = Array.from(data.pending_admin_actions || []);
            this.pendingAdminJoins = Array.from(data.pending_admin_joins || []);
            this.inQueue = this.participants.has(this.myClientId);
            log.info('ADMIN STATE LOADED: ver=%d ticket=%d part=%d pj=%d pa=%d',
                this.snapshotVersion, this.ticketCounter, this.participants.size,
                this.pendingAdminJoins.length, this.pendingAdminActions.length);
        } catch (e) {
            log.error('load_admin_state:', e);
        }
    }

    setIdentity(username, city, eventId) {
        this.myUsername = username;
        this.myCity = city;
        this.currentEventId = eventId;
        log.info('Идентификация: username=%s city=%s event=%s is_admin=%s', username, city, eventId, this.isAdmin);
    }

    // ---------- участники ----------

    addOrUpdateParticipant(p) {
        const key = p.client_id;
        this.leftClients.delete(key);
        const old = this.participants.get(key);
        if (old) {
            // (ts, nonce) больше прежнего — запись обновляется
            if (p.ts > old.ts || (p.ts === old.ts && p.nonce > old.nonce)) {
                Object.assign(old, p);
                this.lastChangeTime = Date.now();
                return true;
            }
            return false;
        }
        this.participants.set(key, Object.assign({}, p));
        this.lastChangeTime = Date.now();
        return true;
    }

    removeParticipant(clientId) {
        this.leftClients.add(clientId);
        if (this.participants.has(clientId)) {
            this.participants.delete(clientId);
            this.lastChangeTime = Date.now();
            return true;
        }
        return false;
    }

    applyAction(clientId, actionType) {
        if (actionType === 'leave') {
            this.leftClients.add(clientId);
            if (this.participants.has(clientId)) {
                this.participants.delete(clientId);
                this.lastChangeTime = Date.now();
                return true;
            }
            return false;
        }
        const p = this.participants.get(clientId);
        if (!p) return false;
        if (actionType === 'received') {
            p.status = 'received';
            this.lastChangeTime = Date.now();
        } else if (actionType === 'here') {
            if (p.status === 'afk') {
                p.status = 'waiting';
                this.lastChangeTime = Date.now();
            }
        } else {
            return false;
        }
        return true;
    }

    getSortedParticipants() {
        return Array.from(this.participants.values())
            .sort((a, b) => (a.ts - b.ts) || (a.nonce - b.nonce));
    }

    getActiveQueue() {
        return Array.from(this.participants.values())
            .filter(p => p.status === 'waiting')
            .sort((a, b) => (a.ts - b.ts) || (a.nonce - b.nonce));
    }

    applyAfkRule() {
        // Кто ждёт, а за ним уже 5 человек «получили» — помечается неактивным.
        const arr = this.getSortedParticipants();
        let received = 0;
        let marked = 0;
        for (let i = arr.length - 1; i >= 0; i--) {
            const p = arr[i];
            if (p.status === 'received') {
                received++;
            } else if (p.status === 'waiting' && received >= 5) {
                p.status = 'afk';
                marked++;
                this.lastChangeTime = Date.now();
            }
        }
        if (marked) log.info('AFK-правило: помечено %d', marked);
    }

    getMyStatus() {
        const p = this.participants.get(this.myClientId);
        return p ? p.status : null;
    }

    getMyPosition() {
        const active = this.getActiveQueue();
        for (let i = 0; i < active.length; i++) {
            if (active[i].client_id === this.myClientId) return i + 1;
        }
        return null;
    }

    clearForEvent() {
        this.participants.clear();
        this.leftClients.clear();
        this.snapshotVersion = 0;
        this.lastTs = 0;
        this.lastNonce = 0;
        this.inQueue = false;
        this.lastChangeTime = Date.now();
        this.coordinatorActive = false;
        this.controlPause = false;
        this.controlOpenEarly = false;
        this.ticketCounter = 0;
        this.pendingAdminActions = [];
        this.pendingAdminJoins = [];
        this.isSyncing = false;
        log.info('Сброс состояния очереди %s/%s', this.currentEventId, this.myCity);
    }

    // ---------- снапшоты ----------

    loadSnapshot(snapshot, isFromCoordinator = false) {
        const incoming = Number.isFinite(snapshot.version) ? snapshot.version : 0;
        if (!isFromCoordinator && incoming <= this.snapshotVersion) return false;
        // От координатора версию берём как есть (даже если админ перезапустился и счёт пошёл заново),
        // иначе сверка версий по heartbeat не сработает.
        if (isFromCoordinator || incoming > this.snapshotVersion) this.snapshotVersion = incoming;
        const newP = new Map();
        for (const p of (Array.isArray(snapshot.queue) ? snapshot.queue : [])) {
            if (p && p.client_id !== undefined && !this.leftClients.has(p.client_id)) {
                newP.set(p.client_id, Object.assign({}, p));
            }
        }
        const old = this.participants.size;
        this.participants = newP;
        this.lastTs = snapshot.last_ts || 0;
        this.lastNonce = snapshot.last_nonce || 0;
        this.inQueue = this.participants.has(this.myClientId);
        this.isSyncing = false;
        this.lastChangeTime = Date.now();
        log.debug('SNAPSHOT LOADED: v%d (%d->%d) from_coord=%s', incoming, old, this.participants.size, isFromCoordinator);
        return true;
    }

    buildSnapshot() {
        this.snapshotVersion += 1;
        return {
            version: this.snapshotVersion,
            last_ts: this.lastTs,
            last_nonce: this.lastNonce,
            queue: Array.from(this.participants.values(), p => Object.assign({}, p)),
        };
    }

    // ---------- события пользователя ----------

    addJoinEvent(username) {
        // Повторная заявка после «Покинуть очередь»: иначе loadSnapshot вечно отбрасывает нас как «ушедшего»
        this.leftClients.delete(this.myClientId);
        return {
            client_id: this.myClientId, username: username, city: this.myCity,
            ts: Date.now() / 1000, nonce: randomNonce(),
        };
    }

    addActionEvent(actionType) {
        return {
            client_id: this.myClientId, type: actionType, ts: Date.now() / 1000,
            nonce: randomNonce(), city: this.myCity,
        };
    }

    hasDuplicateClientId() {
        const p = this.participants.get(this.myClientId);
        return !!(p && (p.status === 'waiting' || p.status === 'afk'));
    }

    hasDuplicateUsername(username) {
        for (const p of this.participants.values()) {
            if (p.username === username && (p.status === 'waiting' || p.status === 'afk')) return true;
        }
        return false;
    }

    // ---------- координатор ----------

    updateCoordinatorHeartbeat(msgTs, retained = false) {
        // Возраст проверяем только у retained-heartbeat (его брокер отдаёт при подписке, он может быть
        // старым). «Живой» heartbeat принимаем всегда: иначе телефон с неверными часами (>60 с) никогда
        // не увидит координатора и уйдёт в децентрализованный режим.
        const now = Date.now() / 1000;
        if (retained && msgTs && Math.abs(now - msgTs) > HEARTBEAT_MAX_AGE) {
            log.debug('retained HB отклонён как stale (age=%ss)', Math.abs(now - msgTs).toFixed(1));
            return false;
        }
        const was = this.coordinatorActive;
        this.coordinatorActive = true;
        this.lastCoordinatorHeartbeat = Date.now();
        if (!was) log.info('Координатор активирован');
        return true;
    }

    noteCoordinatorVersion(v) {
        // Клиент сверяет версию снапшота из heartbeat со своей. Если два heartbeat подряд (≈10 с) говорят
        // о другой версии — мы пропустили снапшот (QoS 0 теряется). Возвращает true, если пора заново
        // подписаться на retained-снапшот: это дёшево для брокера (одно сообщение одному клиенту).
        if (!Number.isInteger(v)) return false;
        if (v === this.snapshotVersion) {
            this._gapHits = 0;
            return false;
        }
        this._gapHits += 1;
        const now = Date.now();
        if (this._gapHits >= 2 && now - this._lastResync >= RESYNC_MIN_INTERVAL) {
            this._gapHits = 0;
            this._lastResync = now;
            return true;
        }
        return false;
    }

    checkCoordinatorTimeout() {
        if (this.isAdmin) return;
        if (this.coordinatorActive && (Date.now() - this.lastCoordinatorHeartbeat > COORDINATOR_TIMEOUT)) {
            this.coordinatorActive = false;
            log.warn('Таймаут координатора — децентрализованный режим');
        }
    }

    // ---------- админ: пакетная раздача номеров ----------

    addPendingJoin(clientId, username, joinNonce) {
        // Админ получил заявку. Кладём её в «секундный» буфер по часам АДМИНА: часы одни для всех,
        // поэтому выиграть место подкруткой времени на своём телефоне нельзя. true — заявка принята.
        if (joinNonce !== undefined && joinNonce !== null) {
            // QoS 1 может доставить одно сообщение дважды — повтор игнорируем
            const key = clientId + ':' + joinNonce;
            if (this._seenJoins.has(key)) return false;
            this._seenJoins.set(key, true);
            while (this._seenJoins.size > SEEN_JOINS_MAX) {
                this._seenJoins.delete(this._seenJoins.keys().next().value);
            }
        }
        const cur = this.participants.get(clientId);
        if (cur && (cur.status === 'waiting' || cur.status === 'afk')) return false;   // уже в очереди
        for (const j of this.pendingAdminJoins) {
            if (j.client_id === clientId) return false;   // заявка уже в буфере: остаётся первая
        }
        const now = Date.now() / 1000;
        this.pendingAdminJoins.push({
            client_id: clientId,
            username: Array.from(String(username)).slice(0, 64).join(''),   // по символам Unicode, как в Python
            arrival_ts: now,
            second_bucket: Math.floor(now),
        });
        log.debug('ADMIN JOIN в буфер: %s bucket=%d (в буфере %d)', clientId, Math.floor(now), this.pendingAdminJoins.length);
        return true;
    }

    processNextAdminBatch() {
        // Закрывает ВСЕ готовые «секундные пакеты» за один проход и раздаёт номера.
        //
        // Пакет секунды S готов, когда S уже закончилась и прошло ещё BATCH_SETTLE (ждём опоздавших
        // по сети). Внутри пакета порядок случайный; пакеты идут друг за другом по времени. Пример:
        // в 10:12:31 заявку подали 7 человек — они делят между собой 7 подряд идущих мест случайно,
        // а все, кто подал в 10:12:32 и позже, получат места после них.
        // Возвращает true, если очередь изменилась (снапшот публикует вызывающий, одним сообщением).
        if (!this.isAdmin || this.pendingAdminJoins.length === 0) return false;
        const limit = Date.now() / 1000 - BATCH_SETTLE / 1000;

        const closedSet = new Set();
        for (const j of this.pendingAdminJoins) {
            if (j.second_bucket + 1 <= limit) closedSet.add(j.second_bucket);
        }
        if (closedSet.size === 0) return false;

        const closed = Array.from(closedSet).sort((a, b) => a - b);
        const groups = new Map();
        const rest = [];
        for (const sec of closed) groups.set(sec, []);
        for (const j of this.pendingAdminJoins) {
            const g = groups.get(j.second_bucket);
            if (g) g.push(j); else rest.push(j);
        }
        this.pendingAdminJoins = rest;

        for (const sec of closed) {
            const group = groups.get(sec);
            shuffleInPlace(group);
            // ts — время пакета; не убывает, даже если часы админа прыгнули назад.
            // Клиенты сортируют по (ts, nonce), а nonce растёт по ходу раздачи — порядок сохраняется.
            const ts = Math.max(sec, this.lastTs);
            for (const j of group) {
                const cid = j.client_id;
                this.ticketCounter += 1;
                // повторная заявка после «Получил» заменяет старую запись и уходит в конец очереди
                this.participants.set(cid, {
                    client_id: cid, username: j.username,
                    status: 'waiting', ts: ts, nonce: this.ticketCounter,
                });
                this.leftClients.delete(cid);
            }
            this.lastTs = ts;
            this.lastNonce = this.ticketCounter;
            log.info('ADMIN пакет %s: заявок %d', new Date(sec * 1000).toLocaleTimeString('ru-RU'), group.length);
        }
        this.applyAfkRule();
        this.lastChangeTime = Date.now();
        this.inQueue = this.participants.has(this.myClientId);
        return true;
    }

    processAdminActions(limit = 500) {
        // Применяет накопленные действия пользователей (received/here/leave) за один проход.
        // Возвращает true, если очередь изменилась.
        if (!this.isAdmin || this.pendingAdminActions.length === 0) return false;
        const batch = this.pendingAdminActions.slice(0, limit);
        this.pendingAdminActions = this.pendingAdminActions.slice(batch.length);
        for (const a of batch) {
            const atype = a.type || '';
            const cid = a.client_id;
            if (atype === 'leave') {
                this.pendingAdminJoins = this.pendingAdminJoins.filter(j => j.client_id !== cid);
                this.participants.delete(cid);
                this.leftClients.add(cid);
            } else if (this.participants.has(cid)) {
                this.applyAction(cid, atype);
            }
        }
        this.applyAfkRule();
        this.lastChangeTime = Date.now();
        this.inQueue = this.participants.has(this.myClientId);
        return true;
    }
}

// =============================================================================
// MQTT-клиент (аналог MQTTClient из Python-версии)
// =============================================================================
class MQTTClient {
    constructor(logic, app) {
        this.logic = logic;
        this.app = app;
        this._clientGen = 0;
        this.client = null;
        this.connected = false;
        this.connectedAt = 0;
        this.disconnectedAt = Date.now();
        this.lastIncomingTime = Date.now();
        // У пользователя идентификатор на брокере свой на каждую загрузку страницы: две вкладки с одним
        // client_id выбивали бы друг друга с брокера по кругу. У админа сессия постоянная
        // (clean=false) и идентификатор стабильный, см. usePersistentSession().
        this.cleanSession = true;
        this._guestId = 'w_' + randomHex(6);
        // Исходящая очередь: [{topic, payload, qos, retain, key}]
        this.publishQueue = [];
        this.subscribedTopics = [];
        // Снапшоты не кладём в очередь готовыми: копим «запрос» и собираем содержимое в момент
        // отправки. Сколько бы изменений ни случилось — уйдёт одно сообщение с самым свежим состоянием.
        this._snapshotRequested = false;
        this._lastSnapshotTime = 0;
        this._lastSnapshotSize = 0;
        this.publishedVersion = 0;
        this._lastHardReset = 0;
        this._stopped = false;
        this._ticker = new Ticker(WORKER_TICK, () => this._tick());
    }

    start() {
        this._createClient();
        this._ticker.start();
    }

    _brokerClientId() {
        if (this.cleanSession) return this._guestId;
        return 'admin_' + String(this.app.clientId).replace(/[^0-9a-zA-Z]/g, '').slice(0, 12);
    }

    _createClient() {
        this._clientGen += 1;
        const gen = this._clientGen;
        const cid = this._brokerClientId();
        this.client = null;
        this.disconnectedAt = Date.now();
        try {
            const c = mqtt.connect(MQTT_BROKER, {
                clientId: cid,
                clean: this.cleanSession,
                keepalive: MQTT_KEEPALIVE,
                // Переподключения (с этой паузой) ведёт сама библиотека. Подписки отправляем сами в
                // _cbConnect, поэтому её автоподписка отключена — иначе подписки ушли бы дважды.
                reconnectPeriod: this.cleanSession ? 3000 : 1000,
                connectTimeout: 30000,
                resubscribe: false,
                queueQoSZero: false,
                protocolVersion: 4,
            });
            this.client = c;
            c.on('connect', () => this._cbConnect(gen));
            c.on('close', () => this._cbDisconnect(gen));
            c.on('message', (topic, payload, packet) => this._cbMessage(topic, payload, packet, gen));
            c.on('error', (e) => { if (gen === this._clientGen) log.error('MQTT: ошибка:', (e && e.message) || e); });
            log.info('MQTT: client создан gen=%d id=%s keepalive=%d clean=%s', gen, cid, MQTT_KEEPALIVE, this.cleanSession);
        } catch (e) {
            log.error('MQTT: connect:', e);
            this.connected = false;
        }
    }

    _cbConnect(gen) {
        if (gen !== this._clientGen) return;
        try {
            this.connected = true;
            this.connectedAt = Date.now();
            this.lastIncomingTime = Date.now();
            log.info('MQTT: подключено (gen=%d)', gen);
            this._resubscribe();
            if (this.logic.isAdmin) {
                // QoS 0 снапшот мог потеряться при обрыве — после возврата связи публикуем заново
                this._snapshotRequested = true;
            }
        } catch (e) {
            log.error('MQTT: on_connect:', e);
        }
    }

    _cbDisconnect(gen) {
        if (gen !== this._clientGen) return;
        // 'close' приходит и после каждой неудачной попытки подключения; «момент обрыва» — только первый
        if (this.connected) {
            this.connected = false;
            this.disconnectedAt = Date.now();
            log.warn('MQTT: отключено (gen=%d)', gen);
        }
    }

    _cbMessage(topic, payload, packet, gen) {
        if (gen !== this._clientGen) return;
        try {
            this.lastIncomingTime = Date.now();
            const msg = JSON.parse(decodePayload(payload));
            this._handleMessage(topic, msg, !!(packet && packet.retain));
        } catch (e) {
            log.error('MQTT: on_message:', e);
        }
    }

    _handleMessage(topic, payload, retained = false) {
        const logic = this.logic;
        if (payload === null || typeof payload !== 'object') return;
        const parts = topic.split('/');
        if (parts.length >= 4 && parts[0] === 'event') {
            const eventId = parts[1], city = parts[2], mtype = parts[3];
            if (eventId !== logic.currentEventId) return;

            if (mtype === 'join' && city === logic.myCity) {
                if (has(payload, 'client_id', 'username', 'ts', 'nonce')) {
                    if (logic.isAdmin) {
                        logic.addPendingJoin(payload.client_id, payload.username, payload.nonce);
                    } else if (!logic.coordinatorActive) {
                        const newP = {
                            client_id: payload.client_id, username: payload.username,
                            status: 'waiting', ts: payload.ts, nonce: payload.nonce,
                        };
                        if (logic.addOrUpdateParticipant(newP)) {
                            logic.applyAfkRule();
                            this.requestSnapshot();
                        }
                    }
                }
            } else if (mtype === 'action' && city === logic.myCity) {
                if (has(payload, 'client_id', 'type')) {
                    if (logic.isAdmin) {
                        logic.pendingAdminActions.push({ type: payload.type, client_id: payload.client_id });
                    } else if (!logic.coordinatorActive) {
                        if (logic.applyAction(payload.client_id, payload.type)) {
                            logic.applyAfkRule();
                            this.requestSnapshot();
                        }
                    }
                }
            } else if (mtype === 'snapshot' && city === logic.myCity) {
                if (!logic.isAdmin) {
                    if (logic.loadSnapshot(payload, logic.coordinatorActive) && this.app.onSnapshot) this.app.onSnapshot();
                }
            }
        }

        if (topic.endsWith('/coordinator/status')) {
            if (parts.length >= 4 && parts[1] === logic.currentEventId && parts[2] === logic.myCity) {
                if (payload.active) {
                    const ok = logic.updateCoordinatorHeartbeat(payload.ts || 0, retained);
                    if (ok && !retained && !logic.isAdmin) {
                        // «v» — версия последнего опубликованного снапшота. Не совпала дважды подряд —
                        // мы пропустили сообщение: просим у брокера retained-копию заново.
                        if (logic.noteCoordinatorVersion(payload.v)) {
                            log.warn('Пропущен снапшот (heartbeat v=%s, у нас v=%s) — resync', payload.v, logic.snapshotVersion);
                            this.resyncSnapshot();
                        }
                    }
                } else {
                    logic.coordinatorActive = false;
                    log.info('Координатор деактивирован явно');
                }
            }
        } else if (topic.endsWith('/control')) {
            if (parts.length >= 4 && parts[1] === logic.currentEventId && parts[2] === logic.myCity) {
                const action = payload.action;
                log.info('Control:', action, payload);
                if (has(payload, 'pause') || has(payload, 'open_early')) {
                    // Новый формат: сообщение несёт ПОЛНОЕ состояние. Retained-копия на брокере всегда
                    // актуальна, и новичок не теряет «открыто досрочно» после пары «пауза/возобновить».
                    if (has(payload, 'pause')) logic.controlPause = !!payload.pause;
                    if (has(payload, 'open_early')) logic.controlOpenEarly = !!payload.open_early;
                } else if (action === 'pause_queue') {
                    logic.controlPause = true;
                } else if (action === 'resume_queue') {
                    logic.controlPause = false;
                } else if (action === 'open_queue_early') {
                    logic.controlOpenEarly = true;
                }
            }
        }

        this.app.uiDirty = true;
    }

    // ---------- снапшоты ----------

    requestSnapshot() {
        // Просит опубликовать снапшот очереди. Сам снапшот собирает и отправляет рабочий цикл, не чаще
        // интервала _snapshotInterval(): сколько бы запросов ни пришло — уйдёт одно сообщение.
        this._snapshotRequested = true;
    }

    _snapshotInterval() {
        const bySize = this._lastSnapshotSize / SNAPSHOT_BYTES_PER_SEC * 1000;
        return Math.min(SNAPSHOT_MAX_INTERVAL, Math.max(SNAPSHOT_MIN_INTERVAL, bySize));
    }

    _sendSnapshot(now) {
        const eid = this.logic.currentEventId, city = this.logic.myCity;
        if (!(eid && city)) { this._snapshotRequested = false; return; }
        const snap = this.logic.buildSnapshot();
        const payload = jdumps(snap);
        try {
            this.client.publish(`event/${eid}/${city}/snapshot`, payload, { qos: 0, retain: true });
        } catch (e) {
            log.error('snapshot publish:', e);
            return;
        }
        this._snapshotRequested = false;
        this._lastSnapshotTime = now;
        this._lastSnapshotSize = byteLength(payload);
        this.publishedVersion = snap.version;
        log.info('SNAPSHOT -> v%d, %d участников, %d байт (следующий не раньше чем через %s с)',
            snap.version, snap.queue.length, this._lastSnapshotSize, (this._snapshotInterval() / 1000).toFixed(1));
    }

    resyncSnapshot() {
        // Повторная подписка заставляет брокер заново отдать retained-снапшот (только этому клиенту).
        try {
            if (this.client && this.connected && this.logic.currentEventId && this.logic.myCity) {
                this.client.subscribe(`event/${this.logic.currentEventId}/${this.logic.myCity}/snapshot`, { qos: 0 });
            }
        } catch (e) {
            log.error('resync_snapshot:', e);
        }
    }

    // ---------- подписки ----------

    usePersistentSession() {
        // Для админа. Пока его связь «моргнула», брокер копит заявки QoS 1 и отдаёт их при возврате
        // (при clean=true они терялись безвозвратно). Подключение — под отдельным, стабильным
        // идентификатором: стартовое «гостевое» подключение страницы не стирает старую сессию админа.
        if (!this.cleanSession) return;
        this.cleanSession = false;
        this._hardReset();
    }

    _resubscribe() {
        const eid = this.logic.currentEventId, city = this.logic.myCity;
        if (!(eid && city)) return;
        if (!this.client || !this.connected) return;      // подписки уйдут из _cbConnect
        const base = `event/${eid}/${city}`;
        let topics;
        if (this.logic.isAdmin) {
            // Админу не нужен собственный снапшот (эхо такого же размера, как и отправка).
            // coordinator/status оставляем: эхо heartbeat служит сторожем живости соединения.
            topics = [[`${base}/join`, 1], [`${base}/action`, 1],
                [`${base}/coordinator/status`, 0], [`${base}/control`, 1]];
        } else {
            topics = [[`${base}/join`, 0], [`${base}/action`, 0], [`${base}/snapshot`, 0],
                [`${base}/coordinator/status`, 0], [`${base}/control`, 1]];
        }
        const wanted = new Set(topics.map(t => t[0]));
        for (const old of this.subscribedTopics) {
            if (!wanted.has(old)) {
                try { this.client.unsubscribe(old); } catch (e) {}
            }
        }
        for (const [t, q] of topics) this.client.subscribe(t, { qos: q });
        this.subscribedTopics = topics.map(t => t[0]);
        log.info('MQTT: подписки отправлены (%d)', topics.length);
    }

    // ---------- публикация ----------

    publish(topic, payload, qos = 0, retain = false, key = null) {
        // key: если в очереди уже есть сообщение с таким ключом, оно заменяется новым (остаётся одно).
        // Так heartbeat не копится за время обрыва связи.
        const item = { topic, payload, qos, retain, key };
        if (key !== null) {
            for (let i = 0; i < this.publishQueue.length; i++) {
                if (this.publishQueue[i].key === key) { this.publishQueue[i] = item; return; }
            }
        }
        this.publishQueue.push(item);
        while (this.publishQueue.length > PUBLISH_QUEUE_MAX) {
            // выбрасываем самое старое QoS 0; заявки и действия (QoS 1) бережём до последнего
            const i = this.publishQueue.findIndex(x => x.qos === 0);
            if (i >= 0) this.publishQueue.splice(i, 1); else this.publishQueue.shift();
        }
    }

    publishNow(topic, payload, qos = 0, retain = false) {
        try {
            if (this.client) this.client.publish(topic, payload, { qos, retain });
        } catch (e) {
            log.error('publish_now:', e);
        }
    }

    _pump(now) {
        // Один шаг исходящей очереди. Работаем только при живом соединении (см. _workerStep),
        // поэтому принятое клиентом сообщение сразу уходит из очереди.
        if (this.publishQueue.length) {
            const item = this.publishQueue[0];
            try {
                this.client.publish(item.topic, item.payload, { qos: item.qos, retain: item.retain });
            } catch (e) {
                // «ядовитое» сообщение (например, невалидный topic) не должно вставать в голове очереди
                log.error('publish (сообщение отброшено):', e);
            }
            this.publishQueue.shift();
            return;
        }
        if (this._snapshotRequested && now - this._lastSnapshotTime >= this._snapshotInterval()) {
            this._sendSnapshot(now);
        }
    }

    _hardReset() {
        log.warn('HARD RESET MQTT (was gen=%d)', this._clientGen);
        this._lastHardReset = Date.now();
        const old = this.client;
        try { if (old) old.end(true); } catch (e) {}   // сначала гасим старый, чтобы он не «перебивал» новое соединение тем же id
        this.connected = false;
        this.connectedAt = 0;
        this.subscribedTopics = [];
        this.lastIncomingTime = Date.now();
        this._createClient();                          // gen+1: колбэки старого клиента теперь игнорируются
    }

    _workerStep(now) {
        // Переподключения ведёт сама библиотека. «Жёсткий» перезапуск — только если связи нет долго.
        try {
            if (this.connected && this.client && !this.client.connected) {
                log.warn('MQTT: client.connected==false, сбрасываем флаг');
                this.connected = false;
                this.disconnectedAt = now;
            }
        } catch (e) {}
        if (!this.connected) {
            if (now - this.disconnectedAt > RECONNECT_HARD_AFTER && now - this._lastHardReset > RECONNECT_HARD_AFTER) {
                log.warn('MQTT: связи нет %d с — hard reset', Math.round((now - this.disconnectedAt) / 1000));
                this._hardReset();
            }
            return;
        }

        // Watchdog (только для админа): эхо его же heartbeat приходит раз в ~5 с
        if (this.logic.isAdmin && this.connectedAt > 0) {
            const idle = now - this.lastIncomingTime;
            const uptime = now - this.connectedAt;
            if (uptime > 45000 && idle > 30000 && now - this._lastHardReset > 30000) {
                log.warn('WATCHDOG: тишина %d с — hard reset', Math.round(idle / 1000));
                this._hardReset();
                return;
            }
        }

        this._pump(now);
    }

    _tick() {
        if (this._stopped) return;
        try {
            this._workerStep(Date.now());
        } catch (e) {
            log.error('MQTT worker:', e);
        }
    }

    stop() {
        log.info('MQTT stop');
        this._stopped = true;
        this._ticker.stop();
        try { if (this.client) this.client.end(true); } catch (e) {}
    }
}

// =============================================================================
// Координатор (админ): heartbeat, разбор заявок/действий, сохранение состояния
// =============================================================================
// Цикл идёт от Worker-тикера, а не от обычного таймера страницы: у вкладки в фоне таймеры замедляются,
// и тогда пропадал бы heartbeat (пользователи через 25 с уходили бы в децентрализованный режим)
// и переставали бы раздаваться номера.
class AdminCoordinator {
    constructor(app) {
        this.app = app;
        this.running = false;
        this._lastHb = 0;
        this._lastSave = 0;
        this._stateDirty = false;
        this._ticker = new Ticker(COORD_TICK, () => this._loop());
    }

    start() {
        if (this.running) return;
        this.running = true;
        this._ticker.start();
        log.info('Координатор запущен');
    }

    stop() {
        this.running = false;
        this._ticker.stop();
    }

    _loop() {
        try {
            this.tick(Date.now());
        } catch (e) {
            log.error('Coordinator.tick:', e);
        }
    }

    sendHeartbeat(now) {
        const app = this.app;
        const topic = `event/${app.selectedEvent.id}/${app.selectedCity}/coordinator/status`;
        const hb = { active: true, ts: now / 1000, v: app.mqtt.publishedVersion };
        // key='hb': в очереди всегда не больше одного heartbeat, даже если связь надолго пропадала
        app.mqtt.publish(topic, jdumps(hb), 1, false, 'hb');
    }

    tick(now) {
        const app = this.app;
        const logic = app.logic;
        if (!(logic.isAdmin && app.selectedEvent && app.selectedCity)) return;
        if (now - this._lastHb >= HEARTBEAT_INTERVAL) {
            this._lastHb = now;
            this.sendHeartbeat(now);
        }

        let changed = logic.processAdminActions();
        if (logic.processNextAdminBatch()) changed = true;
        if (changed) {
            this._stateDirty = true;
            app.mqtt.requestSnapshot();      // публикацией и её частотой управляет MQTTClient
            app.uiDirty = true;
        }

        if (this._stateDirty && now - this._lastSave >= STATE_SAVE_INTERVAL) {
            this._stateDirty = false;
            this._lastSave = now;
            logic.saveAdminState();
        }
    }

    flush() {
        // Сохранить состояние немедленно (при закрытии страницы).
        this._stateDirty = false;
        this.app.logic.saveAdminState();
    }
}

// =============================================================================
// Приложение: общее состояние (аналог QueueApp)
// =============================================================================
const app = {
    clientId: myClientId,
    username: myUsername,
    isAdmin: false,
    selectedEvent: null,
    selectedCity: null,
    uiDirty: false,
    logic: null,
    mqtt: null,
    coordinator: null,
    onSnapshot: null,
};
app.logic = new QueueLogic(myClientId);
app.mqtt = new MQTTClient(app.logic, app);
app.coordinator = new AdminCoordinator(app);

// Состояние экрана очереди (аналог полей QueueScreen)
let isJoining = false;
let joinCheckTimer = null;
let queueScreenEventId = null;
let queueScreenCity = null;

// Заявка подтверждена, как только снапшот содержит нас: номер от координатора окончателен,
// и ждать таймер проверки (до 25 с), чтобы показать его, незачем.
function confirmJoin() {
    if (joinCheckTimer) { clearTimeout(joinCheckTimer); joinCheckTimer = null; }
    isJoining = false;
    app.logic.isSyncing = false;
}
app.onSnapshot = () => {
    if (isJoining && app.logic.getMyStatus() !== null) confirmJoin();
};

// =============================================================================
// DOM
// =============================================================================
const screenQueue  = document.getElementById('screen-queue');
const modalInfo    = document.getElementById('modal-info');

// Подсказка внизу экрана админа (только там): команды пауза/возобновить идут по обычной сети,
// поэтому одно нажатие может потеряться — нажать надо несколько раз.
const ADMIN_HINT_TEXT = 'Кликайте по кнопкам действия (остановить/возобновить) несколько раз, для гарантированного срабатывания';

function ensureAdminScreen() {
    if (!document.getElementById('screen-admin')) {
        const s = document.createElement('div');
        s.id = 'screen-admin';
        s.className = 'screen';
        s.innerHTML = `
            <div id="admin-event-name" class="queue-label"></div>
            <div id="admin-queue-status" class="queue-label"></div>
            <div id="admin-timer" class="queue-label"></div>
            <button id="btn-open-early" class="action-button">Открыть очередь досрочно</button>
            <button id="btn-pause" class="action-button">Пауза</button>
            <button id="btn-resume" class="action-button">Возобновить</button>
            <button id="btn-admin-participants" class="action-button">Список участников</button>
        `;
        document.body.appendChild(s);
    }
    // Отсчёт до начала — под статусом (и тогда, когда экран уже есть в вашей разметке без него)
    const status = document.getElementById('admin-queue-status');
    if (status && status.parentNode && !document.getElementById('admin-timer')) {
        const timer = document.createElement('div');
        timer.id = 'admin-timer';
        timer.className = 'queue-label';
        status.parentNode.insertBefore(timer, status.nextSibling);
    }
    // Подсказка — последний элемент экрана админа (и тогда, когда экран уже есть в вашей разметке)
    const screen = document.getElementById('screen-admin');
    if (screen && !document.getElementById('admin-hint')) {
        const h = document.createElement('div');
        h.id = 'admin-hint';
        h.className = 'queue-label';
        h.style.cssText = 'margin-top:auto;padding-top:24px;text-align:center;font-size:0.85em;opacity:0.8';
        h.textContent = ADMIN_HINT_TEXT;
        screen.appendChild(h);
    }
}
ensureAdminScreen();

// =============================================================================
// Ссылка «Обновления и обратная связь» — полоса в самом низу страницы (на всех экранах)
// =============================================================================
const FOOTER_TEXT = 'Обновления и обратная связь';
const FOOTER_URL = 'https://t.me/Gacha_Queue';

function installFooter() {
    if (document.getElementById('app-footer')) return;
    // Полоса закреплена внизу окна, а каждому экрану добавлен нижний отступ ровно под неё:
    // содержимое экранов заканчивается над полосой, поэтому текст не перекрывается.
    const style = document.createElement('style');
    style.id = 'app-footer-style';
    style.textContent = [
        ':root{--qf-h:44px;--qf-safe:env(safe-area-inset-bottom,0px)}',
        '.screen{box-sizing:border-box!important;padding-bottom:calc(var(--qf-h) + var(--qf-safe) + 16px)!important}',
        '#app-footer{position:fixed;left:0;right:0;bottom:0;z-index:50;box-sizing:border-box;' +
            'height:calc(var(--qf-h) + var(--qf-safe));padding-bottom:var(--qf-safe);' +
            'display:flex;align-items:center;justify-content:center;' +
            'background:rgba(18,18,18,.94);border-top:1px solid rgba(255,255,255,.08)}',
        '#app-footer a{color:#6ab3f3;font:15px/1.2 sans-serif;text-decoration:underline;padding:12px 16px}',
    ].join('\n');
    (document.head || document.body).appendChild(style);

    const bar = document.createElement('div');
    bar.id = 'app-footer';
    const a = document.createElement('a');
    a.id = 'app-footer-link';
    a.href = FOOTER_URL;
    a.target = '_blank';
    a.rel = 'noopener noreferrer';
    a.textContent = FOOTER_TEXT;
    bar.appendChild(a);
    document.body.appendChild(bar);
}
installFooter();

// =============================================================================
// Нажатые кнопки: вместо голубого прямоугольника браузера кнопка на время нажатия темнеет.
// Квадраты выбора языка (.lang-square) не подсвечиваются совсем: ни голубым, ни красным.
// =============================================================================
// Цвет тот же, что у нажатой кнопки в Android-версии (тёмно-красный). Хотите другой — меняйте PRESSED_COLOR.
const PRESSED_COLOR = '#a61a1f';

function installPressStyles() {
    if (document.getElementById('press-style')) return;
    const style = document.createElement('style');
    style.id = 'press-style';
    style.textContent = [
        '*{-webkit-tap-highlight-color:transparent}',                 // та самая голубая подсветка касания
        'button,a.link-button,a.action-button{-webkit-user-select:none;user-select:none}',
        'button:not(.lang-square),a.link-button,a.action-button{transition:background-color .2s}',
        // темнеет сразу, а при отпускании цвет возвращается плавно; выключенные кнопки не реагируют
        'button.pressed:not(:disabled),button:active:not(:disabled):not(.lang-square),a.pressed,a.link-button:active,a.action-button:active{' +
            'background-color:' + PRESSED_COLOR + '!important;color:#fff!important;transition:none}',
        '#app-footer a.pressed,#app-footer a:active{background-color:transparent!important;color:#6ab3f3!important;opacity:.5}',
    ].join('\n');
    (document.head || document.body).appendChild(style);

    // Нажатое состояние ставим сами: так оно одинаково на любом телефоне и заметно даже при коротком касании.
    let held = null, timer = 0, startX = 0, startY = 0;
    const listen = (type, handler) => document.addEventListener(type, handler, { passive: true, capture: true });
    const release = () => { clearTimeout(timer); const el = held; held = null; return el; };
    listen('pointerdown', (e) => {
        const old = release();
        if (old) old.classList.remove('pressed');
        const el = e.target && e.target.closest ? e.target.closest('button:not(.lang-square), a.link-button, a.action-button, #app-footer a') : null;
        if (!el || el.disabled || e.button > 0) return;
        held = el;
        startX = e.clientX;
        startY = e.clientY;
        timer = setTimeout(() => el.classList.add('pressed'), 80);    // пауза, чтобы не мигать, когда список листают
    });
    listen('pointerup', (e) => {                                      // палец отпустили: короткое касание тоже видно
        const el = release();
        if (!el) return;
        if (Math.abs(e.clientX - startX) > 20 || Math.abs(e.clientY - startY) > 20) {
            el.classList.remove('pressed');                           // палец увели в сторону — это не нажатие
            return;
        }
        el.classList.add('pressed');
        setTimeout(() => el.classList.remove('pressed'), 130);
    });
    listen('pointercancel', () => {                                   // начали листать — это не нажатие
        const el = release();
        if (el) el.classList.remove('pressed');
    });
}
installPressStyles();

// =============================================================================
// Ссылки на Telegram открываются сразу в приложении Telegram, минуя браузер (Android)
// =============================================================================
// Обычная ссылка https://t.me/... сначала грузит страницу сайта в браузере, и только она предлагает открыть Telegram.
// На Android (Chrome и браузеры на его основе) такую ссылку заменяем адресом вида intent://...: приложение Telegram
// есть — открывается оно, браузера нет; приложения нет — открывается та же страница https://t.me/...
// На iPhone и на компьютере всё как раньше. Выключить это целиком: TELEGRAM_DIRECT = false.
const TELEGRAM_DIRECT = true;
const TG_WEB_RE = /^https:\/\/t\.me\/([A-Za-z0-9_]+)(?:\/(\d+))?\/?$/i;

function telegramWebUrl(name, post) {
    return 'https://t.me/' + encodeURIComponent(name) + (post ? '/' + encodeURIComponent(post) : '');
}

function telegramIntentUrl(name, post) {
    // Имя вводят сами пользователи, поэтому кодируем: «&», «#», «;» и пробел не должны менять смысл адреса.
    const query = 'domain=' + encodeURIComponent(name) + (post ? '&post=' + encodeURIComponent(post) : '');
    return 'intent://resolve?' + query + '#Intent;scheme=tg;S.browser_fallback_url=' +
        encodeURIComponent(telegramWebUrl(name, post)) + ';end';
}

// Можно ли отсюда запускать приложение Telegram: только Chrome и браузеры на его основе на Android.
// Встроенные просмотрщики (WebView) адреса intent:// не понимают и показали бы страницу с ошибкой.
function canOpenTelegramApp() {
    if (!TELEGRAM_DIRECT) return false;
    const ua = (typeof navigator !== 'undefined' && navigator.userAgent) || '';
    return /Android/i.test(ua) && /Chrome\//.test(ua) && !/;\s*wv\)/.test(ua);
}

function navigateExternal(url) { window.location.href = url; }

function openTelegramLink(name, post) {       // чат, канал или сообщение
    name = String(name || '');
    if (!name) return;
    if (canOpenTelegramApp()) navigateExternal(telegramIntentUrl(name, post));
    else window.open(telegramWebUrl(name, post), '_blank', 'noopener');
}

// Все ссылки на странице вида https://t.me/<канал> или https://t.me/<канал>/<номер сообщения> (ссылка внизу,
// «Открыть фотографии мерча» и любые будущие) перехватывает один обработчик; остальные ссылки он не трогает.
document.addEventListener('click', function (e) {
    try {
        if (e.defaultPrevented || (e.button || 0) !== 0 || e.metaKey || e.ctrlKey || e.shiftKey || e.altKey) return;
        const a = e.target && e.target.closest ? e.target.closest('a[href]') : null;
        const m = a && TG_WEB_RE.exec(String(a.href || ''));
        if (!m || !canOpenTelegramApp()) return;
        e.preventDefault();
        navigateExternal(telegramIntentUrl(m[1], m[2]));
    } catch (err) { /* если что-то пошло не так, остаётся обычная ссылка */ }
}, true);

const usernameInput = document.getElementById('username-input');
let usernameRequired = false;                 // в поле показана просьба ввести username
if (usernameInput) usernameInput.value = myUsername;

function setText(id, text) {
    const el = document.getElementById(id);
    if (el) el.textContent = text;
}

// =============================================================================
// Переключение экранов
// =============================================================================
function showScreen(id) {
    document.querySelectorAll('.screen').forEach(s => s.classList.remove('active'));
    const el = document.getElementById(id);
    if (el) el.classList.add('active');
    // как on_enter у экранов Kivy: срабатывает при каждом входе, в том числе при возврате со списка участников
    if (id === 'screen-queue') onEnterQueueScreen();
    else if (id === 'screen-admin') onEnterAdminScreen();
}

const MERCH_URL = 'https://t.me/hoyoverse_events_russia/1650';

function ensureMerchLink() {
    // Кнопка «Открыть фотографии мерча» из окна информации Python-версии; если в разметке её нет — добавляем.
    try {
        if (!modalInfo || modalInfo.querySelector('#btn-merch, a[href*="hoyoverse_events_russia"]')) return;
        const a = document.createElement('a');
        a.id = 'btn-merch';
        a.className = 'action-button';
        a.href = MERCH_URL;
        a.target = '_blank';
        a.rel = 'noopener noreferrer';
        a.textContent = I18N.ru.merch;
        a.style.display = 'block';
        a.style.textAlign = 'center';
        a.style.textDecoration = 'none';
        const closeBtn = document.getElementById('btn-close-modal');
        if (closeBtn && closeBtn.parentNode) closeBtn.parentNode.insertBefore(a, closeBtn);
        else modalInfo.appendChild(a);
        applyStaticTexts();
    } catch (e) { /* необязательная вставка */ }
}

function showInfoModal() {
    ensureMerchLink();
    if (modalInfo) modalInfo.classList.add('active');
}

// =============================================================================
// Экраны: отказ от ответственности / выбор события / выбор города
// =============================================================================
function acceptDisclaimer() {
    log.info('Принят дисклеймер');
    lsSet('disclaimer_accepted', '1');
    showScreen('screen-event');
}

// Кнопка первого ивента есть в разметке, остальные добавляются из списка EVENTS
const eventButtonId = ev => (ev === EVENT ? 'btn-event-vkusno' : 'btn-event-' + ev.id);

function renderEventList() {
    const first = document.getElementById('btn-event-vkusno');
    if (!first || !first.parentNode) return;
    for (const ev of EVENTS.slice(1)) {
        if (document.getElementById(eventButtonId(ev))) continue;
        const b = document.createElement('button');
        b.id = eventButtonId(ev);
        b.type = 'button';
        b.className = 'event-button';
        b.textContent = ev.name;                 // по-русски, как в разметке; перевод ставит applyStaticTexts
        first.parentNode.appendChild(b);
    }
}

function selectEvent(ev) {
    // как в Python: выбранный ивент подсвечен (по умолчанию — первый)
    for (const other of EVENTS) {
        const b = document.getElementById(eventButtonId(other));
        if (!b) continue;
        if (other === ev) b.classList.add('selected');
        else b.classList.remove('selected');
    }
    app.selectedEvent = ev;
    log.info('Выбрано событие: %s', ev.name);
}

function onNextAfterUsername() {
    const raw = (usernameInput.value || '').trim();
    if (raw === ADMIN_PASSWORD) {
        log.info('ВХОД АДМИНИСТРАТОРА');
        app.isAdmin = true;
        app.logic.isAdmin = true;
        app.selectedEvent = app.selectedEvent || EVENT;
        showScreen('screen-city');
        return;
    }
    const first = raw ? raw.split(/\r?\n/)[0].trim() : '';
    if (!first) {
        usernameRequired = true;
        usernameInput.placeholder = t('username_required');
        return;
    }
    const username = first.startsWith('@') ? first : '@' + first;
    app.isAdmin = false;
    app.logic.isAdmin = false;
    app.selectedEvent = app.selectedEvent || EVENT;
    app.username = username;
    myUsername = username;
    lsSet('username', username);
    log.info('Пользователь: %s / %s', username, app.selectedEvent.name);
    showScreen('screen-city');
}

function selectCity(city) {
    log.info('Выбран город: %s', city);
    app.selectedCity = city;
    showScreen(app.isAdmin ? 'screen-admin' : 'screen-queue');
}

// =============================================================================
// Экран очереди (аналог QueueScreen)
// =============================================================================
function onEnterQueueScreen() {
    const eid = app.selectedEvent.id, city = app.selectedCity;
    setText('queue-event-name', eventTitle(app.selectedEvent));
    if (queueScreenEventId !== eid || queueScreenCity !== city) {
        log.info('QueueScreen on_enter: %s/%s', eid, city);
        queueScreenEventId = eid;
        queueScreenCity = city;
        app.logic.setIdentity(app.username, city, eid);
        app.logic.clearForEvent();
        app.mqtt._resubscribe();
    }
    isJoining = false;
    updateQueueUI();
}

function updateJoinButtonState() {
    const btnJoin = document.getElementById('btn-join');
    if (!btnJoin) return;
    const logic = app.logic;
    const now = Math.floor(Date.now() / 1000);
    const start = Math.floor(app.selectedEvent.startTime / 1000);
    const status = logic.getMyStatus();
    if (logic.controlPause) {
        btnJoin.disabled = true;
        btnJoin.textContent = t('queue_paused');
        return;
    }
    if (now < start && !logic.controlOpenEarly) {
        btnJoin.disabled = true;
        btnJoin.textContent = t('opens_in', { t: formatRemaining(start - now) });
        return;
    }
    const cd = getCooldownRemaining();
    if (cd > 0) {
        btnJoin.disabled = true;
        btnJoin.textContent = waitText(cd);
        return;
    }
    if (status === 'received') {
        btnJoin.disabled = false;
        btnJoin.textContent = t('join_again');
    } else if (status === 'waiting' || status === 'afk') {
        btnJoin.disabled = true;
        btnJoin.textContent = status === 'waiting' ? t('in_queue') : t('inactive_btn');
    } else {
        btnJoin.disabled = false;
        btnJoin.textContent = t('join');
    }
}

function waitText(cd) {
    return t('wait_cd', { m: Math.floor(cd / 60), s: String(cd % 60).padStart(2, '0') });
}

function topicFor(kind) {
    return `event/${app.selectedEvent.id}/${app.selectedCity}/${kind}`;
}

function joinQueue() {
    const logic = app.logic;
    const btnJoin = document.getElementById('btn-join');
    if (isJoining) return;
    if (joinCheckTimer) { clearTimeout(joinCheckTimer); joinCheckTimer = null; }
    if (logic.controlPause) return;
    if (logic.hasDuplicateClientId()) {
        btnJoin.textContent = t('already_in');
        btnJoin.disabled = true;
        return;
    }
    if (logic.hasDuplicateUsername(app.username)) {
        btnJoin.textContent = t('dup_username');
        btnJoin.disabled = true;
        return;
    }
    const cd = getCooldownRemaining();
    if (cd > 0) {
        btnJoin.disabled = true;
        btnJoin.textContent = waitText(cd);
        return;
    }
    isJoining = true;
    btnJoin.disabled = true;
    btnJoin.textContent = t('joining');
    if (logic.coordinatorActive && !logic.isAdmin) logic.isSyncing = true;
    const msg = logic.addJoinEvent(app.username);
    if (!logic.coordinatorActive) {
        logic.addOrUpdateParticipant({
            client_id: msg.client_id, username: msg.username,
            status: 'waiting', ts: msg.ts, nonce: msg.nonce,
        });
        logic.applyAfkRule();
    }
    app.mqtt.publish(topicFor('join'), jdumps(msg), 1);
    // При координаторе номер приходит со снапшотом: пакет закрывается через ~1.5 с после своей секунды
    // и снапшоты идут не чаще раза в 1.5–6 с, поэтому ждём дольше прежних 10 с
    const waitMs = logic.coordinatorActive ? 25000 : 10000;
    joinCheckTimer = setTimeout(checkJoin, waitMs);
    updateQueueUI();
}

function checkJoin() {
    joinCheckTimer = null;
    const logic = app.logic;
    if (logic.getMyStatus() !== null) {
        log.info('JOIN подтверждён');
        isJoining = false;
        logic.isSyncing = false;
        const btnJoin = document.getElementById('btn-join');
        if (btnJoin) { btnJoin.textContent = t('in_queue'); btnJoin.disabled = true; }
    } else {
        log.warn('JOIN fallback: нет ответа');
        const msg = logic.addJoinEvent(app.username);
        logic.addOrUpdateParticipant({
            client_id: msg.client_id, username: msg.username,
            status: 'waiting', ts: msg.ts, nonce: msg.nonce,
        });
        logic.applyAfkRule();
        // Шлём заявку ещё раз: если админ её уже видел, он отбросит дубль.
        app.mqtt.publish(topicFor('join'), jdumps(msg), 1);
        isJoining = false;
        logic.isSyncing = false;
        updateQueueUI();
    }
}

function onReceived() {
    const logic = app.logic;
    const st = logic.getMyStatus();
    if (st === 'waiting' || st === 'afk') {
        logic.applyAction(logic.myClientId, 'received');
        logic.applyAfkRule();
        updateQueueUI();
        app.mqtt.publish(topicFor('action'), jdumps(logic.addActionEvent('received')), 1);
        setCooldown(300);
        setRepeatFlag();
        updateJoinButtonState();
    }
}

function onHere() {
    const logic = app.logic;
    if (logic.getMyStatus() === 'afk') {
        logic.applyAction(logic.myClientId, 'here');
        updateQueueUI();
        app.mqtt.publish(topicFor('action'), jdumps(logic.addActionEvent('here')), 1);
    }
}

function onLeaveQueue() {
    const logic = app.logic;
    isJoining = false;
    logic.isSyncing = false;
    if (logic.getMyStatus() !== null) {
        if (joinCheckTimer) { clearTimeout(joinCheckTimer); joinCheckTimer = null; }
        logic.removeParticipant(logic.myClientId);
        updateQueueUI();
        app.mqtt.publish(topicFor('action'), jdumps(logic.addActionEvent('leave')), 1);
        if (!logic.coordinatorActive) app.mqtt.requestSnapshot();
    }
    updateJoinButtonState();
}

function updateQueueUI() {
    try {
        if (!screenQueue || !screenQueue.classList.contains('active')) return;
        const elTimer = document.getElementById('queue-timer');
        const elStatus = document.getElementById('queue-status');
        const elPos = document.getElementById('queue-position');
        const btnJoin = document.getElementById('btn-join');
        const btnRecv = document.getElementById('btn-received');
        const btnHere = document.getElementById('btn-here');
        const btnLeave = document.getElementById('btn-leave');
        if (!app.selectedEvent || !elStatus || !btnJoin) return;
        const logic = app.logic;

        if (logic.isSyncing) {
            elStatus.textContent = t('syncing');
            elPos.textContent = '';
            btnRecv.disabled = true;
            btnHere.disabled = true;
            btnLeave.disabled = true;
            btnJoin.disabled = true;
            btnJoin.textContent = t('joining');
            return;
        }
        const now = Math.floor(Date.now() / 1000);
        const start = Math.floor(app.selectedEvent.startTime / 1000);
        elTimer.textContent = (now < start && !logic.controlOpenEarly)
            ? t('timer_before', { t: formatRemaining(start - now) })
            : t('timer_open');

        const status = logic.getMyStatus();
        if (status) {
            let word = statusWord(status);
            if (status === 'waiting' && isRepeatFlagSet()) word = t('st_repeat');
            elStatus.textContent = t('your_status', { status: word });
            const pos = logic.getMyPosition();
            elPos.textContent = pos ? (isJoining ? t('syncing') : t('your_number', { pos: `#${pos}` })) : '';
            if (status === 'waiting') {
                btnRecv.disabled = false; btnHere.disabled = true; btnLeave.disabled = false;
                btnJoin.disabled = true; btnJoin.textContent = t('in_queue');
            } else if (status === 'afk') {
                btnRecv.disabled = false; btnHere.disabled = false; btnLeave.disabled = false;
                btnJoin.disabled = true; btnJoin.textContent = t('inactive_btn');
            } else if (status === 'received') {
                btnRecv.disabled = true; btnHere.disabled = true; btnLeave.disabled = true;
                btnJoin.disabled = false; btnJoin.textContent = t('join_again');
            }
        } else if (isJoining) {
            // Заявка уже ушла, номера ещё нет: показываем ожидание, а не «Вы не в очереди»
            elStatus.textContent = t('your_status', { status: t('st_waiting') });
            elPos.textContent = t('syncing');
            btnRecv.disabled = true; btnHere.disabled = true; btnLeave.disabled = true;
            btnJoin.disabled = true; btnJoin.textContent = t('joining');
        } else {
            elStatus.textContent = t('not_in_queue');
            elPos.textContent = '';
            btnRecv.disabled = true; btnHere.disabled = true; btnLeave.disabled = true;
            btnJoin.disabled = (now < start && !logic.controlOpenEarly);
            if (btnJoin.disabled) {
                btnJoin.textContent = t('opens_in', { t: formatRemaining(start - now) });
            } else {
                const cd = getCooldownRemaining();
                if (cd > 0) {
                    btnJoin.disabled = true;
                    btnJoin.textContent = waitText(cd);
                } else {
                    btnJoin.disabled = false;
                    btnJoin.textContent = t('join');
                }
            }
        }
        if (!isJoining) updateJoinButtonState();
    } catch (e) {
        log.error('QueueScreen.update_ui:', e);
    }
}

// =============================================================================
// Экран админа (аналог AdminScreen)
// =============================================================================
function onEnterAdminScreen() {
    const logic = app.logic;
    const eid = app.selectedEvent.id, city = app.selectedCity;
    setText('admin-event-name', eventTitle(app.selectedEvent));
    // Идентификация, подписки, очистка старого retained-HB и первый снапшот — только при первом входе.
    // Иначе при каждом возврате со списка участников были бы лишние публикации и «моргание»
    // координатора (active=false → active=true) у всех пользователей.
    if (logic.currentEventId !== eid || logic.myCity !== city) {
        try {
            logic.saveAdminState();           // очередь прежнего ивента/города (если была)
            logic.setIdentity('ADMIN_COORDINATOR', city, eid);
            logic.clearForEvent();            // из неё ничего не переносится
            logic.loadAdminState();           // у каждого ивента и города своя сохранённая очередь
            // Постоянная сессия включается уже после выбора города: накопленные брокером заявки приходят,
            // когда админ знает, к какой очереди они относятся.
            app.mqtt.usePersistentSession();
            app.mqtt._resubscribe();
            const topicHb = `event/${eid}/${city}/coordinator/status`;
            // Очистить унаследованный retained HB от старых сессий и сразу объявить себя живым
            // (retain=true — чтобы вновь пришедшие узнали о координаторе без ожидания).
            app.mqtt.publish(topicHb, jdumps({ active: false, ts: Date.now() / 1000 }), 1, true);
            app.mqtt.publish(topicHb, jdumps({ active: true, ts: Date.now() / 1000 }), 1, true);
            // Опубликовать текущий снапшот (даже пустой), чтобы перезаписать stale retained
            app.mqtt.requestSnapshot();
        } catch (e) {
            log.error('Не удалось отправить стартовые heartbeat/snapshot:', e);
        }
    }
    // Экран админа не должен гаснуть, иначе браузер замедлит страницу
    acquireWakeLock();
    // Heartbeat, разбор заявок и раздача номеров — в фоновом тикере, не зависят от таймеров страницы
    app.coordinator.start();
    updateAdminUI();
}

function updateAdminUI() {
    const event = app.selectedEvent || EVENT;
    setText('admin-event-name', eventTitle(event));
    const logic = app.logic;
    const left = Math.floor(event.startTime / 1000) - Math.floor(Date.now() / 1000);
    const waiting = left > 0 && !logic.controlOpenEarly;            // ещё не начался и досрочно не открыт
    let key = waiting ? 'admin_status_closed' : 'admin_status_open';
    if (logic.controlOpenEarly) key = 'admin_status_early';
    if (logic.controlPause) key = 'admin_status_pause';
    setText('admin-queue-status', t(key));
    const timer = document.getElementById('admin-timer');           // тот же отсчёт, что видят участники
    if (timer) {
        timer.textContent = waiting ? t('timer_before', { t: formatRemaining(left) }) : '';
        timer.style.display = waiting ? '' : 'none';
    }
}

function publishControl(action) {
    const logic = app.logic;
    // Сообщение несёт ПОЛНОЕ состояние (pause/open_early), а «action» оставлен для старых клиентов.
    // Retained-копия на брокере всегда актуальна: раньше после «досрочно → пауза → возобновить»
    // новичок получал лишь «resume_queue» и никогда не узнавал, что очередь открыта досрочно.
    const state = { action: action, pause: logic.controlPause, open_early: logic.controlOpenEarly };
    app.mqtt.publish(topicFor('control'), jdumps(state), 1, true);
}

function openEarly() {
    if (app.logic.controlOpenEarly) return;
    log.info('ADMIN: open_early');
    app.logic.controlOpenEarly = true;
    publishControl('open_queue_early');
    updateAdminUI();
}

function pauseQueue() {
    if (app.logic.controlPause) return;
    log.info('ADMIN: pause');
    app.logic.controlPause = true;
    publishControl('pause_queue');
    updateAdminUI();
}

function resumeQueue() {
    if (!app.logic.controlPause) return;
    log.info('ADMIN: resume');
    app.logic.controlPause = false;
    publishControl('resume_queue');
    updateAdminUI();
}

// =============================================================================
// Список участников
// =============================================================================
const STATUS_COLOR = { waiting: '#66FF66', received: '#AAAAAA', afk: '#FF6666' };

function openTelegram(username) {
    let u = String(username);
    if (u.startsWith('@')) u = u.slice(1);
    openTelegramLink(u);        // на Android сразу в приложение Telegram, иначе в новой вкладке, как раньше
}

function showParticipants() {
    const list = document.getElementById('participants-list');
    if (!list) return;
    list.innerHTML = '';
    app.logic.getSortedParticipants().forEach((p, i) => {
        const btn = document.createElement('button');
        btn.className = 'participant-button';
        // username задаёт любой желающий — только textContent, никакого innerHTML
        btn.textContent = `${i + 1}. ${p.username} `;
        const st = document.createElement('span');
        st.textContent = `(${statusWord(p.status)})`;
        st.style.color = STATUS_COLOR[p.status] || '#FFFFFF';
        btn.appendChild(st);
        btn.addEventListener('click', () => openTelegram(p.username));
        list.appendChild(btn);
    });
    showScreen('screen-participants');
}

// =============================================================================
// Обработчики кнопок
// =============================================================================
function onClick(id, handler) {
    const el = document.getElementById(id);
    if (el) el.addEventListener('click', handler);
}

onClick('btn-accept-disclaimer', acceptDisclaimer);
renderEventList();
for (const ev of EVENTS) onClick(eventButtonId(ev), () => selectEvent(ev));
onClick('btn-next', onNextAfterUsername);
onClick('btn-city-msk', () => selectCity('msk'));
onClick('btn-city-spb', () => selectCity('spb'));
onClick('btn-info', showInfoModal);
onClick('btn-close-modal', () => { if (modalInfo) modalInfo.classList.remove('active'); });

onClick('btn-join', joinQueue);
onClick('btn-received', onReceived);
onClick('btn-here', onHere);
onClick('btn-leave', onLeaveQueue);
onClick('btn-participants', showParticipants);
onClick('btn-back', () => showScreen(app.isAdmin ? 'screen-admin' : 'screen-queue'));
onClick('btn-update-list', showParticipants);

onClick('btn-open-early', openEarly);
onClick('btn-pause', pauseQueue);
onClick('btn-resume', resumeQueue);
onClick('btn-admin-participants', showParticipants);

// Окно информации
const infoText =
`Объявлены оффлайн-дни коллаборации Genshin Impact и «Вкусно и Точка» в Москве и Санкт-Петербурге!
Москва: 25 августа 12:00-18:00 ул. Азовская, д. 36
26 августа с 12:00-18:00 ул. Азовская, д. 36 и ул. Складочная 1стр 31 26го (2 точки)
Санкт-Петербург: 25 и 26 августа с 12:00-18:00 пл. Стачек, д. 9, стр. 1
Косплееры будут присутствовать на точках с 12:00 до 18:00`;
const modalInfoText = document.getElementById('modal-info-text');
if (modalInfoText) modalInfoText.textContent = infoText;

// =============================================================================
// Переключение языка: экран первого запуска, квадраты на экране ввода username, надписи страницы
// =============================================================================
// Надписи, которые лежат на странице готовыми: [где, ключ перевода]
const STATIC_TEXTS = [
    ['#screen-disclaimer h1', 'disclaimer_title'],
    ['#screen-disclaimer .disclaimer-text', 'disclaimer_text'],
    ['#btn-accept-disclaimer', 'disclaimer_accept'],
    ['#screen-event h1', 'choose_event'],
    ...EVENTS.map(ev => ['#' + eventButtonId(ev), 'event_name.' + ev.id]),
    ['#btn-next', 'next'],
    ['#btn-info', 'info_btn'],
    ['#modal-info h2', 'info_title'],
    ['#modal-info-text', 'info_text'],
    ['#modal-info a[href*="hoyoverse_events_russia"]', 'merch'],
    ['#btn-close-modal', 'close'],
    ['#screen-city h1', 'choose_city'],
    ['#btn-city-msk', 'city_msk'],
    ['#btn-city-spb', 'city_spb'],
    ['#btn-received', 'received_btn'],
    ['#btn-here', 'here_btn'],
    ['#btn-leave', 'leave_btn'],
    ['#btn-participants', 'participants_btn'],
    ['#queue-note', 'queue_note'],
    ['#screen-participants h1', 'participants_title'],
    ['#btn-back', 'back'],
    ['#btn-update-list', 'refresh'],
    ['#btn-open-early', 'admin_open_early'],
    ['#btn-pause', 'admin_pause'],
    ['#btn-resume', 'admin_resume'],
    ['#btn-admin-participants', 'admin_participants'],
    ['#admin-hint', 'admin_hint'],
    ['#app-footer-link', 'footer'],
];
const originalHtml = new Map();                  // элемент → его русское содержимое со страницы
const originalTitle = document.title;
const usernameHintRu = usernameInput ? usernameInput.placeholder : '';

function setLines(el, text) {                    // переводы строк — как <br> в разметке
    el.textContent = '';
    text.split('\n').forEach((line, i) => {
        if (i) el.appendChild(document.createElement('br'));
        el.appendChild(document.createTextNode(line));
    });
}

function applyStaticTexts() {
    STATIC_TEXTS.forEach(([selector, key]) => {
        const el = document.querySelector(selector);
        if (!el) return;
        if (!originalHtml.has(el)) originalHtml.set(el, el.innerHTML);
        if (currentLang === 'ru') el.innerHTML = originalHtml.get(el);
        else setLines(el, (key === 'queue_note' ? '\n' : '') + t(key));      // пустая строка над подписью, как в RU
    });
}

function updateUsernameHint() {
    if (!usernameInput) return;
    if (usernameRequired) usernameInput.placeholder = t('username_required');
    else usernameInput.placeholder = (currentLang === 'ru' && usernameHintRu) ? usernameHintRu : t('username_hint');
}

function updateBannerTexts() {
    setText('update-banner-text', t('banner_new'));
    setText('update-banner-apply', t('banner_update'));
    setText('update-banner-later', t('banner_later'));
}

function markLanguageSquares() {                 // нажатым выглядит квадрат выбранного языка (на экране username)
    LANGS.forEach(code => {
        const b = document.getElementById('lang-main-' + code);
        if (!b) return;
        if (code === currentLang) b.classList.add('selected'); else b.classList.remove('selected');
        b.setAttribute('aria-pressed', code === currentLang ? 'true' : 'false');
    });
}

function applyLanguage() {
    if (document.documentElement) document.documentElement.lang = LANG_HTML[currentLang];
    document.title = (currentLang === 'ru' && originalTitle) ? originalTitle : t('app_title');
    applyStaticTexts();
    updateUsernameHint();
    updateBannerTexts();
    markLanguageSquares();
    app.uiDirty = true;                          // таймер, статус и номер перерисуются на ближайшем тике
}

function pickLanguage(code, firstRun) {
    currentLang = code;
    lsSet('lang', code);
    applyLanguage();
    if (firstRun) showScreen('screen-disclaimer');
}

function makeLanguageSquares(prefix, firstRun) {
    const row = document.createElement('div');
    row.id = prefix;
    row.className = 'lang-switch';
    LANG_BUTTONS.forEach(([code, label]) => {
        const b = document.createElement('button');
        b.id = prefix + '-' + code;
        b.type = 'button';
        b.className = 'lang-square';
        b.textContent = label;
        b.addEventListener('click', () => pickLanguage(code, firstRun));
        row.appendChild(b);
    });
    return row;
}

function installLanguageControls() {
    if (document.getElementById('screen-language')) return;
    const style = document.createElement('style');
    style.id = 'lang-style';
    style.textContent = [
        '.lang-switch{display:flex;justify-content:center;gap:12px}',
        '.lang-square{width:52px;height:52px;flex:none;padding:0;border:0;border-radius:12px;cursor:pointer;' +
            'font:bold 1.05rem Arial,Helvetica,sans-serif;color:#fff;background:#3a3a3a;' +
            'box-shadow:0 3px 0 rgba(0,0,0,.6)}',
        // выбранный — бледно-серый и «вдавленный»
        '.lang-square.selected{background:#c8c8c8;color:#1a1a1a;box-shadow:inset 0 3px 6px rgba(0,0,0,.45);' +
            'transform:translateY(2px)}',
        '#screen-language .lang-switch{gap:16px}',
        '#screen-language .lang-square{width:min(25vw,96px);height:min(25vw,96px);border-radius:18px;font-size:1.7rem}',
    ].join('\n');
    (document.head || document.body).appendChild(style);

    // Экран первого запуска: только три квадрата
    const first = document.createElement('div');
    first.id = 'screen-language';
    first.className = 'screen';
    first.appendChild(makeLanguageSquares('lang-first', true));
    document.body.appendChild(first);

    // Экран ввода username: между кнопкой подробностей и ссылкой внизу
    const eventScreen = document.getElementById('screen-event');
    const info = document.getElementById('btn-info');
    const row = makeLanguageSquares('lang-main', false);
    if (info && info.parentNode) info.parentNode.insertBefore(row, info.nextSibling);
    else if (eventScreen) eventScreen.appendChild(row);
}

// =============================================================================
// Периодическое обновление интерфейса (аналог global_ui_tick и таймеров экранов Kivy)
// =============================================================================
let _uiTickCount = 0;
setInterval(() => {
    try {
        _uiTickCount += 1;
        const everySecond = (_uiTickCount % 4 === 0);
        if (everySecond && !app.isAdmin) app.logic.checkCoordinatorTimeout();
        if (app.uiDirty || everySecond) {
            app.uiDirty = false;
            if (app.isAdmin) updateAdminUI();
            else updateQueueUI();
        }
    } catch (e) {
        log.error('ui tick:', e);
    }
}, 250);

// =============================================================================
// Жизненный цикл страницы (аналог on_stop / on_pause / on_resume)
// =============================================================================
function onPageHide() {
    // Закрытие страницы админа: сохранить состояние и сразу сообщить, что координатора больше нет
    // (retained-heartbeat active=false), чтобы пользователи не ждали таймаут 25 с.
    const logic = app.logic;
    if (!(logic.isAdmin && app.selectedEvent && app.selectedCity)) return;
    try {
        app.coordinator.flush();
        const topic = `event/${app.selectedEvent.id}/${app.selectedCity}/coordinator/status`;
        app.mqtt.publishNow(topic, jdumps({ active: false, ts: Date.now() / 1000 }), 1, true);
    } catch (e) {
        log.error('pagehide:', e);
    }
}

function onPageRestored() {
    // Страница вернулась из «быстрого кеша» браузера (bfcache): снова объявляем себя координатором.
    const logic = app.logic;
    if (!(logic.isAdmin && app.selectedEvent && app.selectedCity)) return;
    const topic = `event/${app.selectedEvent.id}/${app.selectedCity}/coordinator/status`;
    app.mqtt.publish(topic, jdumps({ active: true, ts: Date.now() / 1000 }), 1, true);
    app.mqtt.requestSnapshot();
    acquireWakeLock();
}

window.addEventListener('pagehide', onPageHide);
window.addEventListener('beforeunload', onPageHide);
window.addEventListener('pageshow', (e) => { if (e && e.persisted) onPageRestored(); });
document.addEventListener('visibilitychange', () => {
    if (document.visibilityState === 'visible') {
        if (app.logic.isAdmin) acquireWakeLock();    // браузер снимает блокировку экрана, когда вкладка скрыта
        app.uiDirty = true;
    }
});

// =============================================================================
// Обновления приложения: service worker + плашка «Вышла новая версия»
// =============================================================================
const UPDATE_CHECK_EVERY_MS = 10 * 60 * 1000;   // как часто проверять, пока приложение открыто
const UPDATE_CHECK_MIN_GAP_MS = 60 * 1000;      // но не чаще раза в минуту (если часто сворачивают)

function showUpdateBanner() {
    // Админа посреди мероприятия не отвлекаем: новая версия подтянется при его следующем запуске
    if (app.isAdmin) return;
    if (document.getElementById('update-banner')) return;
    const bar = document.createElement('div');
    bar.id = 'update-banner';
    bar.setAttribute('role', 'status');
    // position:fixed — вёрстка не сдвигается, и нажатая кнопка не «уезжает» из-под пальца
    bar.style.cssText = 'position:fixed;left:0;right:0;top:0;z-index:60;box-sizing:border-box;' +
        'display:flex;flex-wrap:wrap;align-items:center;justify-content:center;gap:6px 10px;' +
        'padding:calc(6px + env(safe-area-inset-top,0px)) 10px 6px;background:#2a2a2a;color:#fff;' +
        'font:15px/1.3 sans-serif;text-align:center;border-bottom:2px solid #d92b2e';
    const msg = document.createElement('span');
    msg.id = 'update-banner-text';
    msg.textContent = t('banner_new');
    const btnStyle = 'border:0;border-radius:8px;padding:7px 12px;font:inherit;color:#fff;cursor:pointer;';
    const update = document.createElement('button');
    update.id = 'update-banner-apply';
    update.textContent = t('banner_update');
    update.style.cssText = btnStyle + 'background:#d92b2e;font-weight:bold';
    update.addEventListener('click', () => { window.location.reload(); });
    const later = document.createElement('button');
    later.id = 'update-banner-later';
    later.textContent = t('banner_later');
    later.style.cssText = btnStyle + 'background:#444';
    later.addEventListener('click', () => { bar.remove(); });
    bar.appendChild(msg);
    bar.appendChild(update);
    bar.appendChild(later);
    document.body.appendChild(bar);
}

if ('serviceWorker' in navigator) {
    let hadController = !!navigator.serviceWorker.controller;
    // Сменился воркер, управляющий страницей, — вышла новая версия. Самая первая установка — не обновление.
    navigator.serviceWorker.addEventListener('controllerchange', () => {
        if (!hadController) { hadController = true; return; }
        showUpdateBanner();
    });
    // Воркер сообщает, что index.html / style.css / app.js на сервере изменились
    navigator.serviceWorker.addEventListener('message', (e) => {
        if (e.data && e.data.type === 'UPDATE_AVAILABLE') showUpdateBanner();
    });

    window.addEventListener('load', () => {
        navigator.serviceWorker.register('service-worker.js', { updateViaCache: 'none' })
            .then((reg) => {
                console.log('SW registered');
                let lastCheck = Date.now();
                const checkForUpdates = () => {
                    lastCheck = Date.now();
                    reg.update().catch(() => {});                       // вышел новый service-worker.js?
                    const sw = navigator.serviceWorker.controller || reg.active;
                    if (sw) sw.postMessage({ type: 'CHECK_UPDATE' });   // изменились файлы приложения?
                };
                setInterval(checkForUpdates, UPDATE_CHECK_EVERY_MS);
                document.addEventListener('visibilitychange', () => {
                    if (document.visibilityState === 'visible' && Date.now() - lastCheck >= UPDATE_CHECK_MIN_GAP_MS) {
                        checkForUpdates();
                    }
                });
            })
            .catch(err => console.log('SW registration failed', err));
    });
}

// =============================================================================
// Инициализация
// =============================================================================

// Подключаемся к брокеру сразу — подписки добавятся при входе на экран очереди/админа
app.mqtt.start();

installLanguageControls();
applyLanguage();

// Экран выбора языка — только при самом первом запуске на устройстве. Кто уже принял отказ от
// ответственности (приложение обновилось), его не увидит: язык меняется на экране ввода username.
if (lsGet('disclaimer_accepted') === '1') {
    showScreen('screen-event');
} else {
    showScreen(savedLang === null ? 'screen-language' : 'screen-disclaimer');
}
updateQueueUI();
