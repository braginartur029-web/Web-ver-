// =============================================================================
// Конфигурация
// =============================================================================
const EVENT = {
    id: 'vkusno_i_tochka_genshin_2026',
    name: 'Вкусно и точка x Genshin Impact',
    cities: ['msk', 'spb'],
    startTime: new Date('2026-08-25T11:00:00+03:00').getTime() // мс
};

const ADMIN_PASSWORD = 'PodAranarami';

const MQTT_BROKER = 'wss://broker.emqx.io:8084/mqtt';
const MQTT_KEEPALIVE = 30;

const HEARTBEAT_INTERVAL = 5000;       // мс
const COORDINATOR_TIMEOUT = 25000;     // 5 пропущенных heartbeat
const HEARTBEAT_MAX_AGE = 60;          // сек, только для retained-heartbeat

const BATCH_SETTLE = 500;              // мс после конца секунды — ждём опоздавших
const SEEN_JOINS_MAX = 4000;

const SNAPSHOT_MIN_INTERVAL = 1500;
const SNAPSHOT_BYTES_PER_SEC = 20000;
const SNAPSHOT_MAX_INTERVAL = 6000;

const RESYNC_MIN_INTERVAL = 10000;
const STATE_SAVE_INTERVAL = 3000;
const COORD_TICK = 250;
const SNAPSHOT_TICK = 100;

// =============================================================================
// Утилиты
// =============================================================================
function cryptoRandomInt(max) {
    const a = new Uint32Array(1);
    crypto.getRandomValues(a);
    return a[0] % max;
}
function cryptoRandomNonce() {
    // 53-битное целое, безопасное для JS Number
    const a = new Uint32Array(2);
    crypto.getRandomValues(a);
    return a[0] * 0x200000 + (a[1] >>> 11);
}
function shuffleInPlace(arr) {
    for (let i = arr.length - 1; i > 0; i--) {
        const j = cryptoRandomInt(i + 1);
        [arr[i], arr[j]] = [arr[j], arr[i]];
    }
}
function generateUUID() {
    return 'xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx'.replace(/[xy]/g, c => {
        const r = (crypto.getRandomValues(new Uint8Array(1))[0] & 0x0f) >> (c === 'x' ? 0 : 2);
        return ((c === 'x' ? r : (r & 0x3 | 0x8)) & 0xf).toString(16);
    });
}
function formatRemaining(totalSeconds) {
    const h = Math.floor(totalSeconds / 3600);
    const m = Math.floor((totalSeconds % 3600) / 60);
    const s = totalSeconds % 60;
    return `${String(h).padStart(2,'0')}:${String(m).padStart(2,'0')}:${String(s).padStart(2,'0')}`;
}
function byteLength(str) {
    return new Blob([str]).size;
}

// =============================================================================
// Идентификация и локальное состояние
// =============================================================================
let myClientId = localStorage.getItem('client_id');
if (!myClientId) {
    myClientId = generateUUID();
    localStorage.setItem('client_id', myClientId);
}

let myUsername = localStorage.getItem('username') || '';
if (myUsername && !myUsername.startsWith('@')) myUsername = '@' + myUsername;

// --- cooldown / repeat flag (аналог queue_state.json) ---
function loadQueueState() {
    try { return JSON.parse(localStorage.getItem('queue_state')) || {}; } catch { return {}; }
}
function saveQueueState(st) { localStorage.setItem('queue_state', JSON.stringify(st)); }
function getCooldownRemaining() {
    const st = loadQueueState();
    return Math.max(0, Math.floor((st.cooldown_until || 0) - Date.now() / 1000));
}
function setCooldown(sec) {
    const st = loadQueueState();
    st.cooldown_until = Math.floor(Date.now() / 1000 + sec);
    saveQueueState(st);
}
function isRepeatFlagSet() { return !!loadQueueState().repeat_flag; }
function setRepeatFlag() {
    const st = loadQueueState();
    st.repeat_flag = true;
    saveQueueState(st);
}

// =============================================================================
// Состояние очереди (аналог QueueLogic)
// =============================================================================
let participants = new Map();          // client_id -> {client_id, username, status, ts, nonce}
let leftClients = new Set();
let snapshotVersion = 0;
let lastTs = 0;
let lastNonce = 0;
let lastChangeTime = 0;

let myEventId = null;
let myCity = null;
let inQueue = false;
let isSyncing = false;

// --- режим админа ---
let isAdmin = false;
let coordinatorActive = false;
let lastCoordinatorHeartbeat = 0;
let controlPause = false;
let controlOpenEarly = false;
let ticketCounter = 0;
let pendingAdminJoins = [];   // [{client_id, username, arrival_ts, second_bucket}]
let pendingAdminActions = []; // [{type, client_id}]
let seenJoins = new Map();    // key -> true (LRU)

// --- клиент: gap-detection по heartbeat ---
let gapHits = 0;
let lastResync = 0;

// =============================================================================
// Состояние MQTT
// =============================================================================
let mqttClient = null;
let mqttConnected = false;
let mqttConnectedAt = 0;
let lastIncomingTime = 0;
let subscribedTopics = [];
let _clientGen = 0;

// --- публикация снапшотов ---
let snapshotRequested = false;
let lastSnapshotTime = 0;
let lastSnapshotSize = 0;
let publishedVersion = 0;

// --- UI ---
let uiDirty = false;
let isJoining = false;
let joinCheckTimer = null;
let adminStateLoaded = false;
let stateDirty = false;
let lastStateSaved = 0;

// =============================================================================
// DOM
// =============================================================================
const screenDisclaimer    = document.getElementById('screen-disclaimer');
const screenEvent         = document.getElementById('screen-event');
const screenCity          = document.getElementById('screen-city');
const screenQueue         = document.getElementById('screen-queue');
const screenParticipants  = document.getElementById('screen-participants');
const modalInfo           = document.getElementById('modal-info');

function ensureAdminScreen() {
    if (!document.getElementById('screen-admin')) {
        const s = document.createElement('div');
        s.id = 'screen-admin';
        s.className = 'screen';
        s.innerHTML = `
            <div id="admin-event-name" class="queue-label"></div>
            <div id="admin-queue-status" class="queue-label"></div>
            <button id="btn-open-early" class="action-button">Открыть очередь досрочно</button>
            <button id="btn-pause" class="action-button">Пауза</button>
            <button id="btn-resume" class="action-button">Возобновить</button>
            <button id="btn-admin-participants" class="action-button">Список участников</button>
        `;
        document.body.appendChild(s);
    }
}
ensureAdminScreen();
const screenAdmin = document.getElementById('screen-admin');

const usernameInput = document.getElementById('username-input');
if (usernameInput) usernameInput.value = myUsername;

// =============================================================================
// Переключение экранов
// =============================================================================
function showScreen(id) {
    document.querySelectorAll('.screen').forEach(s => s.classList.remove('active'));
    const el = document.getElementById(id);
    if (el) el.classList.add('active');
}
function showInfoModal() { if (modalInfo) modalInfo.classList.add('active'); }

// =============================================================================
// Инициализация обработчиков
// =============================================================================
document.getElementById('btn-accept-disclaimer')?.addEventListener('click', acceptDisclaimer);
document.getElementById('btn-event-vkusno')?.addEventListener('click', () => selectEvent(EVENT));
document.getElementById('btn-next')?.addEventListener('click', onNextAfterUsername);
document.getElementById('btn-city-msk')?.addEventListener('click', () => selectCity('msk'));
document.getElementById('btn-city-spb')?.addEventListener('click', () => selectCity('spb'));
document.getElementById('btn-info')?.addEventListener('click', showInfoModal);
document.getElementById('btn-close-modal')?.addEventListener('click', () => modalInfo?.classList.remove('active'));

document.getElementById('btn-join')?.addEventListener('click', joinQueue);
document.getElementById('btn-received')?.addEventListener('click', () => sendAction('received'));
document.getElementById('btn-here')?.addEventListener('click', () => sendAction('here'));
document.getElementById('btn-leave')?.addEventListener('click', () => sendAction('leave'));
document.getElementById('btn-participants')?.addEventListener('click', showParticipants);
document.getElementById('btn-back')?.addEventListener('click', () => showScreen(isAdmin ? 'screen-admin' : 'screen-queue'));
document.getElementById('btn-update-list')?.addEventListener('click', showParticipants);

document.getElementById('btn-open-early')?.addEventListener('click', openEarly);
document.getElementById('btn-pause')?.addEventListener('click', pauseQueue);
document.getElementById('btn-resume')?.addEventListener('click', resumeQueue);
document.getElementById('btn-admin-participants')?.addEventListener('click', showParticipants);

// Модалка
const infoText =
`Объявлены оффлайн-дни коллаборации Genshin Impact и «Вкусно и Точка» в Москве и Санкт-Петербурге!
Москва: 25 августа 12:00-18:00 ул. Азовская, д. 36
26 августа с 12:00-18:00 ул. Азовская, д. 36 и ул. Складочная 1стр 31 26го (2 точки)
Санкт-Петербург: 25 и 26 августа с 12:00-18:00 пл. Стачек, д. 9, стр. 1
Косплееры будут присутствовать на точках с 12:00 до 18:00`;
const modalInfoText = document.getElementById('modal-info-text');
if (modalInfoText) modalInfoText.textContent = infoText;

// =============================================================================
// Экран: дисклеймер / выбор события / выбор города
// =============================================================================
function acceptDisclaimer() {
    localStorage.setItem('disclaimer_accepted', '1');
    showScreen('screen-event');
}
function selectEvent(ev) {
    // В Python список событий; у нас одно — оставляем как есть
    document.getElementById('btn-event-vkusno')?.classList.add('selected');
}
function onNextAfterUsername() {
    const raw = usernameInput.value.trim().split('\n')[0].trim();
    if (!raw) { alert('Обязательно введите username!'); return; }

    if (raw === ADMIN_PASSWORD) {
        isAdmin = true;
        showScreen('screen-city');
        return;
    }
    isAdmin = false;
    myUsername = raw.startsWith('@') ? raw : '@' + raw;
    localStorage.setItem('username', myUsername);
    showScreen('screen-city');
}

function selectCity(city) {
    // Только фиксируем выбор и переходим. Очистка/подключение — на on_enter соответствующего экрана.
    myCity = city;
    if (joinCheckTimer) { clearTimeout(joinCheckTimer); joinCheckTimer = null; }
    isJoining = false;
    isSyncing = false;

    if (isAdmin) {
        showScreen('screen-admin');
        enterAdminScreen();
    } else {
        showScreen('screen-queue');
        enterQueueScreen();
    }
}

// =============================================================================
// Очистка состояния для нового события/города (аналог clear_for_event)
// =============================================================================
function clearForEvent() {
    participants = new Map();
    leftClients.clear();
    snapshotVersion = 0;
    lastTs = 0;
    lastNonce = 0;
    lastChangeTime = Date.now();
    inQueue = false;
    isSyncing = false;
    coordinatorActive = false;
    controlPause = false;
    controlOpenEarly = false;
    ticketCounter = 0;
    pendingAdminJoins = [];
    pendingAdminActions = [];
    seenJoins.clear();
    lastCoordinatorHeartbeat = 0;
    gapHits = 0;
    lastResync = 0;
    publishedVersion = 0;
    snapshotRequested = false;
    lastSnapshotTime = 0;
    lastSnapshotSize = 0;
}

function enterQueueScreen() {
    const eid = EVENT.id;
    if (myEventId !== eid || myCity !== currentCityForScreen()) {
        // noop
    }
    myEventId = eid;
    // Для пользователя — чистое состояние
    if (myEventId !== eid || lastCityUsed !== myCity) {
        // do nothing extra
    }
    // Проще: если event/city сменились — очищаем
    if (enteredEventId !== eid || enteredCity !== myCity) {
        clearForEvent();
        enteredEventId = eid;
        enteredCity = myCity;
    }
    if (!mqttClient) connectMQTT();
    if (mqttConnected) subscribeTopics();
    updateQueueUI();
}

// Глобальные метки «на каком event/city уже инициализированы»
let enteredEventId = null;
let enteredCity = null;
let lastCityUsed = null;

function currentCityForScreen() { return myCity; }

// =============================================================================
// Экран админа (аналог AdminScreen.on_enter)
// =============================================================================
function enterAdminScreen() {
    loadAdminState();

    const eid = EVENT.id;
    const city = myCity;
    const firstSetup = (enteredEventId !== eid || enteredCity !== city);
    if (firstSetup) {
        enteredEventId = eid;
        enteredCity = city;
    }

    if (!mqttClient) connectMQTT();
    if (mqttConnected) subscribeTopics();

    if (firstSetup) {
        // Сброс унаследованного retained-HB и объявление себя живым
        if (mqttConnected) {
            const topicHb = `event/${eid}/${city}/coordinator/status`;
            mqttClient.publish(topicHb, JSON.stringify({ active: false, ts: Date.now() / 1000 }),
                { qos: 1, retain: true });
            mqttClient.publish(topicHb, JSON.stringify({ active: true, ts: Date.now() / 1000 }),
                { qos: 1, retain: true });
            snapshotRequested = true;
        }
    }

    startCoordinator();
    updateAdminUI();
}

// =============================================================================
// MQTT: подключение
// =============================================================================
function connectMQTT() {
    if (mqttClient) {
        try { mqttClient.end(true); } catch (e) {}
        mqttClient = null;
    }
    mqttConnected = false;
    _clientGen++;
    const gen = _clientGen;

    const options = {
        clientId: myClientId,           // стабильный ID — нужен для persistent-сессии
        clean: !isAdmin,                // админ — clean=false (QoS1 буферизуется при обрыве)
        keepalive: MQTT_KEEPALIVE,
        reconnectPeriod: 2000,
        connectTimeout: 30000,
        queueQoSZero: false,
    };

    mqttClient = mqtt.connect(MQTT_BROKER, options);

    mqttClient.on('connect', () => {
        if (gen !== _clientGen) return;
        mqttConnected = true;
        mqttConnectedAt = Date.now();
        lastIncomingTime = Date.now();
        console.log('[MQTT] connected');
        if (myEventId && myCity) subscribeTopics();
        if (isAdmin) snapshotRequested = true;
    });

    mqttClient.on('message', (topic, payload, packet) => {
        if (gen !== _clientGen) return;
        lastIncomingTime = Date.now();
        try {
            const msg = JSON.parse(payload.toString('utf-8'));
            handleMessage(topic, msg, !!(packet && packet.retain));
        } catch (e) {
            console.error('[MQTT] parse:', e);
        }
    });

    mqttClient.on('disconnect', () => { if (gen === _clientGen) mqttConnected = false; });
    mqttClient.on('close', () => { if (gen === _clientGen) mqttConnected = false; });
    mqttClient.on('error', (e) => { if (gen === _clientGen) console.error('[MQTT] err:', e.message || e); });
}

function subscribeTopics() {
    if (!myEventId || !myCity || !mqttConnected) return;
    const base = `event/${myEventId}/${myCity}`;
    const topics = isAdmin
        ? [
            { topic: `${base}/join`, qos: 1 },
            { topic: `${base}/action`, qos: 1 },
            { topic: `${base}/coordinator/status`, qos: 0 },
            { topic: `${base}/control`, qos: 1 },
        ]
        : [
            { topic: `${base}/join`, qos: 0 },
            { topic: `${base}/action`, qos: 0 },
            { topic: `${base}/snapshot`, qos: 0 },
            { topic: `${base}/coordinator/status`, qos: 0 },
            { topic: `${base}/control`, qos: 1 },
        ];

    const wanted = new Set(topics.map(t => t.topic));
    for (const old of subscribedTopics) {
        if (!wanted.has(old)) { try { mqttClient.unsubscribe(old); } catch (e) {} }
    }
    subscribedTopics = topics.map(t => t.topic);

    for (const t of topics) {
        mqttClient.subscribe(t.topic, { qos: t.qos });
    }
}

function resyncSnapshot() {
    if (!myEventId || !myCity || !mqttConnected) return;
    try {
        mqttClient.subscribe(`event/${myEventId}/${myCity}/snapshot`, { qos: 0 });
    } catch (e) {}
}

// =============================================================================
// MQTT: обработка входящих
// =============================================================================
function handleMessage(topic, payload, retained) {
    const parts = topic.split('/');
    if (parts.length < 4 || parts[0] !== 'event') return;
    const eventId = parts[1];
    const city = parts[2];
    const mtype = parts[3];
    if (eventId !== myEventId) return;

    if (mtype === 'join' && city === myCity) {
        if (payload.client_id && payload.username && payload.ts !== undefined && payload.nonce !== undefined) {
            if (isAdmin) {
                addPendingJoin(payload.client_id, payload.username, payload.nonce);
            } else if (!coordinatorActive) {
                const newP = {
                    client_id: payload.client_id,
                    username: payload.username,
                    status: 'waiting',
                    ts: payload.ts,
                    nonce: payload.nonce
                };
                if (addOrUpdateParticipant(newP)) {
                    applyAfkRule();
                    requestSnapshot();
                }
            }
        }
    } else if (mtype === 'action' && city === myCity) {
        if (payload.client_id && payload.type) {
            if (isAdmin) {
                pendingAdminActions.push({ type: payload.type, client_id: payload.client_id });
            } else if (!coordinatorActive) {
                if (applyAction(payload.client_id, payload.type)) {
                    applyAfkRule();
                    requestSnapshot();
                }
            }
        }
    } else if (mtype === 'snapshot' && city === myCity) {
        if (!isAdmin) {
            loadSnapshot(payload, coordinatorActive);
        }
    }

    if (topic.endsWith('/coordinator/status')) {
        if (city === myCity) {
            if (payload.active) {
                if (updateCoordinatorHeartbeat(payload.ts, retained)) {
                    if (!retained && !isAdmin) {
                        if (noteCoordinatorVersion(payload.v)) {
                            console.warn('[HB] version gap — resync');
                            resyncSnapshot();
                        }
                    }
                }
            } else {
                coordinatorActive = false;
            }
        }
    } else if (topic.endsWith('/control')) {
        if (city === myCity) {
            const action = payload.action;
            if ('pause' in payload || 'open_early' in payload) {
                if ('pause' in payload) controlPause = !!payload.pause;
                if ('open_early' in payload) controlOpenEarly = !!payload.open_early;
            } else if (action === 'pause_queue') {
                controlPause = true;
            } else if (action === 'resume_queue') {
                controlPause = false;
            } else if (action === 'open_queue_early') {
                controlOpenEarly = true;
            }
        }
    }

    uiDirty = true;
}

// =============================================================================
// Участники
// =============================================================================
function addOrUpdateParticipant(p) {
    const key = p.client_id;
    if (leftClients.has(key)) leftClients.delete(key);
    const existing = participants.get(key);
    if (existing) {
        if (p.ts > existing.ts || (p.ts === existing.ts && p.nonce > existing.nonce)) {
            Object.assign(existing, p);
            lastChangeTime = Date.now();
            return true;
        }
        return false;
    }
    participants.set(key, { ...p });
    lastChangeTime = Date.now();
    return true;
}

function removeParticipant(clientId) {
    leftClients.add(clientId);
    if (participants.has(clientId)) {
        participants.delete(clientId);
        lastChangeTime = Date.now();
        return true;
    }
    return false;
}

function applyAction(clientId, actionType) {
    if (actionType === 'leave') {
        leftClients.add(clientId);
        if (participants.has(clientId)) {
            participants.delete(clientId);
            lastChangeTime = Date.now();
            return true;
        }
        return false;
    }
    const p = participants.get(clientId);
    if (!p) return false;
    if (actionType === 'received') {
        p.status = 'received';
        lastChangeTime = Date.now();
    } else if (actionType === 'here') {
        if (p.status === 'afk') {
            p.status = 'waiting';
            lastChangeTime = Date.now();
        }
    } else {
        return false;
    }
    return true;
}

function sortedParticipantsArray() {
    return Array.from(participants.values())
        .sort((a, b) => (a.ts - b.ts) || (a.nonce - b.nonce));
}
function getActiveQueue() {
    return Array.from(participants.values())
        .filter(p => p.status === 'waiting')
        .sort((a, b) => (a.ts - b.ts) || (a.nonce - b.nonce));
}

function applyAfkRule() {
    const arr = sortedParticipantsArray();
    let received = 0;
    for (let i = arr.length - 1; i >= 0; i--) {
        const p = arr[i];
        if (p.status === 'received') {
            received++;
        } else if (p.status === 'waiting' && received >= 5) {
            p.status = 'afk';
            lastChangeTime = Date.now();
        }
    }
}

// =============================================================================
// Снапшоты
// =============================================================================
function loadSnapshot(snapshot, isFromCoordinator) {
    const incoming = snapshot.version || 0;
    if (!isFromCoordinator && incoming <= snapshotVersion) return;
    if (isFromCoordinator || incoming > snapshotVersion) snapshotVersion = incoming;

    const newMap = new Map();
    for (const p of (snapshot.queue || [])) {
        if (!leftClients.has(p.client_id)) newMap.set(p.client_id, { ...p });
    }
    participants = newMap;
    lastTs = snapshot.last_ts || 0;
    lastNonce = snapshot.last_nonce || 0;
    inQueue = participants.has(myClientId);
    isSyncing = false;
    lastChangeTime = Date.now();
    if (participants.has(myClientId)) isJoining = false;
    uiDirty = true;
}

function buildSnapshot() {
    snapshotVersion++;
    return {
        version: snapshotVersion,
        last_ts: lastTs,
        last_nonce: lastNonce,
        queue: Array.from(participants.values()).map(p => ({ ...p }))
    };
}

function requestSnapshot() { snapshotRequested = true; }

function snapshotIntervalMs() {
    const bySize = lastSnapshotSize / SNAPSHOT_BYTES_PER_SEC;
    return Math.min(SNAPSHOT_MAX_INTERVAL, Math.max(SNAPSHOT_MIN_INTERVAL, bySize * 1000));
}

function maybeSendSnapshot(now) {
    if (!snapshotRequested) return;
    if (!myEventId || !myCity) { snapshotRequested = false; return; }
    if (!mqttClient || !mqttConnected) return;
    if (now - lastSnapshotTime < snapshotIntervalMs()) return;

    const snap = buildSnapshot();
    const payload = JSON.stringify(snap);
    try {
        mqttClient.publish(
            `event/${myEventId}/${myCity}/snapshot`,
            payload,
            { qos: 0, retain: true }
        );
    } catch (e) {
        console.error('[snapshot] publish:', e);
        return;
    }
    snapshotRequested = false;
    lastSnapshotTime = now;
    lastSnapshotSize = byteLength(payload);
    publishedVersion = snap.version;
}

// =============================================================================
// Heartbeat / coordinator
// =============================================================================
function updateCoordinatorHeartbeat(msgTs, retained) {
    const now = Date.now() / 1000;
    if (retained && msgTs && Math.abs(now - msgTs) > HEARTBEAT_MAX_AGE) return false;
    coordinatorActive = true;
    lastCoordinatorHeartbeat = Date.now();
    return true;
}

function noteCoordinatorVersion(v) {
    if (!Number.isInteger(v) || v < 0) return false;
    if (v === snapshotVersion) { gapHits = 0; return false; }
    gapHits++;
    const now = Date.now();
    if (gapHits >= 2 && now - lastResync >= RESYNC_MIN_INTERVAL) {
        gapHits = 0;
        lastResync = now;
        return true;
    }
    return false;
}

function checkCoordinatorTimeout() {
    if (isAdmin) return;
    if (coordinatorActive && (Date.now() - lastCoordinatorHeartbeat > COORDINATOR_TIMEOUT)) {
        coordinatorActive = false;
    }
}

// =============================================================================
// Админ: сохранение состояния (аналог admin_state.json)
// =============================================================================
function saveAdminState() {
    if (!isAdmin) return;
    try {
        const data = {
            snapshot_version: snapshotVersion,
            ticket_counter: ticketCounter,
            participants: Array.from(participants.values()),
            last_ts: lastTs,
            last_nonce: lastNonce,
            pending_admin_actions: pendingAdminActions,
            pending_admin_joins: pendingAdminJoins,
        };
        localStorage.setItem('admin_state', JSON.stringify(data));
    } catch (e) { console.error('[state] save:', e); }
}

function loadAdminState(force = false) {
    if (adminStateLoaded && !force) return;
    adminStateLoaded = true;
    let raw;
    try { raw = localStorage.getItem('admin_state'); } catch { return; }
    if (!raw) return;
    try {
        const data = JSON.parse(raw);
        snapshotVersion = data.snapshot_version || 0;
        ticketCounter   = data.ticket_counter || 0;
        lastTs          = data.last_ts || 0;
        lastNonce       = data.last_nonce || 0;
        participants    = new Map();
        for (const p of (data.participants || [])) participants.set(p.client_id, p);
        pendingAdminActions = data.pending_admin_actions || [];
        pendingAdminJoins   = data.pending_admin_joins || [];
        inQueue = participants.has(myClientId);
    } catch (e) { console.error('[state] load:', e); }
}

// =============================================================================
// Админ: буферизация join'ов и пакетная выдача номеров
// =============================================================================
function addPendingJoin(clientId, username, joinNonce) {
    if (joinNonce !== undefined && joinNonce !== null) {
        const key = clientId + ':' + joinNonce;
        if (seenJoins.has(key)) return false;
        seenJoins.set(key, true);
        while (seenJoins.size > SEEN_JOINS_MAX) {
            const first = seenJoins.keys().next().value;
            seenJoins.delete(first);
        }
    }
    const cur = participants.get(clientId);
    if (cur && (cur.status === 'waiting' || cur.status === 'afk')) return false;
    for (const j of pendingAdminJoins) if (j.client_id === clientId) return false;

    const now = Date.now() / 1000;
    pendingAdminJoins.push({
        client_id: clientId,
        username: String(username).slice(0, 64),
        arrival_ts: now,
        second_bucket: Math.floor(now)
    });
    return true;
}

function processNextAdminBatch() {
    if (!isAdmin || pendingAdminJoins.length === 0) return false;
    const limit = Date.now() / 1000 - BATCH_SETTLE / 1000;

    const closedSet = new Set();
    for (const j of pendingAdminJoins) {
        if (j.second_bucket + 1 <= limit) closedSet.add(j.second_bucket);
    }
    if (closedSet.size === 0) return false;

    const closed = Array.from(closedSet).sort((a, b) => a - b);
    const groups = new Map();
    const rest = [];
    for (const sec of closed) groups.set(sec, []);
    for (const j of pendingAdminJoins) {
        if (groups.has(j.second_bucket)) groups.get(j.second_bucket).push(j);
        else rest.push(j);
    }
    pendingAdminJoins = rest;

    for (const sec of closed) {
        const group = groups.get(sec);
        shuffleInPlace(group);
        const ts = Math.max(sec, lastTs);
        for (const j of group) {
            const cid = j.client_id;
            ticketCounter++;
            participants.set(cid, {
                client_id: cid,
                username: j.username,
                status: 'waiting',
                ts: ts,
                nonce: ticketCounter,
            });
            leftClients.delete(cid);
        }
        lastTs = ts;
        lastNonce = ticketCounter;
    }
    applyAfkRule();
    lastChangeTime = Date.now();
    inQueue = participants.has(myClientId);
    return true;
}

function processAdminActions(limit = 500) {
    if (!isAdmin || pendingAdminActions.length === 0) return false;
    const batch = pendingAdminActions.slice(0, limit);
    pendingAdminActions = pendingAdminActions.slice(batch.length);
    for (const a of batch) {
        const atype = a.type || '';
        const cid = a.client_id;
        if (atype === 'leave') {
            pendingAdminJoins = pendingAdminJoins.filter(j => j.client_id !== cid);
            participants.delete(cid);
            leftClients.add(cid);
        } else if (participants.has(cid)) {
            applyAction(cid, atype);
        }
    }
    applyAfkRule();
    lastChangeTime = Date.now();
    inQueue = participants.has(myClientId);
    return true;
}

// =============================================================================
// Координатор (админ): тик, heartbeat, состояние
// =============================================================================
let coordinatorTimer = null;
let lastHeartbeatSent = 0;

function startCoordinator() {
    if (coordinatorTimer) return;
    coordinatorTimer = setInterval(coordinatorTick, COORD_TICK);
}

function coordinatorTick() {
    if (!isAdmin || !myEventId || !myCity) return;
    const now = Date.now();

    if (now - lastHeartbeatSent >= HEARTBEAT_INTERVAL) {
        lastHeartbeatSent = now;
        sendHeartbeat(now);
    }

    let changed = processAdminActions();
    if (processNextAdminBatch()) changed = true;
    if (changed) {
        stateDirty = true;
        requestSnapshot();
        uiDirty = true;
    }

    if (stateDirty && now - lastStateSaved >= STATE_SAVE_INTERVAL) {
        stateDirty = false;
        lastStateSaved = now;
        saveAdminState();
    }
}

function sendHeartbeat(nowMs) {
    if (!mqttClient || !mqttConnected) return;
    const topic = `event/${myEventId}/${myCity}/coordinator/status`;
    const hb = { active: true, ts: nowMs / 1000, v: publishedVersion };
    try {
        mqttClient.publish(topic, JSON.stringify(hb), { qos: 1, retain: false });
    } catch (e) {}
}

// =============================================================================
// Управление очередью (админ)
// =============================================================================
function publishControl(action) {
    if (!mqttClient || !mqttConnected || !myEventId || !myCity) return;
    const topic = `event/${myEventId}/${myCity}/control`;
    const state = {
        action: action,
        pause: controlPause,
        open_early: controlOpenEarly
    };
    mqttClient.publish(topic, JSON.stringify(state), { qos: 1, retain: true });
}
function openEarly() {
    if (controlOpenEarly) return;
    controlOpenEarly = true;
    publishControl('open_queue_early');
    updateAdminUI();
}
function pauseQueue() {
    if (controlPause) return;
    controlPause = true;
    publishControl('pause_queue');
    updateAdminUI();
}
function resumeQueue() {
    if (!controlPause) return;
    controlPause = false;
    publishControl('resume_queue');
    updateAdminUI();
}

// =============================================================================
// Join / actions (пользователь)
// =============================================================================
function hasDuplicateClientId() {
    const p = participants.get(myClientId);
    return !!(p && (p.status === 'waiting' || p.status === 'afk'));
}
function hasDuplicateUsername(u) {
    for (const p of participants.values()) {
        if (p.username === u && (p.status === 'waiting' || p.status === 'afk')) return true;
    }
    return false;
}

function joinQueue() {
    if (!mqttClient || !mqttConnected) return;
    if (controlPause) return;
    if (isJoining) return;

    if (hasDuplicateClientId()) { updateQueueUI(); return; }
    if (hasDuplicateUsername(myUsername)) { updateQueueUI(); return; }
    if (getCooldownRemaining() > 0) { updateQueueUI(); return; }

    isJoining = true;
    if (coordinatorActive && !isAdmin) isSyncing = true;

    // Повторный вход после "leave": убираем себя из tombstone
    leftClients.delete(myClientId);

    const joinMsg = {
        client_id: myClientId,
        username: myUsername,
        city: myCity,
        ts: Date.now() / 1000,
        nonce: cryptoRandomNonce()
    };

    try {
        mqttClient.publish(`event/${myEventId}/${myCity}/join`,
            JSON.stringify(joinMsg), { qos: 1 });
    } catch (e) {}

    // Если координатора нет — сразу добавляемся локально
    if (!coordinatorActive) {
        addOrUpdateParticipant({
            client_id: myClientId, username: myUsername,
            status: 'waiting', ts: joinMsg.ts, nonce: joinMsg.nonce
        });
        applyAfkRule();
        requestSnapshot();
    }

    const waitMs = coordinatorActive ? 25000 : 10000;
    if (joinCheckTimer) clearTimeout(joinCheckTimer);
    joinCheckTimer = setTimeout(checkJoinResult, waitMs);

    updateQueueUI();
}

function checkJoinResult() {
    joinCheckTimer = null;
    if (participants.has(myClientId)) {
        isJoining = false;
        isSyncing = false;
        updateQueueUI();
        return;
    }
    // Fallback: локально + повторная отправка
    const joinMsg = {
        client_id: myClientId,
        username: myUsername,
        city: myCity,
        ts: Date.now() / 1000,
        nonce: cryptoRandomNonce()
    };
    addOrUpdateParticipant({
        client_id: myClientId, username: myUsername,
        status: 'waiting', ts: joinMsg.ts, nonce: joinMsg.nonce
    });
    applyAfkRule();
    try {
        if (mqttClient && mqttConnected) {
            mqttClient.publish(`event/${myEventId}/${myCity}/join`,
                JSON.stringify(joinMsg), { qos: 1 });
        }
    } catch (e) {}
    isJoining = false;
    isSyncing = false;
    updateQueueUI();
}

function sendAction(actionType) {
    if (!mqttClient || !mqttConnected) return;
    const p = participants.get(myClientId);
    if (!p && actionType !== 'leave') return;

    if (actionType === 'received' && !(p && (p.status === 'waiting' || p.status === 'afk'))) return;
    if (actionType === 'here' && !(p && p.status === 'afk')) return;

    // Оптимистичное локальное применение
    if (actionType === 'received' || actionType === 'here') {
        if (applyAction(myClientId, actionType)) applyAfkRule();
    } else if (actionType === 'leave') {
        removeParticipant(myClientId);
        if (joinCheckTimer) { clearTimeout(joinCheckTimer); joinCheckTimer = null; }
        isJoining = false;
        isSyncing = false;
    }

    const actionMsg = {
        client_id: myClientId,
        type: actionType,
        ts: Date.now() / 1000,
        nonce: cryptoRandomNonce(),
        city: myCity
    };
    try {
        mqttClient.publish(`event/${myEventId}/${myCity}/action`,
            JSON.stringify(actionMsg), { qos: 1 });
    } catch (e) {}

    if (actionType === 'received') {
        setCooldown(300);
        setRepeatFlag();
    }

    if (!coordinatorActive) requestSnapshot();
    updateQueueUI();
}

// =============================================================================
// UI: пользователь
// =============================================================================
function updateQueueUI() {
    const elEvent   = document.getElementById('queue-event-name');
    const elTimer   = document.getElementById('queue-timer');
    const elStatus  = document.getElementById('queue-status');
    const elPos     = document.getElementById('queue-position');
    const btnJoin   = document.getElementById('btn-join');
    const btnRecv   = document.getElementById('btn-received');
    const btnHere   = document.getElementById('btn-here');
    const btnLeave  = document.getElementById('btn-leave');
    if (!elEvent || !btnJoin) return;

    const nowSec = Math.floor(Date.now() / 1000);
    const startSec = Math.floor(EVENT.startTime / 1000);
    const diff = Math.max(0, startSec - nowSec);

    elEvent.textContent = EVENT.name;
    elTimer.textContent = (nowSec < startSec && !controlOpenEarly)
        ? `До начала: ${formatRemaining(diff)}`
        : 'Очередь открыта';

    const p = participants.get(myClientId);
    const status = p ? p.status : null;
    const statusMap = { waiting: 'Ожидает', received: 'Получил', afk: 'Неактивен' };
    let statusText = 'Вы не в очереди';
    let positionText = '';

    if (isSyncing) {
        statusText = 'Синхронизация очереди...';
        elStatus.textContent = statusText;
        elPos.textContent = '';
        btnRecv.disabled = btnHere.disabled = btnLeave.disabled = btnJoin.disabled = true;
        btnJoin.textContent = 'Мы уже ставим вас в очередь...';
        return;
    }

    if (status) {
        statusText = (status === 'waiting' && isRepeatFlagSet())
            ? 'Ваш статус: Ожидает повторно'
            : `Ваш статус: ${statusMap[status] || status}`;
        const active = getActiveQueue();
        const pos = active.findIndex(x => x.client_id === myClientId);
        if (pos !== -1) {
            positionText = isJoining ? 'Синхронизация очереди...' : `Ваш номер: #${pos + 1}`;
        }
    } else if (isJoining) {
        statusText = 'Ваш статус: Ожидает';
        positionText = 'Синхронизация очереди...';
    }

    elStatus.textContent = statusText;
    elPos.textContent = positionText;

    btnJoin.disabled = false;
    btnRecv.disabled = btnHere.disabled = btnLeave.disabled = true;
    btnJoin.textContent = 'Встать в очередь';

    if (controlPause) {
        btnJoin.disabled = true; btnJoin.textContent = 'Очередь на паузе'; return;
    }
    if (isJoining) {
        btnJoin.disabled = true; btnJoin.textContent = 'Мы уже ставим вас в очередь...'; return;
    }
    if (nowSec < startSec && !controlOpenEarly) {
        btnJoin.disabled = true;
        btnJoin.textContent = `Очередь откроется через ${formatRemaining(diff)}`;
        return;
    }
    const cd = getCooldownRemaining();
    if (cd > 0) {
        btnJoin.disabled = true;
        btnJoin.textContent = `Подождите ${Math.floor(cd/60)}:${String(cd%60).padStart(2,'0')}`;
        return;
    }

    if (status === 'waiting') {
        btnJoin.disabled = true; btnJoin.textContent = 'Вы в очереди';
        btnRecv.disabled = false; btnLeave.disabled = false;
    } else if (status === 'afk') {
        btnJoin.disabled = true; btnJoin.textContent = 'Вы неактивны';
        btnRecv.disabled = false; btnHere.disabled = false; btnLeave.disabled = false;
    } else if (status === 'received') {
        btnJoin.disabled = false; btnJoin.textContent = 'Встать в очередь снова';
        btnRecv.disabled = btnHere.disabled = btnLeave.disabled = true;
    } else {
        btnJoin.disabled = false; btnJoin.textContent = 'Встать в очередь';
    }
}

function updateAdminUI() {
    const name  = document.getElementById('admin-event-name');
    const queue = document.getElementById('admin-queue-status');
    if (name)  name.textContent  = EVENT.name;
    if (queue) queue.textContent = controlPause
        ? 'Статус очереди: пауза'
        : (controlOpenEarly ? 'Статус очереди: открыта досрочно' : 'Статус очереди: открыта');
}

// =============================================================================
// Список участников
// =============================================================================
function showParticipants() {
    const list = document.getElementById('participants-list');
    if (!list) return;
    list.innerHTML = '';
    const sorted = sortedParticipantsArray();
    const statusMap = { waiting: 'Ожидает', received: 'Получил', afk: 'Неактивен' };
    sorted.forEach((p, i) => {
        const btn = document.createElement('button');
        btn.className = 'participant-button';
        btn.textContent = `${i + 1}. ${p.username} (${statusMap[p.status] || p.status})`;
        btn.addEventListener('click', () => {
            let u = p.username;
            if (u.startsWith('@')) u = u.slice(1);
            window.open(`https://t.me/${u}`, '_blank');
        });
        list.appendChild(btn);
    });
    showScreen('screen-participants');
}

// =============================================================================
// Тики
// =============================================================================
setInterval(() => {
    // Снапшот-пампа
    maybeSendSnapshot(Date.now());
}, SNAPSHOT_TICK);

setInterval(() => {
    // UI-обновление + проверка coordinator
    if (!isAdmin) checkCoordinatorTimeout();
    if (isAdmin) {
        // Админ использует свой поток через coordinatorTimer, UI просто обновляем
    }
    if (uiDirty) {
        uiDirty = false;
        if (isAdmin) updateAdminUI();
        else updateQueueUI();
    }
    if (!isAdmin) updateQueueUI();
}, 1000);

// =============================================================================
// Хук on_stop (аналог Python on_stop для админа)
// =============================================================================
window.addEventListener('beforeunload', () => {
    if (isAdmin && myEventId && myCity) {
        try {
            saveAdminState();
            if (mqttClient && mqttConnected) {
                const topic = `event/${myEventId}/${myCity}/coordinator/status`;
                mqttClient.publish(topic, JSON.stringify({ active: false, ts: Date.now() / 1000 }),
                    { qos: 1, retain: true });
            }
        } catch (e) {}
    }
});

// =============================================================================
// Инициализация
// =============================================================================
if ('serviceWorker' in navigator) {
    window.addEventListener('load', () => {
        navigator.serviceWorker.register('service-worker.js')
            .then(() => console.log('SW registered'))
            .catch(err => console.log('SW registration failed', err));
    });
}

if (localStorage.getItem('disclaimer_accepted') === '1') {
    showScreen('screen-event');
} else {
    showScreen('screen-disclaimer');
}

// Подключаем MQTT сразу — подписки будут добавлены при входе на экран
connectMQTT();

if (isAdmin) updateAdminUI(); else updateQueueUI();
