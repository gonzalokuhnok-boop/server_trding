// engine.js — Motor de Copy Trading (corre 24/7 en el servidor)
// Flujo: Lee Firestore → detecta trades nuevos en master → replica en slave

require('dotenv').config();
const CryptoJS         = require('crypto-js');
const { getDb, userPath } = require('./firebase');
const TradovateClient  = require('./brokers/tradovate');
const CTraderClient    = require('./brokers/ctrader');

const POLL_MS       = parseInt(process.env.POLL_INTERVAL_MS) || 3000;
const ENC_KEY       = process.env.ENCRYPTION_KEY || 'clave_insegura_cambiar';

// Cache en memoria: { [ruleId]: { positions: Map, lastCheck: Date } }
const ruleState = new Map();
// Cache de clientes de broker ya autenticados: { [accountId]: client }
const brokerClients = new Map();

// ── Helpers ────────────────────────────────────────────────────────────────

function decrypt(cipherText) {
    if (!cipherText) return '';
    try {
        const bytes = CryptoJS.AES.decrypt(cipherText, ENC_KEY);
        return bytes.toString(CryptoJS.enc.Utf8) || cipherText; // fallback: plain text
    } catch {
        return cipherText; // si no está encriptado, devolver tal cual
    }
}

function log(level, msg, extra = '') {
    const ts = new Date().toISOString();
    const prefix = { info: '📡', warn: '⚠️ ', error: '❌', ok: '✅' }[level] || '•';
    console.log(`[${ts}] ${prefix} ${msg}${extra ? ' — ' + extra : ''}`);
}

async function writeFirestore(path, data) {
    const db = getDb();
    await db.doc(path).set({ ...data, updated_at: Date.now() }, { merge: true });
}

async function addSyncLog(userId, event, detail, accountId = null) {
    const db    = getDb();
    const logId = `log_${Date.now()}_${Math.random().toString(36).slice(2, 7)}`;
    const base  = userPath(userId);
    await db.doc(`${base}/sync_log/${logId}`).set({
        id:         logId,
        account_id: accountId,
        event,
        detail,
        created_at: Date.now(),
    });
}

// ── Obtener cliente de broker autenticado ─────────────────────────────────
async function getBrokerClient(account) {
    const key     = `${account.id}_${account.platform}`;
    const existing = brokerClients.get(key);

    const apiKey    = decrypt(account.api_key);
    const apiSecret = decrypt(account.api_secret);

    if (account.platform.startsWith('tradovate')) {
        const env    = account.environment || 'demo';
        const client = existing || new TradovateClient(env);
        await client.ensureAuth(apiKey, apiSecret);
        brokerClients.set(key, client);
        return client;
    }

    if (account.platform === 'ctrader') {
        const client = existing || new CTraderClient();
        await client.ensureAuth(apiKey, apiSecret);
        brokerClients.set(key, client);
        return client;
    }

    throw new Error(`Plataforma no soportada: ${account.platform}`);
}

// ── Obtener posiciones abiertas por plataforma ────────────────────────────
async function getOpenPositions(client, account) {
    const accountId = account.account_id;

    if (account.platform.startsWith('tradovate')) {
        const positions = await client.getPositions(parseInt(accountId));
        // Normalizar a formato común
        return positions.map(p => ({
            id:         String(p.id),
            symbol:     p.contractId ? String(p.contractId) : 'UNKNOWN',
            action:     p.netPos > 0 ? 'buy' : 'sell',
            volume:     Math.abs(p.netPos),
            openPrice:  p.prevPrice || 0,
            _raw:       p,
        }));
    }

    if (account.platform === 'ctrader') {
        const positions = await client.getPositions(parseInt(accountId));
        return positions.map(p => ({
            id:         String(p.positionId),
            symbol:     String(p.symbolId),
            action:     p.tradeSide === 'BUY' ? 'buy' : 'sell',
            volume:     p.volume,
            openPrice:  p.price || 0,
            _raw:       p,
        }));
    }

    return [];
}

// ── Calcular volumen de la slave (aplicar multiplicador) ──────────────────
function calcSlaveVolume(masterVolume, multiplier, maxLotSize, platform) {
    let vol = masterVolume * multiplier;
    if (maxLotSize) vol = Math.min(vol, maxLotSize);

    // Tradovate trabaja en contratos enteros
    if (platform && platform.startsWith('tradovate')) {
        vol = Math.max(1, Math.round(vol));
    } else {
        // cTrader: unidades (100000 = 1 lote). Aseguramos mínimo de 1000
        vol = Math.max(1000, Math.round(vol));
    }
    return vol;
}

// ── Verificar si el símbolo está permitido por la regla ──────────────────
function isSymbolAllowed(symbol, rule) {
    const blocked  = Array.isArray(rule.blocked_symbols) ? rule.blocked_symbols : [];
    const allowed  = Array.isArray(rule.allowed_symbols)  ? rule.allowed_symbols  : null;

    if (blocked.includes(symbol)) return false;
    if (allowed && allowed.length > 0 && !allowed.includes(symbol)) return false;
    return true;
}

// ── Guardar trade copiado en trades_history ───────────────────────────────
async function saveTrade(userId, ruleId, masterAccId, slaveAccId, masterPos, slaveOrderResult, status, errorMsg = null) {
    const db     = getDb();
    const tradeId = `th_${Date.now()}_${masterPos.id}`;
    const base   = userPath(userId);

    await db.doc(`${base}/trades_history/${tradeId}`).set({
        id:                tradeId,
        copy_rule_id:      ruleId,
        master_account_id: masterAccId,
        slave_account_id:  slaveAccId,
        master_order_id:   masterPos.id,
        slave_order_id:    slaveOrderResult ? String(slaveOrderResult.id || slaveOrderResult.orderId || 'unknown') : null,
        symbol:            masterPos.symbol,
        action:            masterPos.action,
        volume_master:     masterPos.volume,
        volume_slave:      slaveOrderResult?.volume || null,
        open_price:        masterPos.openPrice,
        status,
        error_message:     errorMsg,
        created_at:        Date.now(),
        updated_at:        Date.now(),
    });
}

// ── Ciclo principal por regla ─────────────────────────────────────────────
async function processCopyRule(userId, rule, masterAccount, slaveAccount) {
    const ruleId = rule.id;

    // Verificar límite de pérdida diaria
    if (rule.max_daily_loss && rule.max_daily_loss > 0) {
        const db      = getDb();
        const base    = userPath(userId);
        const today   = new Date().toISOString().split('T')[0];
        const snap    = await db.collection(`${base}/trades_history`)
            .where('copy_rule_id', '==', ruleId)
            .get();

        let dailyPnl = 0;
        snap.forEach(doc => {
            const d = doc.data();
            if (d.created_at && new Date(d.created_at).toISOString().split('T')[0] === today) {
                dailyPnl += (d.pnl_slave || 0);
            }
        });

        if (dailyPnl <= -Math.abs(rule.max_daily_loss)) {
            log('warn', `Regla ${ruleId}: límite de pérdida diaria alcanzado (${dailyPnl}). Pausando.`);
            await writeFirestore(`${userPath(userId)}/copy_rules/${ruleId}`, {
                is_active:    false,
                pause_reason: `Límite de pérdida diaria alcanzado: $${dailyPnl} / $${-rule.max_daily_loss}`,
            });
            return;
        }
    }

    // Obtener clientes autenticados
    const masterClient = await getBrokerClient(masterAccount);
    const slaveClient  = await getBrokerClient(slaveAccount);

    // Obtener posiciones actuales de la master
    const currentPositions = await getOpenPositions(masterClient, masterAccount);
    const currentMap = new Map(currentPositions.map(p => [p.id, p]));

    // Estado anterior (de la memoria)
    if (!ruleState.has(ruleId)) {
        ruleState.set(ruleId, { positions: new Map() });
        // Primera vez: guardar estado actual sin copiar (evitar abrir duplicados)
        log('info', `Regla ${ruleId}: primer escaneo, guardando estado base (${currentPositions.length} posiciones)`);
        ruleState.get(ruleId).positions = currentMap;
        return;
    }

    const prevMap = ruleState.get(ruleId).positions;

    // ── Detectar posiciones NUEVAS (en master pero no en estado previo) ────
    for (const [posId, pos] of currentMap) {
        if (!prevMap.has(posId)) {
            log('info', `Regla ${ruleId}: nueva posición detectada`, `${pos.action.toUpperCase()} ${pos.volume} ${pos.symbol}`);

            if (!isSymbolAllowed(pos.symbol, rule)) {
                log('warn', `Regla ${ruleId}: símbolo ${pos.symbol} bloqueado/no permitido, saltando`);
                await saveTrade(userId, ruleId, masterAccount.id, slaveAccount.id, pos, null, 'skipped', 'Símbolo no permitido por la regla');
                continue;
            }

            const slaveVolume = calcSlaveVolume(
                pos.volume,
                rule.risk_multiplier || 1,
                rule.max_lot_size,
                slaveAccount.platform
            );

            try {
                let orderResult;
                if (slaveAccount.platform.startsWith('tradovate')) {
                    const tvAction = pos.action === 'buy' ? 'Buy' : 'Sell';
                    orderResult = await slaveClient.placeMarketOrder(
                        parseInt(slaveAccount.account_id),
                        pos.symbol,
                        tvAction,
                        slaveVolume
                    );
                } else if (slaveAccount.platform === 'ctrader') {
                    const ctAction = pos.action === 'buy' ? 'BUY' : 'SELL';
                    orderResult = await slaveClient.placeMarketOrder(
                        parseInt(slaveAccount.account_id),
                        parseInt(pos.symbol),
                        ctAction,
                        slaveVolume
                    );
                }

                log('ok', `Regla ${ruleId}: trade copiado`, `${pos.action.toUpperCase()} ${slaveVolume} ${pos.symbol}`);
                await saveTrade(userId, ruleId, masterAccount.id, slaveAccount.id, pos, orderResult, 'copied');
                await addSyncLog(userId, 'trade_copied', `${pos.action.toUpperCase()} ${slaveVolume} ${pos.symbol} — Regla ${ruleId}`, masterAccount.id);

                // Actualizar contador en la regla
                const db   = getDb();
                const base = userPath(userId);
                const snap = await db.doc(`${base}/copy_rules/${ruleId}`).get();
                const prev = snap.data()?.total_copied || 0;
                await writeFirestore(`${base}/copy_rules/${ruleId}`, {
                    total_copied:   prev + 1,
                    last_copied_at: Date.now(),
                });

            } catch (err) {
                log('error', `Regla ${ruleId}: error copiando trade`, err.message);
                await saveTrade(userId, ruleId, masterAccount.id, slaveAccount.id, pos, null, 'error', err.message);
                await addSyncLog(userId, 'trade_error', err.message, masterAccount.id);

                const db   = getDb();
                const base = userPath(userId);
                const snap = await db.doc(`${base}/copy_rules/${ruleId}`).get();
                const prev = snap.data()?.total_errors || 0;
                await writeFirestore(`${base}/copy_rules/${ruleId}`, { total_errors: prev + 1 });
            }
        }
    }

    // ── Detectar posiciones CERRADAS (estaban antes, ya no están) ─────────
    for (const [posId, prevPos] of prevMap) {
        if (!currentMap.has(posId)) {
            log('info', `Regla ${ruleId}: posición cerrada en master`, `${prevPos.symbol}`);
            // Nota: en la práctica la slave se cierra sola si tiene TP/SL similares.
            // Si querés cierre forzado, descomentar el bloque siguiente:
            /*
            try {
                const slavePositions = await getOpenPositions(slaveClient, slaveAccount);
                const slavePos = slavePositions.find(p => p.symbol === prevPos.symbol);
                if (slavePos) {
                    if (slaveAccount.platform.startsWith('tradovate')) {
                        await slaveClient.closePosition(parseInt(slaveAccount.account_id), slavePos._raw);
                    }
                    log('ok', `Regla ${ruleId}: posición cerrada en slave`, prevPos.symbol);
                }
            } catch (err) {
                log('error', `Error cerrando posición en slave`, err.message);
            }
            */
        }
    }

    // Actualizar estado en memoria
    ruleState.get(ruleId).positions = currentMap;
}

// ── Loop principal ────────────────────────────────────────────────────────
async function runEngine() {
    const db = getDb();

    log('info', '═══════════════════════════════════════════');
    log('info', '  Copy Trading Engine — INICIADO');
    log('info', `  Intervalo de polling: ${POLL_MS}ms`);
    log('info', '═══════════════════════════════════════════');

    setInterval(async () => {
        try {
            const appId = process.env.FIREBASE_APP_ID || 'prop-firm-dashboard-v2';

            // Buscar TODOS los usuarios que tengan reglas activas
            // En producción con muchos usuarios, paginar con limit()
            const usersSnap = await db
                .collection(`artifacts/${appId}/users`)
                .listDocuments();

            for (const userRef of usersSnap) {
                const userId = userRef.id;

                // Obtener reglas activas de este usuario
                const rulesSnap = await db
                    .collection(`artifacts/${appId}/users/${userId}/copy_rules`)
                    .where('is_active', '==', true)
                    .get();

                if (rulesSnap.empty) continue;

                // Obtener todas las cuentas del usuario
                const accountsSnap = await db
                    .collection(`artifacts/${appId}/users/${userId}/trading_accounts`)
                    .get();

                const accountsMap = new Map();
                accountsSnap.forEach(doc => accountsMap.set(doc.id, { id: doc.id, ...doc.data() }));

                // Procesar cada regla activa
                for (const ruleDoc of rulesSnap.docs) {
                    const rule          = { id: ruleDoc.id, ...ruleDoc.data() };
                    const masterAccount = accountsMap.get(rule.master_account_id);
                    const slaveAccount  = accountsMap.get(rule.slave_account_id);

                    if (!masterAccount || !slaveAccount) {
                        log('warn', `Regla ${rule.id}: cuenta master o slave no encontrada`);
                        continue;
                    }

                    if (masterAccount.status !== 'active' || slaveAccount.status !== 'active') {
                        log('warn', `Regla ${rule.id}: una cuenta no está activa`);
                        continue;
                    }

                    await processCopyRule(userId, rule, masterAccount, slaveAccount)
                        .catch(err => log('error', `Error en regla ${rule.id}`, err.message));
                }
            }

        } catch (err) {
            log('error', 'Error en ciclo principal del engine', err.message);
        }
    }, POLL_MS);
}

module.exports = { runEngine };
