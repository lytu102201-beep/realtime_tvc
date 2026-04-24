const WebSocket = require('ws');
const moment = require('moment-timezone');
const logger = require('../utils/logger');
const Helper = require('../utils/helper');
const helper = new Helper();

class Config {
    static WEBSOCKET_URL = 'wss://prodata.tradingview.com/socket.io/websocket';
    static PING_INTERVAL = 25;
    static PING_TIMEOUT = 90;
    static MAX_BARS = 30;
    static MAX_RETRIES = 3;
    static MAX_RECONNECT_ATTEMPTS = 10;
    static MAX_TRIGGER_RETRIES = 1;
    static IMMEDIATE_RECONNECT_TRIES = 3;
    static INITIAL_RECONNECT_DELAY = 3000;
    static CONNECTION_TIMEOUT = 10000;
}

class TradingViewWebSocket {
    constructor() {
        this.ws = null;
        this.connected = false;
        this.keepRunning = true;
        this.pingInterval = Config.PING_INTERVAL;
        this.pingTimeout = Config.PING_TIMEOUT;
        this.lastMessageTime = Date.now() / 1000;
        this.bars = Config.MAX_BARS;
        this.authToken = null;
        this.authCookies = null;
        this.configuredSymbols = [];
        this.symbolToChart = {};
        this.seriesKeys = {};
        this.quoteToSymbol = {};
        this.activeCharts = {};
        this.savedData = {};
        this.completedSymbols = new Set();
        this.totalSymbols = 0;
        this.reconnectAttempts = 0;
        this.messageHandler = null;
        this.metrics = {
            immediateReconnects: 0,
            triggerAttempts: 0,
            triggerSuccess: false,
            reconnectSuccess: false,
        };
    }

    async connect() {
        if (getShutdownFlag()) {
            logger.warn('Cờ tắt được bật, không thể kết nối');
            return false;
        }

        try {
            if (this.ws && (this.ws.readyState === WebSocket.CONNECTING || this.ws.readyState === WebSocket.OPEN)) {
                logger.debug('Đóng kết nối hiện tại trước khi kết nối mới');
                try { this.ws.terminate(); } catch (e) { logger.debug(`Lỗi khi đóng WS cũ: ${e.message}`); }
                this.ws = null;
                this.connected = false;
            }

            logger.debug(`Thử kết nối tới WebSocket: ${Config.WEBSOCKET_URL}`);
            this.ws = new WebSocket(Config.WEBSOCKET_URL, {
                headers: {
                    Origin: 'https://www.tradingview.com/'
                },
                handshakeTimeout: Config.CONNECTION_TIMEOUT,
                perMessageDeflate: false,
            });

            return await new Promise((resolve, reject) => {
                const timeoutId = setTimeout(() => {
                    if (this.ws) {
                        try { this.ws.terminate(); } catch (_) { }
                        this.ws = null;
                    }
                    reject(new Error('Kết nối WebSocket hết thời gian'));
                }, Config.CONNECTION_TIMEOUT + 2000);

                this.ws.on('open', () => {
                    clearTimeout(timeoutId);
                    this.connected = true;
                    this.lastMessageTime = Date.now() / 1000;
                    this.reconnectAttempts = 0;
                    this.setupEventHandlers();
                    logger.info('✅ Kết nối WebSocket thành công');
                    resolve(true);
                });

                this.ws.on('error', (e) => {
                    clearTimeout(timeoutId);
                    logger.error(`❌ Lỗi WebSocket: ${e && e.message ? e.message : String(e)}`);
                    this.metrics.connectErrors = (this.metrics.connectErrors || 0) + 1;
                    if (e && e.code === 'ETIMEDOUT') {
                        this.metrics.connectETIMEDOUT = (this.metrics.connectETIMEDOUT || 0) + 1;
                    }
                    this.connected = false;
                    if (this.ws) this.ws = null;
                    reject(e);
                });
            });
        } catch (e) {
            logger.error(`❌ Kết nối thất bại: ${e.message}`);
            this.connected = false;
            if (this.ws) this.ws = null;
            return false;
        }
    }

    getMetrics() {
        return { ...this.metrics };
    }

    resetMetrics() {
        this.metrics = {
            immediateReconnects: 0,
            triggerAttempts: 0,
            triggerSuccess: false,
            reconnectSuccess: false,
        };
    }

    setupEventHandlers() {
        if (!this.ws) return;
        this.ws.removeAllListeners();

        // Defensive event handlers: wrap bodies in try/catch to avoid uncaught exceptions
        this.ws.on('close', (code, reason) => {
            try {
                if (!this.keepRunning || getShutdownFlag()) {
                    logger.debug(`🔌 Đóng kết nối như dự kiến khi tắt: code ${code || 1005}`);
                    this.connected = false;
                    return;
                }
                // Treat abnormal closure (1006) as recoverable
                if (code === 1006) {
                    logger.warn(`🔌 Kết nối bị đóng bất thường (code 1006): ${reason || 'KHÔNG_CÓ_LÝ_DO'}`);
                } else if (code === 1000) {
                    logger.info(`🔌 Kết nối đóng bình thường: code ${code}, lý do: ${reason || 'KHÔNG_CÓ_LÝ_DO'}`);
                } else {
                    logger.warn(`🔌 Kết nối bị đóng: code ${code || 1005}, lý do: ${reason || 'KHÔNG_CÓ_LÝ_DO'}`);
                }
                this.connected = false;
            } catch (ex) {
                logger.error(`❌ Ngoại lệ trong close handler: ${ex && ex.message}`);
                this.connected = false;
            }
        });

        this.ws.on('error', (e) => {
            try {
                logger.error(`❌ Lỗi WS: ${e && e.message ? e.message : String(e)}`);
                this.connected = false;
            } catch (ex) {
                // swallow to avoid crashing
                logger.error(`❌ Ngoại lệ trong error handler: ${ex && ex.message}`);
                this.connected = false;
            }
        });
    }

    setMessageHandler(handler) {
        this.messageHandler = handler;
        if (this.ws) {
            this.ws.removeAllListeners('message');
            this.ws.on('message', handler);
        }
    }

    storeAuthToken(token) {
        logger.info(`Lưu token xác thực: ${token}`);
        this.authToken = token;
    }

    storeSymbols(symbols) {
        this.configuredSymbols = symbols;
        this.totalSymbols = symbols.length;
        logger.info(`📊 Lưu ${this.totalSymbols} cặp biểu tượng-khung thời gian`);
    }

    _parseMessages(rawData) {
        const messages = [];
        let pos = 0;
        while (pos < rawData.length && rawData.startsWith('~m~', pos)) {
            try {
                const secondDelim = rawData.indexOf('~m~', pos + 3);
                if (secondDelim === -1) break;
                const length = parseInt(rawData.slice(pos + 3, secondDelim));
                const start = secondDelim + 3;
                const end = start + length;
                if (end > rawData.length) break;
                const message = rawData.slice(start, end);
                if (message.startsWith('~h~') || !message.trim()) {
                    pos = end;
                    continue;
                }
                messages.push(message);
                pos = end;
            } catch (e) {
                logger.error(`Lỗi phân tích tin nhắn WebSocket: ${e.message}`);
                break;
            }
        }
        return messages;
    }

    extractHeartbeat(rawData) {
        if (!rawData || !rawData.includes('~h~')) return null;
        const pattern = /~m~(\d+)~m~~h~(\d+)/g;
        let match;
        while ((match = pattern.exec(rawData)) !== null) {
            const x = parseInt(match[1]);
            const y = match[2];
            const payload = `~h~${y}`;
            if (x === payload.length) {
                logger.debug(`Phát hiện heartbeat hợp lệ: ${payload}`);
                return `~m~${x}~m~${payload}`;
            }
        }
        return null;
    }

    _extractCandles(data, chartId, seriesKey) {
        const candles = [];
        if (!data.p || !Array.isArray(data.p)) return candles;
        let seriesData = data.p.length > 1 ? data.p[1] : data.p[0];
        if (typeof seriesData === 'object') {
            if (seriesKey && seriesData[seriesKey]) {
                candles.push(...(seriesData[seriesKey].s || []));
            } else {
                for (let key in seriesData) {
                    if (key.startsWith('sds_') && seriesData[key].s) {
                        candles.push(...seriesData[key].s);
                        if (chartId && !this.seriesKeys[chartId]) {
                            this.seriesKeys[chartId] = key;
                        }
                        break;
                    }
                }
            }
        }
        return candles;
    }

    _parseVolume(values, symbol) {
        if (values.length <= 5) return 0.0;
        try {
            let volume = parseFloat(values[5]);
            if (volume < 0 || volume > 1000000000) return 0.0;
            return volume;
        } catch (e) {
            return 0.0;
        }
    }

    processRawData(data, symbol, timeframe, chartId, dataType) {
        const seriesKey = this.seriesKeys[chartId];
        const candles = this._extractCandles(data, chartId, seriesKey);
        if (!candles.length) return [];

        const processed = [];
        const sanitizedSymbol = symbol ? symbol.replace(/&/g, 'AND') : 'Unknown';

        candles.forEach(candle => {
            if (typeof candle !== 'object' || !candle.v) return;
            const values = candle.v || [];
            if (values.length < 5) return;

            const volume = this._parseVolume(values, symbol);
            const timestampMs = Number(values[0]) * 1000;
            const date = new Date(timestampMs);
            if (isNaN(date.getTime())) return;

            const timestamp = moment.utc(timestampMs).format('YYYY-MM-DD HH:mm:ss,SSS');

            processed.push({
                'provider:symbol': sanitizedSymbol,
                timestampMs,
                timeframe,
                timestamp,
                open: parseFloat(values[1]),
                high: parseFloat(values[2]),
                low: parseFloat(values[3]),
                close: parseFloat(values[4]),
                volume,
                type: dataType,
                index: candle.i || 0,
            });
        });
        return processed;
    }

    async restoreConfiguration() {
        if (!this.connected || !this.keepRunning || getShutdownFlag()) {
            return false;
        }

        try {
            if (this.authToken && await this.sendAuthToken(this.authToken)) {
                logger.info('✅ Khôi phục token xác thực thành công');
            }

            if (this.configuredSymbols.length > 0) {
                logger.info(`🔄 Khôi phục ${this.configuredSymbols.length} biểu tượng...`);
                let setupSuccess = true;
                for (let i = 0; i < this.configuredSymbols.length; i++) {
                    const [symbol, timeframe, currency] = this.configuredSymbols[i];
                    if (!this.keepRunning || getShutdownFlag()) break;
                    const [success] = await this.setupSymbol(symbol, timeframe, currency);
                    if (!success) setupSuccess = false;
                    if (i < this.configuredSymbols.length - 1) {
                        await new Promise(r => setTimeout(r, 100));
                    }
                }
                return setupSuccess;
            }
            return true;
        } catch (e) {
            logger.error(`❌ Khôi phục cấu hình thất bại: ${e.message}`);
            return false;
        }
    }

    async sendAuthToken(token) {
        return await this.send({ m: 'set_auth_token', p: [token] });
    }

    async send(message) {
        // Basic guards
        if (!this.ws || !this.keepRunning || getShutdownFlag() || !this.connected) {
            logger.debug('❌ Không thể gửi: WS không tồn tại, đang dừng hoặc chưa kết nối');
            this.metrics.droppedSends = (this.metrics.droppedSends || 0) + 1;
            return false;
        }

        // Ensure the underlying socket is OPEN before sending
        if (this.ws.readyState !== WebSocket.OPEN) {
            logger.warn(`⚠️ Bỏ gửi vì readyState != OPEN (${this.ws.readyState})`);
            this.metrics.droppedSends = (this.metrics.droppedSends || 0) + 1;
            return false;
        }

        try {
            let ms = typeof message === 'string' ? message : JSON.stringify(message);
            if (typeof message !== 'string') ms = `~m~${ms.length}~m~${ms}`;
            // Use callback form to capture send errors
            await new Promise((resolve, reject) => {
                this.ws.send(ms, (err) => {
                    if (err) return reject(err);
                    resolve();
                });
            });
            this.lastMessageTime = Date.now() / 1000;
            return true;
        } catch (e) {
            logger.error(`❌ Lỗi gửi tin nhắn: ${e && e.message ? e.message : String(e)}`);
            // mark connection dead so monitorConnection will try reconnect
            this.connected = false;
            return false;
        }
    }

    async close(graceful = false) {
        if (!this.ws) {
            logger.info('Không có kết nối WebSocket đang mở');
            return;
        }

        logger.info(`🛑 Đóng kết nối WebSocket... (graceful: ${graceful})`);
        this.keepRunning = false;

        try {
            if (this.ws.readyState !== WebSocket.CLOSED) {
                if (graceful) {
                    this.ws.close(1000, 'Đóng bình thường');
                    logger.info('✅ Kết nối WebSocket đóng nhẹ nhàng');
                } else {
                    try {
                        this.ws.terminate();
                        logger.info('✅ Kết nối WebSocket đóng ngay lập tức');
                    } catch (termErr) {
                        logger.warn(`⚠️ terminate failed during close(): ${termErr && termErr.message}`);
                        // Do not throw, just log
                    }
                }
            }
        } catch (e) {
            logger.error(`❌ Lỗi khi đóng WebSocket: ${e.message}`);
            // Do not throw, just log
        } finally {
            if (this.ws) {
                this.ws.removeAllListeners();
                this.ws = null;
            }
            this.connected = false;
            this.symbolToChart = {};
            this.seriesKeys = {};
            this.quoteToSymbol = {};
            this.activeCharts = {};
            logger.info('✅ Trạng thái WebSocket đã được reset hoàn toàn');
        }
    }

    async setupSymbol(symbol, timeframe, currency, retries = Config.MAX_RETRIES) {
        for (let attempt = 0; attempt < retries; attempt++) {
            if (!this.keepRunning || getShutdownFlag()) return [false, null, null];
            try {
                const chartId = `cs_${helper.randomString(12)}`;
                const quoteId = `qs_${helper.randomString(12)}`;
                const seriesKey = `sds_${Object.keys(this.symbolToChart).length + 1}`;
                this.symbolToChart[`${symbol}:${timeframe}`] = [chartId, timeframe];
                this.quoteToSymbol[quoteId] = symbol;

                const messages = [
                    { m: 'chart_create_session', p: [chartId, ''] },
                    { m: 'switch_timezone', p: [chartId, 'Etc/UTC'] },
                    { m: 'resolve_symbol', p: [chartId, `sds_sym_${Object.keys(this.symbolToChart).length}`, `=${JSON.stringify({ adjustment: 'splits', 'currency-id': currency, session: 'regular', symbol })}`] },
                    { m: 'create_series', p: [chartId, seriesKey, 's1', `sds_sym_${Object.keys(this.symbolToChart).length}`, timeframe, this.bars, ''] },
                ];

                for (let msg of messages) {
                    if (!await this.send(msg)) throw new Error(`Gửi tin nhắn thất bại: ${JSON.stringify(msg)}`);
                }
                logger.info(`✅ Cấu hình thành công ${symbol} (Khung thời gian: ${timeframe}m)`);
                return [true, chartId, seriesKey];
            } catch (e) {
                logger.error(`❌ Lỗi khi thiết lập ${symbol}: ${e.message}`);
                if (attempt < retries - 1) await new Promise(r => setTimeout(r, 200));
            }
        }
        return [false, null, null];
    }

    async removeSetup(symbol, chartId, timeframe, seriesKey) {
        try {
            const removeMsg = { m: 'remove_series', p: [chartId, seriesKey] };
            await this.send(removeMsg);
            logger.info(`✅ Tắt realtime cho ${symbol} ${timeframe}m thành công`);
            return true;
        } catch (e) {
            logger.error(`❌ Lỗi khi tắt realtime cho ${symbol} ${timeframe}m: ${e.message}`);
            return false;
        }
    }

    async monitorConnection(retryCallback) {
        let reconnectRetries = 0;
        let triggerRetries = 0;
        let previousDelay = 0; // giữ chỗ nếu cần backoff sau này

        while (this.keepRunning && !getShutdownFlag()) {
            try {
                if (!this.connected) {
                    logger.warn('⚠️ Mất kết nối, thử kết nối lại ngay lập tức...');
                    let reconnectSuccess = false;
                    // 1) Thử lại tức thì tối đa N lần (không backoff)
                    for (let attempt = 0; attempt < Config.IMMEDIATE_RECONNECT_TRIES; attempt++) {
                        const num = attempt + 1;
                        logger.info(`🔄 Thử kết nối lại NGAY lập tức lần ${num}/${Config.IMMEDIATE_RECONNECT_TRIES}`);
                        this.metrics.immediateReconnects++;
                        if (await this.connect()) {
                            if (await this.restoreConfiguration()) {
                                reconnectSuccess = true;
                                reconnectRetries = 0;
                                previousDelay = 0;
                                this.metrics.reconnectSuccess = true;
                                break;
                            }
                        }
                        logger.error(`❌ Kết nối lại ngay lần ${num} thất bại`);
                        // nghỉ rất ngắn để nhường event loop
                        await new Promise(r => setTimeout(r, 200));
                    }

                    // 2) Nếu vẫn thất bại, trigger lại job 1 lần; nếu vẫn fail thì chờ lịch tiếp theo
                    if (!reconnectSuccess) {
                        if (retryCallback && triggerRetries < Config.MAX_TRIGGER_RETRIES) {
                            const next = triggerRetries + 1;
                            logger.info(`🔔 Kích hoạt trigger job lần ${next}/${Config.MAX_TRIGGER_RETRIES}`);
                            // Ensure we don't let the callback throw and kill the loop
                            this.metrics.triggerAttempts = (this.metrics.triggerAttempts || 0) + 1;
                            let success = false;
                            try {
                                const res = retryCallback();
                                // Support both sync and async callbacks
                                success = (res && typeof res.then === 'function') ? await res : !!res;
                                this.metrics.triggerSuccess = !!success;
                            } catch (cbErr) {
                                logger.error(`❌ Trigger callback ném lỗi: ${cbErr && cbErr.message ? cbErr.message : String(cbErr)}`);
                                this.metrics.triggerSuccess = false;
                                success = false;
                            }

                            if (success) {
                                triggerRetries = 0;
                                reconnectRetries = 0;
                                // If trigger job succeeded, attempt to re-enter loop to restore connection
                                continue;
                            }
                            triggerRetries++;
                        }
                        logger.error('⏳ Trigger thất bại hoặc đã đạt giới hạn. Chờ lịch chạy tiếp theo.');
                        return false; // dừng giám sát để nhường scheduler
                    }
                }

                const currentTime = Date.now() / 1000;
                // Do not send manual app-level ping; reply to server heartbeats only.
                if (currentTime - this.lastMessageTime > Config.PING_TIMEOUT) {
                    logger.warn('⏰ No messages/heartbeat for PING_TIMEOUT — marking connection dead');
                    this.connected = false;
                }

                await new Promise(r => setTimeout(r, 2000));
            } catch (e) {
                logger.error(`❌ Lỗi giám sát: ${e.message}`);
                await new Promise(r => setTimeout(r, 2000));
            }
        }
        return true;
    }
}

let _shutdownFlag = false;
let _keepRunning = true;

function getShutdownFlag() {
    return _shutdownFlag;
}

function setShutdownFlag(value) {
    _shutdownFlag = value;
}

function getKeepRunning() {
    return _keepRunning;
}

function setKeepRunning(value) {
    _keepRunning = value;
}

module.exports = {
    TradingViewWebSocket,
    Config,
    getShutdownFlag,
    setShutdownFlag,
    getKeepRunning,
    setKeepRunning
};