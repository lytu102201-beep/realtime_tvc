const path = require('path');
const os = require('os');
const fs = require('fs');
const { EventEmitter } = require('events');
const WebSocket = require('ws');
const random = require('lodash/random');
const base64 = require('base64-js');
const dotenv = require('dotenv');
const csvParser = require('csv-parser');
const defaultdict = require('./utils/defaultdict');
const tradingService = require('./services/trading_service');
const logger = require('./utils/logger');
const moment = require('moment-timezone');

dotenv.config();

let realtimeConfig = null;
let keepRunning = true;
let shutdownFlag = false;
const shutdownEvent = new EventEmitter();

let ws = null;

const state = defaultdict(() => ({
    last_realtime_candle: null,
    last_realtime_ts: null,
    current_candle_index: null,
    last_closed_ts: null,
    update_count: 0,
}));

function setConsoleTitle(title) {
    if (os.platform() === 'win32') {
        process.title = title;
    } else {
        console.log(`\x1b]0;${title}\x07`);
    }
}

const realtimeConfigPath = process.pkg
    ? path.join(path.dirname(process.execPath), 'realtime_config.json')
    : path.join(__dirname, 'realtime_config.json');

if (!fs.existsSync(realtimeConfigPath)) {
    logger.info(`Creating new realtime_config.json at ${realtimeConfigPath}`);
    fs.writeFileSync(realtimeConfigPath, JSON.stringify({ last_time: '', symbol: [], timeframe: {} }, null, 4), 'utf-8');
}

function loadRealtimeConfig() {
    try {
        logger.info(`Attempting to load realtime_config.json from ${realtimeConfigPath}`);
        realtimeConfig = JSON.parse(fs.readFileSync(realtimeConfigPath, 'utf-8'));
        logger.info('✅ Successfully loaded realtime config');
        return realtimeConfig;
    } catch (e) {
        logger.error(`❌ Failed to load realtime config: ${e.message}`);
        console.error(e.stack);
        return null;
    }
}

class Config {
    static WEBSOCKET_URL = 'wss://prodata.tradingview.com/socket.io/websocket';
    static PING_INTERVAL = 10;
    static PING_TIMEOUT = 30;
    static MAX_BARS = 50;
    static MAX_RETRIES = 2;
    static MAX_RECONNECT_ATTEMPTS = 2;  // 2 lần reconnect
    static MAX_TRIGGER_RETRIES = 2;     // 2 lần trigger lại
    static INITIAL_RECONNECT_DELAY = 1; // 1s delay between reconnects
    static CONNECTION_TIMEOUT = 3000;  // 5s timeout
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
        this.processingLock = new EventEmitter();
        this.configuredSymbols = [];
        this.symbolToChart = {};
        this.seriesKeys = {};
        this.quoteToSymbol = {};
        this.activeCharts = {};
        this.savedData = {};
        this.completedSymbols = new Set();
        this.totalSymbols = 0;
        this.reconnectAttempts = 0;
    }

    async connect() {
        if (shutdownFlag) {
            logger.warn('Shutdown flag set, cannot connect');
            return false;
        }

        try {
            // Đảm bảo close connection cũ trước
            if (this.ws && this.ws.readyState !== WebSocket.CLOSED) {
                logger.debug('Closing existing connection before new connect');
                try {
                    this.ws.terminate();
                } catch (e) {
                    logger.debug(`Error terminating old WS: ${e.message}`);
                }
                this.ws = null;
                this.connected = false;
            }

            this.ws = new WebSocket(Config.WEBSOCKET_URL, {
                headers: { Origin: 'https://www.tradingview.com/' },
                timeout: Config.CONNECTION_TIMEOUT
            });

            return await new Promise((resolve, reject) => {
                const timeoutId = setTimeout(() => {
                    if (this.ws) {
                        this.ws.terminate();
                        this.ws = null;
                    }
                    reject(new Error('WebSocket connection timed out'));
                }, Config.CONNECTION_TIMEOUT);

                this.ws.on('open', () => {
                    clearTimeout(timeoutId);
                    this.connected = true;
                    this.lastMessageTime = Date.now() / 1000;
                    this.reconnectAttempts = 0;

                    // Setup event handlers
                    this.setupEventHandlers();

                    logger.info('✅ WebSocket connected successfully');
                    resolve(true);
                });

                this.ws.on('error', (e) => {
                    clearTimeout(timeoutId);
                    logger.error(`❌ WebSocket error: ${e.message}`);
                    this.connected = false;
                    if (this.ws) {
                        this.ws = null;
                    }
                    reject(e);
                });
            });
        } catch (e) {
            logger.error(`❌ Connection failed: ${e.message}`);
            console.error(e.stack);
            this.connected = false;
            if (this.ws) {
                this.ws = null;
            }
            return false;
        }
    }

    setupEventHandlers() {
        // Remove old handlers nếu có
        if (this.ws) {
            this.ws.removeAllListeners();
        }

        this.ws.on('close', (code, reason) => {
            if (!this.keepRunning || shutdownFlag) {
                logger.debug(`🔌 Expected close during shutdown: code ${code || 1005}`);
                this.connected = false;
                return;
            }

            logger.warn(`🔌 Connection closed: code ${code || 1005}, reason: ${reason || 'NO_REASON'}`);
            this.connected = false;
        });

        this.ws.on('error', (e) => {
            logger.error(`❌ WS Error: ${e.message}`);
            this.connected = false;
        });

        // Message handler sẽ được setup riêng trong main()
    }

    storeAuthToken(token) {
        logger.info('Storing authentication token');
        this.authToken = token;
    }

    storeSymbols(symbols) {
        this.configuredSymbols = symbols;
        this.totalSymbols = symbols.length;
        logger.info(`📊 Stored ${this.totalSymbols} symbol-timeframe pairs`);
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
                logger.error(`Error parsing WebSocket messages: ${e.message}`);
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
                logger.debug(`Detected valid heartbeat: ${payload}`);
                return `~m~${x}~m~${payload}`;
            }
        }
        logger.debug('No valid heartbeat pattern found');
        return null;
    }

    _extractCandles(data, chartId, seriesKey) {
        const candles = [];
        if (!data.p || !Array.isArray(data.p)) {
            logger.debug("Invalid data structure: 'p' missing or not an array");
            return candles;
        }
        let seriesData = data.p.length > 1 ? data.p[1] : data.p[0];
        if (typeof seriesData === 'object') {
            if (seriesKey && seriesData[seriesKey]) {
                candles.push(...(seriesData[seriesKey].s || []));
                logger.debug(`Found candles using series_key ${seriesKey}`);
            } else {
                for (let key in seriesData) {
                    if (key.startsWith('sds_') && seriesData[key].s) {
                        candles.push(...seriesData[key].s);
                        if (chartId && !this.seriesKeys[chartId]) {
                            this.seriesKeys[chartId] = key;
                            logger.debug(`Updated series_key for chart_id ${chartId}: ${key}`);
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
            if (volume < 0) {
                logger.warn(`Negative volume for ${symbol}: ${volume}, setting to 0`);
                return 0.0;
            }
            if (volume > 1000000000) {
                logger.warn(`Unreasonably large volume for ${symbol}: ${volume}, setting to 0`);
                return 0.0;
            }
            return volume;
        } catch (e) {
            logger.warn(`Volume conversion failed for ${symbol}: ${values[5]}, error: ${e.message}`);
            return 0.0;
        }
    }

    processRawData(data, symbol, timeframe, chartId, dataType) {
        logger.debug(`Processing ${dataType} data for ${symbol} (${timeframe})`);
        const seriesKey = this.seriesKeys[chartId];
        const candles = this._extractCandles(data, chartId, seriesKey);
        if (!candles.length) {
            logger.debug(`No candles found for ${symbol} (Timeframe: ${timeframe}, Type: ${dataType})`);
            return [];
        }
        const processed = [];
        const sanitizedSymbol = symbol ? symbol.replace(/&/g, 'AND') : 'Unknown';
        candles.forEach(candle => {
            if (typeof candle !== 'object' || !candle.v) {
                logger.debug(`Invalid candle structure for ${symbol}: ${JSON.stringify(candle)}`);
                return;
            }
            const values = candle.v || [];
            if (values.length < 5) {
                logger.debug(`Invalid candle data for ${symbol}: ${JSON.stringify(values.slice(0, 100))}... (skipped)`);
                return;
            }
            const volume = this._parseVolume(values, symbol);
            const timestampMs = Number(values[0]) * 1000;
            let timestamp;
            try {
                const date = new Date(timestampMs);
                if (isNaN(date.getTime())) {
                    logger.error(`Invalid timestamp value for ${symbol} (${timeframe}): ${values[0]}`);
                    return;
                }
                timestamp = moment.utc(timestampMs).format('YYYY-MM-DD HH:mm:ss,SSS');
                logger.debug(`Generated timestamp for ${symbol} (${timeframe}): ${timestamp}`);
            } catch (e) {
                logger.error(`Error generating timestamp for ${symbol} (${timeframe}): ${e.message}`);
                return;
            }
            processed.push({
                'provider:symbol': sanitizedSymbol,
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
        if (processed.length) {
            logger.debug(`Processed ${processed.length} candles for ${symbol} (${timeframe})`);
        } else {
            logger.debug(`No valid candles processed for ${symbol} (${timeframe}, Type: ${dataType})`);
        }
        return processed;
    }

    async restoreConfiguration() {
        if (!this.connected || !this.keepRunning || shutdownFlag) {
            logger.warn('⚠️ Cannot restore config: not connected or shutting down');
            return false;
        }

        try {
            // Send auth token
            if (this.authToken && await this.sendAuthToken(this.authToken)) {
                logger.info('✅ Auth token restored');
            }

            // Re-setup symbols nếu cần
            if (this.configuredSymbols.length > 0) {
                logger.info(`🔄 Restoring ${this.configuredSymbols.length} symbols...`);
                let setupSuccess = true;
                for (let i = 0; i < this.configuredSymbols.length; i++) {
                    const [symbol, timeframe] = this.configuredSymbols[i];
                    if (!this.keepRunning || shutdownFlag) break;
                    const [success] = await this.setupSymbol(symbol, timeframe);
                    if (!success) {
                        logger.error(`❌ Failed to restore ${symbol} (${timeframe})`);
                        setupSuccess = false;
                    }
                    if (i < this.configuredSymbols.length - 1) {
                        await new Promise(r => setTimeout(r, 100));
                    }
                }
                return setupSuccess;
            }

            return true;
        } catch (e) {
            logger.error(`❌ Restore config failed: ${e.message}`);
            return false;
        }
    }

    async sendAuthToken(token) {
        return await this.send({ m: 'set_auth_token', p: [token] });
    }

    async send(message) {
        if (!this.connected || !this.ws || !this.keepRunning || shutdownFlag) {
            logger.error('No WebSocket connection to send message');
            return false;
        }
        try {
            let ms = typeof message === 'string' ? message : JSON.stringify(message);
            if (typeof message !== 'string') ms = `~m~${ms.length}~m~${ms}`;
            this.ws.send(ms);
            this.lastMessageTime = Date.now() / 1000;
            return true;
        } catch (e) {
            logger.error(`❌ Send error: ${e.message}`);
            this.connected = false;
            return false;
        }
    }

    async close(graceful = false) {
        if (!this.ws) {
            logger.info('No open WebSocket connection');
            return;
        }

        logger.info(`🛑 Closing WebSocket connection... (graceful: ${graceful})`);
        this.keepRunning = false;

        try {
            if (this.ws.readyState !== WebSocket.CLOSED) {
                if (graceful) {
                    this.ws.close(1000, 'Normal closure');
                    logger.info('✅ WebSocket connection closed gracefully');
                } else {
                    this.ws.terminate();
                    logger.info('✅ WebSocket connection terminated immediately');
                }
            }
        } catch (e) {
            logger.error(`❌ Error closing WebSocket: ${e.message}`);
        } finally {
            // Clear event listeners
            if (this.ws) {
                this.ws.removeAllListeners();
                this.ws = null;
            }
            this.connected = false;
            this.symbolToChart = {};
            this.seriesKeys = {};
            this.quoteToSymbol = {};
            this.activeCharts = {};
            logger.info('✅ WebSocket state fully reset');
        }
    }

    async setupSymbol(symbol, timeframe, retries = Config.MAX_RETRIES) {
        for (let attempt = 0; attempt < retries; attempt++) {
            if (!this.keepRunning || shutdownFlag) return [false, null, null];
            try {
                const chartId = `cs_${randomString(12)}`;
                const quoteId = `qs_${randomString(12)}`;
                const seriesKey = `sds_${Object.keys(this.symbolToChart).length + 1}`;
                this.symbolToChart[`${symbol}:${timeframe}`] = [chartId, timeframe];
                this.quoteToSymbol[quoteId] = symbol;
                const messages = [
                    { m: 'chart_create_session', p: [chartId, ''] },
                    { m: 'switch_timezone', p: [chartId, 'Etc/UTC'] },
                    { m: 'resolve_symbol', p: [chartId, `sds_sym_${Object.keys(this.symbolToChart).length}`, `=${JSON.stringify({ adjustment: 'splits', 'currency-id': 'USD', session: 'regular', symbol })}`] },
                    { m: 'create_series', p: [chartId, seriesKey, 's1', `sds_sym_${Object.keys(this.symbolToChart).length}`, timeframe, this.bars, ''] },
                ];
                for (let msg of messages) {
                    if (!await this.send(msg)) throw new Error(`Failed to send message: ${JSON.stringify(msg)}`);
                }
                logger.info(`✅ Successfully configured ${symbol} (Timeframe: ${timeframe}m) - chart_id: ${chartId}`);
                return [true, chartId, seriesKey];
            } catch (e) {
                logger.error(`❌ Error setting up ${symbol} (Timeframe: ${timeframe}, Attempt ${attempt + 1}/${retries}): ${e.message}`);
                if (attempt < retries - 1) await new Promise(r => setTimeout(r, 200));
            }
        }
        logger.error(`❌ Failed to setup ${symbol} after ${retries} attempts`);
        return [false, null, null];
    }

    async monitorConnection() {
        let reconnectRetries = 0;
        let triggerRetries = 0;

        while (this.keepRunning && !shutdownFlag) {
            try {
                if (!this.connected) {
                    logger.warn('⚠️ Connection lost, attempting reconnect...');

                    // Thử reconnect tối đa 2 lần
                    let reconnectSuccess = false;
                    for (let attempt = 0; attempt < Config.MAX_RECONNECT_ATTEMPTS; attempt++) {
                        logger.info(`🔄 Reconnect attempt ${attempt + 1}/${Config.MAX_RECONNECT_ATTEMPTS}`);
                        if (await this.connect()) {
                            if (await this.restoreConfiguration()) {
                                reconnectSuccess = true;
                                reconnectRetries = 0; // Reset reconnect retries
                                break;
                            }
                        }
                        logger.error(`❌ Reconnect attempt ${attempt + 1} failed`);
                        await new Promise(r => setTimeout(r, Config.INITIAL_RECONNECT_DELAY * 1000));
                    }

                    if (!reconnectSuccess) {
                        reconnectRetries++;
                        logger.error(`❌ All ${Config.MAX_RECONNECT_ATTEMPTS} reconnect attempts failed (retry ${reconnectRetries}/${Config.MAX_TRIGGER_RETRIES})`);

                        // Trigger lại job nếu reconnect fail
                        if (reconnectRetries <= Config.MAX_TRIGGER_RETRIES) {
                            logger.info(`🔄 Triggering job retry ${reconnectRetries}/${Config.MAX_TRIGGER_RETRIES}`);
                            const success = await runScheduledJob();
                            if (success) {
                                triggerRetries = 0;
                                reconnectRetries = 0;
                                continue;
                            }
                            triggerRetries++;
                        }

                        // Nếu trigger quá 2 lần thì chờ lịch tiếp theo
                        if (triggerRetries >= Config.MAX_TRIGGER_RETRIES) {
                            logger.error(`❌ Max trigger retries (${Config.MAX_TRIGGER_RETRIES}) reached, waiting for next scheduled run`);
                            return false; // Thoát monitor, chờ scheduler
                        }

                        await new Promise(r => setTimeout(r, 10000)); // Wait 10s
                        continue;
                    }
                }

                // Check heartbeat
                const currentTime = Date.now() / 1000;
                if (currentTime - this.lastMessageTime > Config.PING_INTERVAL) {
                    await this.send('~m~3~m~~h~ping');
                    logger.debug('💓 Sent heartbeat ping');
                }

                if (currentTime - this.lastMessageTime > Config.PING_TIMEOUT) {
                    logger.warn('⏰ No response for too long, marking disconnected');
                    this.connected = false;
                }

                await new Promise(r => setTimeout(r, 2000)); // Check every 2s
            } catch (e) {
                logger.error(`❌ Monitor error: ${e.message}`);
                await new Promise(r => setTimeout(r, 2000));
            }
        }
        return true;
    }
}

function randomString(length) {
    const chars = 'abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789';
    let str = '';
    for (let i = 0; i < length; i++) {
        str += chars.charAt(Math.floor(Math.random() * chars.length));
    }
    return str;
}

process.on('SIGINT', async () => {
    logger.info('🛑 Received SIGINT, shutting down gracefully...');
    keepRunning = false;
    shutdownFlag = true;
    shutdownEvent.emit('shutdown');

    if (ws) {
        await ws.close(false); // terminate for SIGINT
    }

    await new Promise(r => setTimeout(r, 500));
    process.exit(0);
});

process.on('SIGTERM', async () => {
    logger.info('🛑 Received SIGTERM, shutting down immediately...');
    keepRunning = false;
    shutdownFlag = true;
    shutdownEvent.emit('shutdown');

    if (ws) {
        await ws.close(false); // terminate for SIGTERM
    }
    process.exit(0);
});

process.on('uncaughtException', async (error) => {
    logger.error(`💥 Uncaught Exception: ${error.message}`);
    console.error(error.stack);

    if (ws) {
        await ws.close(false);
    }
    process.exit(1);
});

process.on('unhandledRejection', async (reason, promise) => {
    logger.error(`💥 Unhandled Rejection at: ${promise}, reason: ${reason.message || reason}`);
    console.error(reason.stack || reason);

    if (ws) {
        await ws.close(false);
    }
    process.exit(1);
});

async function main() {
    try {
        ws = new TradingViewWebSocket();
        const scriptName = path.basename(__filename);
        setConsoleTitle(`TradingView WS Realtime - ${scriptName}`);
        logger.info(`Starting application: ${scriptName}`);

        // Bước 1: Tải cấu hình
        logger.info('📋 Step 1: Loading realtime config...');
        realtimeConfig = loadRealtimeConfig();
        if (!realtimeConfig) {
            throw new Error('Failed to load realtime config');
        }
        logger.info('✅ Step 1: Realtime config loaded successfully');

        const timeframeConfig = realtimeConfig.timeframe || {};
        const symbolConfig = realtimeConfig.symbol || [];
        const timeframeConfigFormatted = {};
        Object.entries(timeframeConfig).forEach(([tfStr, minutes]) => {
            timeframeConfigFormatted[String(minutes)] = [tfStr, minutes];
        });

        let TIMEFRAMES = timeframeConfigFormatted;
        if (!Object.keys(TIMEFRAMES).length) {
            logger.info('Fetching timeframes from database');
            const rawTimeframe = await tradingService.getTimeframeList();
            rawTimeframe.forEach(tf => {
                const minutes = Number.isInteger(parseInt(tf[1])) ? parseInt(tf[1]) : tf[2] / 60;
                TIMEFRAMES[String(tf[1])] = [tf[0], minutes];
            });
        }

        let configuredSymbols = [];
        if (symbolConfig.length) {
            logger.info(`📊 Raw symbols from Config: ${symbolConfig.length} symbols`);
            symbolConfig.forEach(symbol => {
                if (!symbol.includes(':')) {
                    logger.warn(`Skipping invalid symbol format: ${symbol}`);
                    return;
                }
                Object.keys(TIMEFRAMES).forEach(tfCall => {
                    configuredSymbols.push([symbol, tfCall]);
                });
            });
        } else {
            logger.info('Fetching symbols from database');
            let rawSymbols = await tradingService.getAssetsList();
            rawSymbols = rawSymbols.map(s => s[0] ? [s[0].replace(/&/g, 'AND')] : null).filter(Boolean);
            if (!rawSymbols.length) {
                throw new Error('No valid symbols retrieved from database');
            }
            rawSymbols.forEach(s => {
                const symbol = s[0].split(':')[0] + ':' + s[0].split(':')[1];
                Object.keys(TIMEFRAMES).forEach(tfCall => {
                    configuredSymbols.push([symbol, tfCall]);
                });
            });
        }

        function getTimeframes(currentTime = new Date()) {
            let currentMinute = currentTime.getUTCMinutes();
            if (currentTime.getUTCSeconds() > 0 || currentTime.getUTCMilliseconds() > 0) currentMinute += 1;
            const timeMapping = {
                5: [5],
                10: [5, 10],
                15: [5, 15],
                20: [5, 10, 20],
                25: [5],
                30: [5, 10, 15, 30, 45],
                35: [5],
                40: [5, 10, 20],
                45: [5, 15, 45],
                50: [5, 10],
                55: [5],
                60: [5, 10, 15, 20, 30, 45, 60],
            };
            let next5min = Math.floor((currentMinute + 4) / 5) * 5;
            if (next5min > 60) next5min = 60;
            return timeMapping[next5min] || [5];
        }

        const currentTime = new Date();
        const validTimeframes = getTimeframes(currentTime);
        const filteredSymbols = configuredSymbols.filter(([sym, tf]) => validTimeframes.includes(parseInt(tf)));

        // Bước 2: Tải token
        logger.info('🔑 Step 2: Loading token from CSV...');
        const csvPath = path.join(__dirname, 'nodeapp', 'websocket_tokens.csv');
        if (!fs.existsSync(csvPath)) {
            throw new Error(`CSV file not found at: ${csvPath}`);
        }

        const results = await new Promise((resolve, reject) => {
            const data = [];
            fs.createReadStream(csvPath)
                .pipe(csvParser())
                .on('data', (row) => data.push(row))
                .on('end', () => resolve(data))
                .on('error', reject);
        });

        if (!results.length || !results[results.length - 1].token || !results[results.length - 1].cookies) {
            throw new Error('Invalid CSV format: Missing "token" or "cookies" column');
        }

        const authToken = results[results.length - 1].token;
        ws.storeAuthToken(authToken);
        ws.authCookies = Buffer.from(results[results.length - 1].cookies, 'base64').toString('utf-8');
        logger.info('✅ Step 2: Successfully loaded authentication token from CSV');

        // Bước 3: Kết nối WebSocket
        logger.info('📡 Step 3: Initializing and connecting WebSocket...');
        shutdownFlag = false;

        const maxConnectRetries = Config.MAX_RETRIES;
        let connected = false;
        for (let attempt = 0; attempt < maxConnectRetries; attempt++) {
            if (!ws.keepRunning || shutdownFlag) break;
            if (await ws.connect()) {
                connected = true;
                break;
            }
            logger.error(`❌ Connection attempt ${attempt + 1}/${maxConnectRetries} failed`);
            if (attempt < maxConnectRetries - 1) {
                await new Promise(r => setTimeout(r, Config.INITIAL_RECONNECT_DELAY * 1000 * Math.pow(2, attempt)));
            }
        }

        if (!connected) {
            throw new Error('Failed to connect to WebSocket after all attempts');
        }
        logger.info('✅ Step 3: WebSocket connected successfully');

        // Bước 4: Setup symbols
        logger.info('📤 Step 4: Sending signals to WebSocket...');
        ws.storeSymbols(filteredSymbols);

        let setupSuccess = true;
        try {
            await ws.sendAuthToken(ws.authToken);
            for (let i = 0; i < filteredSymbols.length; i++) {
                const [symbol, timeframe] = filteredSymbols[i];
                if (!ws.keepRunning || shutdownFlag) break;
                const [success] = await ws.setupSymbol(symbol, timeframe);
                if (!success) {
                    logger.error(`❌ Failed to setup ${symbol} (${timeframe})`);
                    setupSuccess = false;
                }
                if (i < filteredSymbols.length - 1) {
                    await new Promise(r => setTimeout(r, 100));
                }
            }
        } catch (e) {
            logger.error(`❌ Setup error: ${e.message}`);
            setupSuccess = false;
        }

        if (!setupSuccess) {
            logger.warn('⚠️ Some symbols failed to setup, continuing...');
        }
        logger.info('✅ Step 4: Signals sent to WebSocket');

        // Start monitoring
        ws.monitorConnection();

        // Setup message handler
        let consecutiveErrors = 0;
        const maxConsecutiveErrors = 10;
        ws.ws.on('message', async (res) => {
            try {
                res = res.toString();
                if (!res || !res.trim()) return;
                consecutiveErrors = 0;
                ws.lastMessageTime = Date.now() / 1000;

                if (res.includes('~h~')) {
                    const heartbeatMsg = ws.extractHeartbeat(res);
                    if (heartbeatMsg) {
                        logger.debug('💓 Heartbeat received and echoed');
                        await ws.send(heartbeatMsg);
                        return;
                    }
                }

                const messages = ws._parseMessages(res);
                for (const message of messages) {
                    if (!ws.keepRunning || shutdownFlag) return;
                    try {
                        const data = JSON.parse(message);
                        const messageType = data.m || '';
                        const chartId = (data.p || [null])[0];
                        let [symbol, timeframe] = ['Unknown', 'Unknown'];

                        Object.entries(ws.symbolToChart).forEach(([key, value]) => {
                            if (value[0] === chartId) {
                                const parts = key.split(':');
                                [symbol, timeframe] = [key, parts[parts.length - 1]];
                            }
                        });

                        if (messageType === 'du') {
                            const processedData = ws.processRawData(data, symbol, timeframe, chartId, 'REALTIME');
                            if (!processedData || !processedData.length) continue;

                            const realtimeDf = processedData;
                            const latestRealtime = realtimeDf[realtimeDf.length - 1];
                            if (!latestRealtime || !latestRealtime.timestamp) continue;

                            const key = `${symbol}:${timeframe}`;
                            const currentState = state[key];

                            const newCandleTs = latestRealtime.timestamp;
                            const newCandleIndex = latestRealtime.index || 0;
                            let newCandleDt, newCandleMin;

                            try {
                                newCandleDt = new Date(newCandleTs.replace(',', '.'));
                                if (isNaN(newCandleDt.getTime())) throw new Error(`Invalid timestamp: ${newCandleTs}`);
                                newCandleMin = new Date(newCandleDt.setSeconds(0, 0));
                            } catch (e) {
                                logger.error(`❌ Invalid timestamp for ${symbol} (${timeframe}): ${e.message}`);
                                continue;
                            }

                            if (currentState.last_realtime_candle && currentState.last_realtime_candle.length) {
                                const closedCandle = currentState.last_realtime_candle[currentState.last_realtime_candle.length - 1];
                                if (closedCandle && closedCandle.timestamp) {
                                    let closedCandleDt, closedCandleMin;
                                    try {
                                        closedCandleDt = new Date(closedCandle.timestamp.replace(',', '.'));
                                        if (isNaN(closedCandleDt.getTime())) throw new Error(`Invalid closed timestamp: ${closedCandle.timestamp}`);
                                        closedCandleMin = new Date(closedCandleDt.setSeconds(0, 0));
                                    } catch (e) {
                                        logger.error(`❌ Invalid closed timestamp for ${symbol} (${timeframe}): ${e.message}`);
                                        currentState.last_realtime_candle = null;
                                        continue;
                                    }

                                    if (newCandleMin > closedCandleMin && closedCandle.timestamp !== currentState.last_closed_ts) {
                                        currentState.update_count += 1;
                                        const updateCount = currentState.update_count;
                                        const getTimeCurrent = moment.utc().format('YYYY-MM-DD HH:mm:ss,SSS');
                                        console.log(`Thời gian lấy nến close: ${getTimeCurrent}`);
                                        const candleDf = [{
                                            date_time: closedCandle.timestamp,
                                            open: closedCandle.open,
                                            high: closedCandle.high,
                                            low: closedCandle.low,
                                            close: closedCandle.close,
                                            volume: closedCandle.volume,
                                        }];

                                        try {
                                            await tradingService.handleOlvcReplaceCloseCandleToDbSession(candleDf, symbol, timeframe);
                                            const candleType = `🔄 UPDATE #${updateCount} CLOSED CANDLE (from Realtime)`;
                                            console.log('\n' + '='.repeat(80));
                                            console.log(`${candleType} - ${symbol} (${timeframe}) - Index ${closedCandle.index}`);
                                            console.log(`⏰ Time: ${closedCandle.timestamp}`);
                                            console.log(`📈 Open: ${closedCandle.open.toFixed(4)}`);
                                            console.log(`📊 High: ${closedCandle.high.toFixed(4)}`);
                                            console.log(`📉 Low: ${closedCandle.low.toFixed(4)}`);
                                            console.log(`💰 Close: ${closedCandle.close.toFixed(4)}`);
                                            console.log(`📦 Volume: ${closedCandle.volume}`);
                                            console.log('='.repeat(80) + '\n');
                                            logger.info(`✅ Saved closed candle for ${symbol} (${timeframe})`);
                                            currentState.last_closed_ts = closedCandle.timestamp;
                                        } catch (e) {
                                            logger.error(`❌ Error saving candle to DB for ${symbol} (${timeframe}): ${e.message}`);
                                        }
                                    }
                                }
                            }

                            currentState.last_realtime_candle = realtimeDf;
                            currentState.last_realtime_ts = newCandleTs;
                            currentState.current_candle_index = newCandleIndex;
                        }
                    } catch (e) {
                        consecutiveErrors++;
                        if (consecutiveErrors > maxConsecutiveErrors) {
                            logger.error(`❌ Too many parse errors (${consecutiveErrors}), disconnecting`);
                            ws.connected = false;
                        }
                        logger.debug(`⚠️ Parse error: ${e.message}`);
                    }
                }
            } catch (e) {
                consecutiveErrors++;
                logger.error(`❌ Error in message handling: ${e.message}`);
                if (consecutiveErrors > maxConsecutiveErrors) {
                    logger.error(`❌ Too many consecutive errors (${consecutiveErrors}), disconnecting`);
                    ws.connected = false;
                }
            }
        });

        logger.info('🚀 Starting main loop - Press Ctrl+C to stop');
        console.log('='.repeat(80));
        console.log('📡 TradingView WebSocket running...');
        console.log('🔄 Auto-reconnect: 2 attempts → Trigger job (2 retries) → Next schedule');
        console.log('🛑 Press Ctrl+C to stop safely');
        console.log('='.repeat(80));

        // Keep running for 60s or until shutdown
        const startTime = Date.now() / 1000;
        while (ws.keepRunning && !shutdownFlag && (Date.now() / 1000 - startTime < 60)) {
            await new Promise(r => setTimeout(r, 1000));
        }

    } catch (e) {
        logger.error(`💥 Error in main: ${e.message}`);
        throw e;
    } finally {
        logger.info('🧹 Cleaning up...');
        if (ws) {
            await ws.close(false);
        }
        logger.info('✅ Cleanup complete in main');
    }
}

async function runScheduledJob() {
    logger.info('🚀 Starting scheduled data collection...');
    try {
        await main();
        logger.info('✅ Data collection completed successfully');
        return true;
    } catch (e) {
        logger.error(`❌ Scheduled run failed: ${e.message}`);
        console.error(e.stack);
        return false;
    } finally {
        if (ws) {
            await ws.close(false);
        }
        logger.info('✅ Scheduled job cleanup completed');
    }
}

async function run() {
    logger.info('Starting scheduler...');
    const maxConsecutiveFailures = 3;
    let consecutiveFailures = 0;

    while (keepRunning) {
        try {
            const now = new Date();
            const minute = now.getUTCMinutes();
            const current5minBlock = Math.floor(minute / 5) * 5;
            let nextTriggerMinute = current5minBlock + 4;
            let nextTrigger;
            let secondsToWait;

            if (consecutiveFailures > 0 && consecutiveFailures < maxConsecutiveFailures) {
                logger.info(`🔄 Immediate retry #${consecutiveFailures}/${maxConsecutiveFailures} due to previous failure`);
                secondsToWait = 10.0;
                nextTrigger = new Date(now.getTime() + secondsToWait * 1000);
            } else {
                if (nextTriggerMinute > 59) {
                    nextTriggerMinute = 4;
                    nextTrigger = new Date(now);
                    nextTrigger.setUTCHours(now.getUTCHours() + 1, nextTriggerMinute, 45, 0);
                } else {
                    nextTrigger = new Date(now);
                    nextTrigger.setUTCMinutes(nextTriggerMinute, 45, 0);
                }
                if (now > nextTrigger) {
                    nextTrigger.setUTCMinutes(nextTrigger.getUTCMinutes() + 5);
                }
                secondsToWait = (nextTrigger - now) / 1000;
            }

            logger.info(`⏰ Next job scheduled at ${moment.utc(nextTrigger).format('HH:mm:ss')} UTC (waiting ${secondsToWait.toFixed(1)}s)`);
            await new Promise(resolve => setTimeout(resolve, secondsToWait * 1000));

            if (!keepRunning || shutdownFlag) {
                logger.info('🛑 Scheduler stopped due to shutdown signal');
                break;
            }

            logger.info(`⏰ Triggering job at ${moment.utc().format('HH:mm:ss')} UTC`);
            const success = await runScheduledJob();
            if (success) {
                consecutiveFailures = 0;
            } else {
                consecutiveFailures++;
                logger.error(`❌ Job failed, consecutive failures: ${consecutiveFailures}/${maxConsecutiveFailures}`);
                if (consecutiveFailures >= maxConsecutiveFailures) {
                    logger.error('❌ Reached max consecutive failures, stopping scheduler');
                    break;
                }
            }
        } catch (e) {
            consecutiveFailures++;
            logger.error(`❌ Error in scheduler loop: ${e.message}`);
            console.error(e.stack);
            if (consecutiveFailures >= maxConsecutiveFailures) {
                logger.error('❌ Reached max consecutive failures, stopping scheduler');
                break;
            }
            await new Promise(resolve => setTimeout(resolve, 10000));
        }
    }

    logger.info('✅ Scheduler stopped');
}

logger.info('Starting application...');
run().catch(e => {
    logger.error(`Critical error in run: ${e.message}`);
    console.error(e.stack);
    process.exit(1);
}); 