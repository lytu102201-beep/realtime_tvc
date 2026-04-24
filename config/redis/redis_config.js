const fs = require('fs');
const path = require('path');
require('dotenv').config();

function parseBool(v) {
    if (v === undefined || v === null) return false;
    return String(v).toLowerCase() === 'true';
}

const config = {
    host: process.env.REDIS_HOST || '127.0.0.1',
    port: process.env.REDIS_PORT ? parseInt(process.env.REDIS_PORT, 10) : 6379,
    password: process.env.REDIS_PASSWORD || undefined,
    db: process.env.REDIS_DB ? parseInt(process.env.REDIS_DB, 10) : 0,
    socket: process.env.REDIS_SOCKET || undefined,
    tls: parseBool(process.env.REDIS_TLS) ? { rejectUnauthorized: false } : undefined,
    connectionTimeout: process.env.REDIS_CONNECTION_TIMEOUT ? parseInt(process.env.REDIS_CONNECTION_TIMEOUT, 10) : 10000,
};

function getConfig() {
    return { ...config };
}

async function createRedisClient(opts = {}) {
    const conf = Object.assign({}, config, opts);

    const url = conf.socket ? `unix:${conf.socket}` : `redis://${conf.host}:${conf.port}`;

    try {
        const { createClient } = require('redis');
        const client = createClient({
            url,
            socket: {
                connectTimeout: conf.connectionTimeout,
                tls: conf.tls,
            },
            password: conf.password,
            database: conf.db,
        });

        client.on('error', (err) => {
            console.error('Redis client error', err && err.message ? err.message : err);
            _isConnected = false;
        });

        client.on('end', () => {
            console.warn('Redis client disconnected');
            _isConnected = false;
        });

        client.on('ready', () => {
            console.log('Redis client ready');
            _isConnected = true;
        });

        await client.connect();
        _isConnected = true;
        return client;
    } catch (err) {
        console.warn('Failed to create/connect redis client (redis package).', err && err.message ? err.message : err);
        _isConnected = false;
        return null;
    }
}

// Singleton client for reuse across the app to avoid connect/quit churn
let _singletonClient = null;
let _isConnected = false;

async function getRedisClient(opts = {}) {
    // Check if existing client is still connected
    if (_singletonClient && _isConnected) {
        try {
            // Ping to verify connection
            await _singletonClient.ping();
            return _singletonClient;
        } catch (e) {
            console.warn('Redis ping failed, reconnecting...', e && e.message ? e.message : e);
            _isConnected = false;
            // Try to close old client
            try {
                if (typeof _singletonClient.quit === 'function') await _singletonClient.quit();
            } catch (closeErr) {
                // ignore
            }
            _singletonClient = null;
        }
    }

    // Create new client
    const client = await createRedisClient(opts);
    _singletonClient = client;
    return _singletonClient;
}

async function closeRedisClient() {
    try {
        if (_singletonClient) {
            if (typeof _singletonClient.quit === 'function') await _singletonClient.quit();
            else if (typeof _singletonClient.disconnect === 'function') _singletonClient.disconnect();
            _singletonClient = null;
        }
    } catch (e) {
        console.warn('Error closing singleton redis client', e && e.message ? e.message : e);
    }
}

module.exports = {
    getConfig,
    createRedisClient,
    getRedisClient,
    closeRedisClient,
    _singletonClient,
    raw: config,
};

