#!/usr/bin/env node
require('dotenv').config();
const { createRedisClient, getConfig } = require('../config/redis/redis_config');

(async function main() {
    console.log('Debug: Redis connection test');
    console.log('Using config:', getConfig());

    let client;
    try {
        client = await createRedisClient();
        if (!client) {
            console.error('Failed to create redis client (returned null)');
            process.exitCode = 2;
            return;
        }

        const testKey = `debug:redis:test:${Date.now()}`;
        const payload = { ts: new Date().toISOString(), pid: process.pid, note: 'test' };

        console.log('Attempting HSET with object ->', payload);
        // node-redis supports hSet(key, object)
        const hsetResult = await client.hSet(testKey, payload);
        console.log('hSet result:', hsetResult);

        const all = await client.hGetAll(testKey);
        console.log('hGetAll result:', all);

        if (all && all.data) {
            try { console.log('Parsed data field:', JSON.parse(all.data)); } catch (e) { /* ignore */ }
        }

        // Clean up
        await client.del(testKey);
        console.log('Deleted test key, closing client...');

        await client.quit();
        console.log('Redis test completed successfully.');
        process.exitCode = 0;
    } catch (err) {
        console.error('Redis test failed:', err && err.message ? err.message : err);
        if (client) {
            try { await client.quit(); } catch (e) { /* ignore */ }
        }
        process.exitCode = 1;
    }
})();
