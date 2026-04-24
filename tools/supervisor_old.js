#!/usr/bin/env node
const { spawn } = require('child_process');
const path = require('path');
const fs = require('fs');

// Simple supervisor wrapper
// Usage:
//  node supervisor.js [path/to/target.exe] [arg1 arg2 ...]
// or set env SUPERVISE_TARGET and SUPERVISE_ARGS
// By default the supervisor will look for the built EXE under `../dist/realtime/`.

// When packaged via pkg, prefer resolving the default target relative to the packaged executable
const pkgExecParent = (process && process.pkg) ? path.dirname(process.execPath) : null;
const DEFAULT_TARGET = process.env.SUPERVISE_TARGET || (pkgExecParent ? path.join(pkgExecParent, 'realtime.exe') : path.join(__dirname, '..', 'dist', 'realtime', 'realtime.exe'));
const ARGS = (process.env.SUPERVISE_ARGS && process.env.SUPERVISE_ARGS.split(' ')) || process.argv.slice(2).slice(1);
let TARGET = process.env.SUPERVISE_TARGET || process.argv[2] || DEFAULT_TARGET;
// Default working dir is the dist/realtime folder next to the repo root (where the exe lives)
const DEFAULT_CWD = path.join(__dirname, '..', 'dist', 'realtime');
let CWD = process.env.SUPERVISE_CWD || (path.dirname(TARGET) !== '.' ? path.dirname(TARGET) : DEFAULT_CWD) || process.cwd();

// Policy
const MAX_RESTARTS = parseInt(process.env.SUPERVISE_MAX_RESTARTS || '10', 10); // max restarts in window
const WINDOW_MS = parseInt(process.env.SUPERVISE_WINDOW_MS || String(60 * 1000), 10); // sliding window
const BASE_BACKOFF_MS = parseInt(process.env.SUPERVISE_BACKOFF_MS || '1000', 10);
const MAX_BACKOFF_MS = parseInt(process.env.SUPERVISE_MAX_BACKOFF_MS || String(60 * 1000), 10);

let child = null;
let restarting = false;
let restartTimestamps = [];
let consecutiveFailures = 0;

function now() { return Date.now(); }

function safePrefixOutput(prefix, chunk) {
    const lines = String(chunk).split(/\r?\n/);
    for (let i = 0; i < lines.length; i++) {
        if (!lines[i]) continue;
        process.stdout.write(`${prefix} ${lines[i]}\n`);
    }
}

function spawnChild() {
    const spawnArgs = ARGS || [];
    console.log(`[supervisor] Spawning target: ${TARGET} ${spawnArgs.join(' ')} (cwd=${CWD})`);
    try {
        child = spawn(TARGET, spawnArgs, {
            cwd: CWD,
            env: Object.assign({}, process.env),
            stdio: ['ignore', 'pipe', 'pipe']
        });
    } catch (err) {
        console.error(`[supervisor] spawn() failed: ${err && err.message}`);
        scheduleRestart();
        return;
    }

    const startedAt = now();

    const prefix = `[child:${child.pid}]`;
    if (child.stdout) child.stdout.on('data', d => safePrefixOutput(prefix, d));
    if (child.stderr) child.stderr.on('data', d => safePrefixOutput(prefix + ' ERR', d));

    child.on('exit', (code, signal) => {
        const duration = now() - startedAt;
        console.warn(`[supervisor] child exited pid=${child.pid} code=${code} signal=${signal} ran=${duration}ms`);
        child = null;

        // record restart timestamp
        restartTimestamps.push(now());
        // trim old timestamps beyond window
        const cutoff = now() - WINDOW_MS;
        restartTimestamps = restartTimestamps.filter(t => t >= cutoff);

        if (code === 0) {
            // clean exit -> reset counters
            consecutiveFailures = 0;
            restarting = false;
            console.log('[supervisor] child exited cleanly');
            // do not auto-restart clean exits by default
            process.exit(0);
            return;
        }

        consecutiveFailures++;

        if (restartTimestamps.length > MAX_RESTARTS) {
            console.error(`[supervisor] Too many restarts (${restartTimestamps.length}) in ${WINDOW_MS}ms window. Giving up.`);
            // Keep process alive but stop restarting to avoid storm. Exit non-zero so external supervisor can intervene.
            process.exit(1);
            return;
        }

        scheduleRestart(consecutiveFailures);
    });

    child.on('error', (err) => {
        console.error(`[supervisor] child process error: ${err && err.message}`);
    });
}

function scheduleRestart(failureCount = 1) {
    if (restarting) return;
    restarting = true;
    const backoff = Math.min(MAX_BACKOFF_MS, BASE_BACKOFF_MS * Math.pow(2, Math.max(0, failureCount - 1)));
    console.log(`[supervisor] scheduling restart in ${backoff}ms (failureCount=${failureCount})`);
    setTimeout(() => {
        restarting = false;
        console.log('[supervisor] restarting child now');
        spawnChild();
    }, backoff);
}

// Forward signals to child and exit after a timeout
function setupSignalHandlers() {
    const forward = (sig) => {
        console.log(`[supervisor] Received ${sig}, forwarding to child and shutting down`);
        try {
            if (child && !child.killed) {
                try { child.kill(sig); } catch (_) {}
            }
        } catch (e) {
            console.warn('[supervisor] error forwarding signal:', e && e.message);
        }
        // Wait up to 5s for child to exit, then exit
        const WAIT = 5000;
        const t = setTimeout(() => {
            console.log('[supervisor] child did not exit in time, exiting supervisor');
            process.exit(0);
        }, WAIT);
        // if child exits early, clear timer
        if (!child) {
            clearTimeout(t);
            process.exit(0);
        } else {
            child.once('exit', () => { clearTimeout(t); process.exit(0); });
        }
    };

    process.on('SIGINT', () => forward('SIGINT'));
    process.on('SIGTERM', () => forward('SIGTERM'));
}

function findExeInDir(dir) {
    try {
        const files = fs.readdirSync(dir);
        for (const f of files) {
            const low = f.toLowerCase();
            if (low.endsWith('.exe') && (low.includes('realtime') || low.includes('tradingview') || low.includes('realtimeapp'))) {
                return path.join(dir, f);
            }
        }
    } catch (e) {
        // ignore
    }
    return null;
}

function ensureTargetExists() {
    try {
        // runtimeBase: when running as a packaged exe (pkg) __dirname is inside the snapshot
        // use process.execPath parent instead so we search relative to the real executable location
        const runtimeBase = (process && process.pkg) ? path.dirname(process.execPath) : __dirname;

        // Resolve TARGET to absolute path if relative
        if (!path.isAbsolute(TARGET)) {
            // try relative to process.cwd(), then relative to runtimeBase
            let tryPath = path.resolve(process.cwd(), TARGET);
            if (fs.existsSync(tryPath)) {
                TARGET = tryPath;
            } else {
                tryPath = path.resolve(runtimeBase, '..', TARGET);
                if (fs.existsSync(tryPath)) TARGET = tryPath;
            }
        }

        if (fs.existsSync(TARGET)) {
            CWD = process.env.SUPERVISE_CWD || path.dirname(TARGET);
            return;
        }

    // If target not found, check runtimeBase itself (useful when Supervisor.exe sits next to realtime.exe)
    let found = findExeInDir(runtimeBase);
    if (found) { TARGET = found; CWD = path.dirname(found); console.log(`[supervisor] Auto-discovered target in runtime dir: ${TARGET}`); return; }

    // If target still not found, attempt to locate in ancestor dist/realtime directories starting from runtimeBase
    let cur = runtimeBase;
        const root = path.parse(cur).root;
        while (true) {
            const candidate = path.join(cur, 'dist', 'realtime');
            const alt = path.join(cur, 'dist');
            let found = null;
            if (fs.existsSync(candidate)) found = findExeInDir(candidate);
            if (!found && fs.existsSync(alt)) found = findExeInDir(alt);
            if (found) {
                TARGET = found;
                CWD = path.dirname(found);
                console.log(`[supervisor] Auto-discovered target: ${TARGET}`);
                return;
            }
            if (cur === root) break;
            cur = path.dirname(cur);
        }

        // As a last resort, scan runtimeBase parent for any exe matching pattern
        const repoRoot = path.resolve(runtimeBase, '..');
        const distPath = path.join(repoRoot, 'dist', 'realtime');
        if (fs.existsSync(distPath)) {
            const found = findExeInDir(distPath);
            if (found) { TARGET = found; CWD = path.dirname(found); console.log(`[supervisor] Found target in repo dist: ${TARGET}`); return; }
        }

        console.error(`[supervisor] Target not found: ${TARGET}`);
        process.exit(2);
    } catch (e) {
        console.error(`[supervisor] Error checking target: ${e && e.message}`);
        process.exit(3);
    }
}

// Entry
ensureTargetExists();
setupSignalHandlers();
spawnChild();
