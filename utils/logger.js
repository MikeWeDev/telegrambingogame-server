/**
 * Structured logger that stores recent logs in Redis for the admin dashboard.
 * Falls back to console if Redis is not yet connected.
 *
 * Usage:
 *   const logger = require('./utils/logger');
 *   logger.info('Game started', { gameId: '123' });
 *   logger.error('Redis connection failed', err);
 *   logger.warn('High memory usage', { mem: process.memoryUsage() });
 */

const LOG_KEY = 'admin:logs';
const MAX_LOGS = 2000;           // keep last N entries in Redis
const LOG_TTL = 48 * 3600;       // 48 hours

let _redis = null;

function setRedis(client) {
    _redis = client;
}

function _ts() { return Date.now(); }

function _levelPriority(level) {
    const m = { debug: 0, info: 1, warn: 2, error: 3, fatal: 4 };
    return m[level] ?? 1;
}

/**
 * Store a log entry.
 * @param {'debug'|'info'|'warn'|'error'|'fatal'} level
 * @param {string} message
 * @param {object} [meta]  – any extra context (error, gameId, userId, etc.)
 */
async function log(level, message, meta) {
    const entry = {
        ts: _ts(),
        level,
        message,
        meta: meta ? safeStringify(meta) : null,
        pid: process.pid,
    };

    // Always print to console
    const prefix = `[${level.toUpperCase()}][PID ${entry.pid}]`;
    if (level === 'error' || level === 'fatal') {
        console.error(prefix, message, meta || '');
    } else if (level === 'warn') {
        console.warn(prefix, message, meta || '');
    } else {
        console.log(prefix, message, meta || '');
    }

    // Store in Redis if available
    if (_redis) {
        try {
            const json = JSON.stringify(entry);
            await _redis.rPush(LOG_KEY, json);
            await _redis.lTrim(LOG_KEY, -MAX_LOGS, -1);
            await _redis.expire(LOG_KEY, LOG_TTL);
        } catch (e) {
            // Don't let logging failures crash the app
            console.error('[LOGGER] Redis write failed:', e.message);
        }
    }
}

function safeStringify(obj) {
    try {
        if (obj instanceof Error) {
            return JSON.stringify({ message: obj.message, stack: obj.stack, name: obj.name });
        }
        return JSON.stringify(obj);
    } catch {
        return String(obj);
    }
}

// Convenience methods
const logger = {
    setRedis,
    debug: (msg, meta) => log('debug', msg, meta),
    info:  (msg, meta) => log('info',  msg, meta),
    warn:  (msg, msgMeta) => log('warn',  msg, msgMeta),
    error: (msg, errOrMeta) => {
        if (errOrMeta instanceof Error) {
            log('error', msg, { message: errOrMeta.message, stack: errOrMeta.stack });
        } else {
            log('error', msg, errOrMeta);
        }
    },
    fatal: (msg, errOrMeta) => {
        if (errOrMeta instanceof Error) {
            log('fatal', msg, { message: errOrMeta.message, stack: errOrMeta.stack });
        } else {
            log('fatal', msg, errOrMeta);
        }
    },
    // Expose for the admin endpoint
    _levelPriority,
};

module.exports = logger;
