/**
 * Admin routes — log viewer + AI analysis
 *
 * GET  /api/admin/logs          – recent logs (filter by level, search, limit)
 * GET  /api/admin/stats         – basic health stats
 * POST /api/admin/analyze       – send logs + question to AI for diagnosis
 *
 * Protected by ADMIN_TOKEN env var (simple bearer-token auth).
 */

const express = require('express');
const router  = express.Router();

// ── Auth middleware ──────────────────────────────────────────────────────────
function requireAdmin(req, res, next) {
    const token = req.headers['x-admin-token'] || req.query.token;
    if (!process.env.ADMIN_TOKEN) {
        return res.status(500).json({ error: 'ADMIN_TOKEN not set on server' });
    }
    if (token !== process.env.ADMIN_TOKEN) {
        return res.status(403).json({ error: 'Invalid admin token' });
    }
    next();
}

// ── GET /api/admin/logs ──────────────────────────────────────────────────────
router.get('/logs', requireAdmin, async (req, res) => {
    const redis = req.app.locals.redisClient;
    if (!redis) return res.status(503).json({ error: 'Redis not connected' });

    try {
        const {
            level,          // debug|info|warn|error|fatal
            search,         // text search in message
            limit = '200',  // max entries to return
            since,          // timestamp ms — only return entries after this
        } = req.query;

        const maxEntries = Math.min(parseInt(limit, 10) || 200, 1000);
        const allRaw = await redis.lRange('admin:logs', -maxEntries, -1);

        let logs = allRaw.map(raw => {
            try { return JSON.parse(raw); } catch { return null; }
        }).filter(Boolean);

        // Filter by minimum level
        if (level) {
            const levels = level.split(',');
            logs = logs.filter(l => levels.includes(l.level));
        }

        // Filter by search text
        if (search) {
            const q = search.toLowerCase();
            logs = logs.filter(l =>
                (l.message && l.message.toLowerCase().includes(q)) ||
                (l.meta && l.meta.toLowerCase().includes(q))
            );
        }

        // Filter by time
        if (since) {
            const sinceTs = parseInt(since, 10);
            if (!isNaN(sinceTs)) {
                logs = logs.filter(l => l.ts >= sinceTs);
            }
        }

        res.json({ count: logs.length, logs });
    } catch (err) {
        res.status(500).json({ error: err.message });
    }
});

// ── GET /api/admin/stats ─────────────────────────────────────────────────────
router.get('/stats', requireAdmin, async (req, res) => {
    const redis = req.app.locals.redisClient;
    const mongoose = require('mongoose');

    try {
        const stats = {
            uptime: process.uptime(),
            memory: process.memoryUsage(),
            pid: process.pid,
            mongoState: mongoose.connection.readyState, // 0=disconnected, 1=connected, 2=connecting, 3=disconnecting
        };

        if (redis) {
            try {
                const info = await redis.info('memory');
                const usedMem = info.match(/used_memory:(\d+)/);
                stats.redisMemory = usedMem ? `${Math.round(parseInt(usedMem[1]) / 1024 / 1024 * 100) / 100} MB` : 'unknown';

                const logCount = await redis.lLen('admin:logs');
                stats.storedLogs = logCount;
            } catch (e) {
                stats.redisError = e.message;
            }
        }

        res.json(stats);
    } catch (err) {
        res.status(500).json({ error: err.message });
    }
});

// ── POST /api/admin/analyze ──────────────────────────────────────────────────
// Sends recent error logs + user question to Claude API for plain-language diagnosis
router.post('/analyze', requireAdmin, async (req, res) => {
    const redis = req.app.locals.redisClient;
    if (!redis) return res.status(503).json({ error: 'Redis not connected' });

    const { question, logCount = 100 } = req.body;
    if (!question) return res.status(400).json({ error: 'Missing "question" field' });

    try {
        // Pull recent error/warn logs
        const raw = await redis.lRange('admin:logs', -logCount, -1);
        const logs = raw.map(r => { try { return JSON.parse(r); } catch { return null; } })
                        .filter(Boolean)
                        .filter(l => l.level === 'error' || l.level === 'fatal' || l.level === 'warn');

        if (logs.length === 0) {
            return res.json({
                answer: '✅ No errors or warnings found in recent logs. The system looks healthy!',
                logsAnalyzed: 0,
            });
        }

        // Format logs for the AI
        const logText = logs.slice(-50).map(l => {
            const time = new Date(l.ts).toISOString();
            return `[${time}] [${l.level.toUpperCase()}] ${l.message}${l.meta ? ' | ' + l.meta : ''}`;
        }).join('\n');

        const systemPrompt = `You are a helpful server administrator assistant for a Bingo game application.
The backend is Node.js with Express, Socket.IO, Redis, and MongoDB.
Your job is to analyze server logs and explain problems in simple, plain English.
Give actionable suggestions. If the logs look normal, say so clearly.
Keep answers concise — 3-5 sentences max unless the problem is complex.`;

        const userMessage = `Here are the recent server logs:\n\n${logText}\n\n---\nQuestion: ${question}`;

        // Call Claude API
        const aiKey = process.env.ANTHROPIC_API_KEY;
        if (!aiKey) {
            return res.status(500).json({ error: 'ANTHROPIC_API_KEY not set. Add it to your .env file.' });
        }

        const response = await fetch('https://api.anthropic.com/v1/messages', {
            method: 'POST',
            headers: {
                'Content-Type': 'application/json',
                'x-api-key': aiKey,
                'anthropic-version': '2023-06-01',
                'anthropic-dangerous-direct-browser-access': 'true',
            },
            body: JSON.stringify({
                model: 'claude-haiku-4-5-20251001',  // fast + cheap for log analysis
                max_tokens: 1024,
                system: systemPrompt,
                messages: [{ role: 'user', content: userMessage }],
            }),
        });

        if (!response.ok) {
            const errText = await response.text();
            return res.status(500).json({ error: `AI API error: ${errText}` });
        }

        const data = await response.json();
        const answer = data.content?.[0]?.text || 'AI returned an empty response.';

        res.json({
            answer,
            logsAnalyzed: logs.length,
            model: 'claude-haiku-4-5',
        });

    } catch (err) {
        res.status(500).json({ error: err.message });
    }
});

module.exports = router;
