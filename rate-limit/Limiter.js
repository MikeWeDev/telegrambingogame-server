// rate-limit/Limiter.js
// HTTP rate limiting removed — was causing 429 errors even for single users.
// The socket-level rate limiters (checkWinner, cardSelected, userJoinedGame,
// gameCount) already protect all critical game paths with Redis-backed Lua scripts.
module.exports = {
    initRateLimiters: () => {},
    userRateLimiter: () => ({ consume: async () => ({}) }),
    globalRateLimiter: () => ({ consume: async () => ({}) }),
};
