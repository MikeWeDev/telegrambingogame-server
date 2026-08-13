require("dotenv").config();

const http = require("http");
const express = require("express");
const cors = require("cors");
const mongoose = require("mongoose");
const { Server } = require("socket.io");
const { createClient } = require("redis");
const { createAdapter: createRedisAdapter } = require("@socket.io/redis-adapter");

// Application Imports
const connectDB          = require("./config/db");
const userRoutes         = require("./routes/userRoutes");
const gameRoutes         = require("./routes/gameRoutes");
const topPlayers         = require("./routes/topPlayers");
const historyRoutes      = require("./routes/history");
const walletRoute        = require("./routes/wallet");
const profileRoutes      = require("./routes/profile");
const smsRoutes          = require("./routes/smsWebhook");
const adminRoutes        = require("./routes/admin");
const registerGameSocket = require("./sockets/gameSocket");
const GameControl        = require("./models/GameControl");
const resetGame          = require("./utils/resetGame");
const { queueUserUpdate, cleanupBatchQueue } = require("./utils/emitBatcher");
const { resetRound }     = require("./utils/resetRound");

// ── Env validation ────────────────────────────────────────────────────────────
const REQUIRED_ENV = ["REDIS_URL", "MONGODB_URI", "TELEGRAM_BOT_TOKEN"];
for (const key of REQUIRED_ENV) {
    if (!process.env[key]) {
        console.error(`Missing required env: ${key}`);
        process.exit(1);
    }
}

// Set up logger early (Redis will be attached later)
const logger = require("./utils/logger");
process.on("uncaughtException",  err => logger.fatal("uncaughtException", err));
process.on("unhandledRejection", err => logger.error("unhandledRejection", err));

const app        = express();
const httpServer = http.createServer();

app.use(express.json());
app.use(express.urlencoded({ extended: true }));

const allowedOrigins = [
    "http://localhost:5173",
    "https://frontendbingo.netlify.app",
    process.env.FRONTEND_URL
].filter(Boolean);

app.use(cors({
    origin: allowedOrigins,
    credentials: true
}));

app.use(express.static(__dirname + '/public'));

let pubClient, subClient, redisClient, eventSubscriber, lazyRedis;

app.use("/health", require("./routes/health")(
    { ping: async () => { if (lazyRedis) return lazyRedis.ping(); throw new Error("Redis not ready"); } },
    mongoose
));

const gameState = {};

// Attach express to the http server
httpServer.on("request", (req, res) => {
    if (req.url.startsWith("/socket.io/")) return;
    app(req, res);
});

connectDB();

mongoose.connection.on("connected", async () => {
    console.log(`[SERVER] Applying MongoDB indexes`);
    await GameControl.createIndexes().catch(err =>
        logger.error("MongoDB index creation failed", err)
    );

    const redisOptions = {
        url: process.env.REDIS_URL,
        socket: {
            reconnectStrategy: (retries) => Math.min(retries * 200, 3000),
            keepAlive:         30000,
            tls: process.env.REDIS_URL.startsWith("rediss://") ? {} : undefined,
        },
    };

    // ── Redis connections ────────────────────────────────────────────────
    // pubClient + subClient: Socket.IO Redis adapter (required pair)
    // redisClient: all general Redis operations (passed to all handlers)
    // eventSubscriber: dedicated connection for game-events SUBSCRIBE
    pubClient       = createClient(redisOptions);
    subClient       = pubClient.duplicate();
    redisClient     = createClient(redisOptions);
    eventSubscriber = pubClient.duplicate();

    try {
        await Promise.all([
            pubClient.connect(),
            subClient.connect(),
            redisClient.connect(),
            eventSubscriber.connect(),
        ]);

        lazyRedis = redisClient;
        app.locals.redisClient = redisClient;
        logger.setRedis(redisClient);
        logger.info('Redis connected and logger initialized');
        console.log(`[SERVER] Redis connected`);

        // Switch HTTP rate limiters to Redis-backed
        const { initRateLimiters } = require("./rate-limit/Limiter");
        initRateLimiters(redisClient);

        const io = new Server(httpServer, {
            cors: {
                origin: allowedOrigins,
                methods: ["GET", "POST"],
                credentials: true,
            },
            pingInterval:      10000,
            pingTimeout:       5000,
            transports:        ["websocket", "polling"], // Allow polling fallback for cloud hosting handshakes
            allowUpgrades:     true,
            perMessageDeflate: false,
            maxHttpBufferSize: 1e6,
            connectTimeout:    10000,
        });

        // Redis adapter for cross-instance room broadcasts
        io.adapter(createRedisAdapter(pubClient, subClient));

        console.log(`[SERVER] Redis Adapters attached`);

        // ── game-events subscriber ────────────────────────────────────
        await eventSubscriber.subscribe("game-events", async (message) => {
            try {
                const data      = JSON.parse(message);
                const strGameId = String(data.gameId);

                switch (data.event) {
                    case "countdownTick":
                        io.to(strGameId).emit("countdownTick", { countdown: data.countdown });
                        break;
                    case "numberDrawn":
                        io.to(strGameId).emit("numberDrawn", {
                            number:           data.number,
                            label:            data.label,
                            callNumberLength: data.callNumberLength,
                        });
                        break;
                    case "gameStart":
                        io.to(strGameId).emit("gameStart", { gameId: strGameId });
                        break;
                    case "gameNotStarted":
                        io.to(strGameId).emit("gameNotStarted", { message: data.message });
                        break;
                    case "batchCardsUpdated":
                        io.to(strGameId).emit("batchCardsUpdated", { updates: data.updates });
                        break;
                    case "gameEnd":
                        io.to(strGameId).emit("gameEnd", { gameId: strGameId });
                        try {
                            await resetRound(strGameId, data.gameSessionId, null, io, gameState, redisClient);
                        } catch (err) {
                            console.error(`[EVENT] gameEnd reset failed:`, err);
                        }
                        break;
                    case "gameDetails":
                        io.to(strGameId).emit("gameDetails", data);
                        break;
                    case "gameCardResetOngameStart":
                        io.to(strGameId).emit("gameCardResetOngameStart");
                        break;
                    case "winnerConfirmed":
                        io.to(strGameId).emit("winnerConfirmed", data.winnerInfo || {});
                        break;
                    case "socketsLeave":
                        io.in(strGameId).socketsLeave(strGameId);
                        break;
                    case "playerCountUpdate":
                        io.to(strGameId).emit("playerCountUpdate", {
                            gameId:      strGameId,
                            playerCount: data.playerCount,
                        });
                        break;
                    case "checkAndReset": {
                        const sessionId = data.gameSessionId || await redisClient.get(`gameSessionId:${strGameId}`);
                        if (sessionId) {
                            const [roomCount, sessionCount] = await Promise.all([
                                redisClient.sCard(`gameRooms:${strGameId}`),
                                redisClient.sCard(`gameSessions:${strGameId}`),
                            ]);
                            if (roomCount === 0 && sessionCount === 0) {
                                await resetRound(strGameId, sessionId, null, io, gameState, redisClient);
                            }
                        }
                        break;
                    }
                    case "gameReset":
                        io.to(strGameId).emit("gameReset", {});
                        break;
                    case "cardsReleased": {
                        const ownerId     = String(data.releasedBy || data.telegramId);
                        const releasedIds = Array.isArray(data.cardIds)
                            ? data.cardIds.map(id => Number(id))
                            : [Number(data.cardId || data.cardIds)].filter(id => !isNaN(id));
                        if (releasedIds.length > 0) {
                            queueUserUpdate(strGameId, ownerId, [], releasedIds, io, redisClient);
                        }
                        break;
                    }
                    case "fullGameReset":
                        try {
                            cleanupBatchQueue(strGameId);
                            await resetGame(strGameId, data.gameSessionId, io, gameState, redisClient);
                        } catch (err) {
                            console.error(`❌ fullGameReset failed:`, err);
                        }
                        break;
                    default:
                        console.warn(`[EVENT] Unhandled: ${data.event}`);
                }
            } catch (err) {
                console.error("❌ game-events error:", err);
            }
        });
        console.log(`[SERVER] Subscribed to game-events channel`);

        // ── API routes ────────────────────────────────────────────────
        app.use("/api/users",   userRoutes(redisClient));
        app.use("/api/games",   gameRoutes(redisClient));
        app.use("/api/Score",   topPlayers);
        app.use("/api/history", historyRoutes);
        app.use("/api/wallet",  walletRoute);
        app.use("/api/profile", profileRoutes);
        app.use("/api",         smsRoutes);
        app.use("/api/admin",   adminRoutes);
        app.get("/", (req, res) => res.send("Bingo Bot API 🚀"));

        // ── Socket handlers ───────────────────────────────────────────
        registerGameSocket(io, redisClient);

        // Prevent MaxListenersExceededWarning from many sockets on one io instance
        io.sockets.setMaxListeners(0);

        const PORT = process.env.PORT || 10000;
        httpServer.listen(PORT, () => {
            logger.info(`Server listening`, { port: PORT });
            console.log(`🚀 Server listening on port ${PORT}`);
        });

    } catch (err) {
        console.error(`[SERVER] Startup failed:`, err);
        process.exit(1);
    }
});

mongoose.connection.on("error", err => {
    logger.error("Mongoose connection error", err);
});

// ── Graceful shutdown ─────────────────────────────────────────────────────
async function gracefulShutdown(signal) {
    logger.info(`Shutting down (${signal})`);
    console.log(`[SERVER] ${signal} — shutting down`);
    httpServer.close(async () => {
        await Promise.all([
            pubClient?.quit().catch(() => {}),
            subClient?.quit().catch(() => {}),
            redisClient?.quit().catch(() => {}),
            eventSubscriber?.quit().catch(() => {}),
        ]);
        await mongoose.connection.close().catch(() => {});
        process.exit(0);
    });
    setTimeout(() => process.exit(1), 15000);
}

process.on("SIGTERM", () => gracefulShutdown("SIGTERM"));
process.on("SIGINT",  () => gracefulShutdown("SIGINT"));