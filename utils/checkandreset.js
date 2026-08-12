// utils/checkandreset.js
const resetGame = require("./resetGame");
const GameControl = require("../models/GameControl");
const { resetRound } = require("./resetRound");
const { getGameRoomsKey, getGamePlayersKey, getGameActiveKey, getCountdownKey } = require("./redisKeys");

async function checkAndResetIfEmpty(gameId, GameSessionId, telegramId, socket, io, redis, state) {
    const strGameId = String(gameId);
    const strGameSessionId = String(GameSessionId);
    const gameRoomsRedisKey = getGameRoomsKey(strGameId);
    const gamePlayersRedisKey = getGamePlayersKey(strGameId);
    console.log(`🔍 Check and reset game ${strGameId}`);

    const currentPlayersInRoom = (await redis.sCard(gameRoomsRedisKey)) || 0;
    const totalPlayersOverall = (await redis.sCard(gamePlayersRedisKey)) || 0;
    console.log("currentPlayersInRoom", currentPlayersInRoom);
    console.log("total players", totalPlayersOverall);

    console.log(`[RESET CHECK] Game ${strGameId}: Players in current round: ${currentPlayersInRoom}, Total players in game instance: ${totalPlayersOverall}`);

    // ── FIX: Check if the game has actually started before resetting everything ──
    // If the game is still in lobby/countdown phase, we should NOT reset all cards
    // via resetRound when other players are still present and only 1 player left.
    // Only trigger a full reset if the game was actively running or if ALL players
    // have abandoned (totalPlayersOverall === 0).
    const [gameActiveInRedis, gameControlDoc, countdownVal] = await Promise.all([
        redis.get(getGameActiveKey(strGameId)),
        GameControl.findOne({ GameSessionId: strGameSessionId }).select('isActive endedAt').lean(),
        redis.get(getCountdownKey(strGameId)),
    ]);

    const isGameActuallyStarted = gameControlDoc?.isActive === true && gameControlDoc?.endedAt == null;
    const isGameActiveInRedis = gameActiveInRedis === "true";
    const isCountdownRunning = countdownVal !== null && Number(countdownVal) > 0;

    // Scenario 1: Game was actively running and no players left in the room
    // (round ended due to abandonment DURING an active game)
    if (currentPlayersInRoom === 0 && (isGameActuallyStarted || isGameActiveInRedis)) {
        console.log(`🛑 Game ${strGameId} was active but all players left. Triggering round reset.`);
        await resetRound(strGameId, GameSessionId, socket, io, state, redis);
        return true;
    }

    // Scenario 2: Game was in countdown and all players left — cancel countdown, reset
    if (currentPlayersInRoom === 0 && isCountdownRunning) {
        console.log(`🛑 Game ${strGameId} was in countdown but all players left. Cancelling countdown.`);
        await resetRound(strGameId, GameSessionId, socket, io, state, redis);
        return true;
    }

    // Scenario 3: No players left in the entire game instance (full game abandonment
    // during lobby — game never started). Only clean up, don't record history.
    if (totalPlayersOverall === 0 && currentPlayersInRoom === 0) {
        console.log(`🧹 No players left in game instance ${strGameId}. Cleaning up lobby state...`);
        try {
            await GameControl.findOneAndUpdate(
                { GameSessionId: strGameSessionId },
                { $set: { isActive: false, totalCards: 0, prizeAmount: 0, players: [], endedAt: new Date() } }
            );
            console.log(`✅ GameControl for game ${strGameId} has been reset in DB.`);
        } catch (err) {
            console.error(`❌ Error updating GameControl for game ${strGameId}:`, err);
        }

        await resetGame(strGameId, strGameSessionId, io, state, redis);

        io.to(strGameId).emit("gameEnded", { gameId: strGameId, message: "Game has ended due to all players leaving." });
        return true;
    }

    // Scenario 4: Players still remain — game continues, just broadcast updated count
    console.log(`🟢 Game ${strGameId} continues with ${totalPlayersOverall} total players.`);
    io.to(strGameId).emit("gameid", { gameId: strGameId, numberOfPlayers: totalPlayersOverall });
    return false;
}

module.exports = { checkAndResetIfEmpty };
