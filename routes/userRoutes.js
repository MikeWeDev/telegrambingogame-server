const express = require("express");
const User = require("../models/user");

module.exports = (redisClient) => {
    const router = express.Router();

    router.get("/", (req, res) => {
        res.json({ message: "Users route is connected" });
    });


 router.get("/getUser", async (req, res) => {
    const { telegramId } = req.query;
    if (!telegramId) return res.status(400).json({ error: "Missing telegramId" });

    const telegramIdNum = Number(telegramId);
    const cacheKey      = `userData:${telegramId}`; // ONE key for all user data

    try {
        // Single Redis GET — no flickering
        const cached = await redisClient.get(cacheKey);
        if (cached) {
            res.set("Cache-Control", "private, max-age=30");
            return res.json({ ...JSON.parse(cached), source: "redis" });
        }

        // Cache miss — fetch from DB once
        const user = await User.findOne({ telegramId: telegramIdNum })
            .select("balance bonus_balance username")
            .lean();

        if (!user) return res.status(404).json({ error: "User not found" });

        const userData = {
            balance:       user.balance,
            bonus_balance: user.bonus_balance,
            username:      user.username || null,
        };

        // Cache for 10 minutes — refreshed on every balance change
        await redisClient.set(cacheKey, JSON.stringify(userData), { EX: 600 });

        res.set("Cache-Control", "private, max-age=30");
        return res.json({ ...userData, source: "db" });

    } catch (err) {
        console.error("❌ getUser error:", err);
        return res.status(500).json({ error: "Server error" });
    }
});

    return router;
};
