const mongoose = require("mongoose");

const mongoUri = process.env.MONGODB_URI;

console.log("Mongo URI loaded:", mongoUri);

const connectDB = async () => {
    try {
        if (!mongoUri) {
            throw new Error("MONGODB_URI is not defined in environment variables");
        }

        await mongoose.connect(mongoUri);

        console.log("✅ MongoDB connected successfully");
    } catch (err) {
        console.error("❌ MongoDB connection error:", err.message);
        process.exit(1);
    }
};

module.exports = connectDB;