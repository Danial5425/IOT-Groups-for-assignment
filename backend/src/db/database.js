/**
 * AquaNet SQLite Database
 * Stores sensor readings, node registry, alerts
 */

const Database = require("better-sqlite3");
const path = require("path");
const fs = require("fs");

class AquaNetDB {
    constructor(dbPath) {
        const dir = path.dirname(dbPath);
        if (!fs.existsSync(dir)) fs.mkdirSync(dir, { recursive: true });

        this.db = new Database(dbPath);
        this.db.pragma("journal_mode = WAL");
        this.init();
    }

    init() {
        this.db.exec(`
            CREATE TABLE IF NOT EXISTS nodes (
                node_id TEXT PRIMARY KEY,
                mac TEXT,
                ip TEXT,
                firmware_version TEXT,
                status TEXT DEFAULT 'offline',
                last_seen INTEGER,
                registered_at INTEGER
            );

            CREATE TABLE IF NOT EXISTS sensor_readings (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                node_id TEXT NOT NULL,
                timestamp INTEGER NOT NULL,
                ph REAL,
                ec REAL,
                gas REAL,
                air_temp REAL,
                humidity REAL,
                water_temp REAL,
                wqi REAL,
                wqi_level TEXT,
                motor_status TEXT,
                FOREIGN KEY (node_id) REFERENCES nodes(node_id)
            );

            CREATE TABLE IF NOT EXISTS alerts (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                node_id TEXT NOT NULL,
                timestamp INTEGER NOT NULL,
                level TEXT NOT NULL,
                message TEXT,
                wqi REAL,
                acknowledged INTEGER DEFAULT 0
            );

            CREATE INDEX IF NOT EXISTS idx_readings_node_time
                ON sensor_readings(node_id, timestamp);
            CREATE INDEX IF NOT EXISTS idx_alerts_node
                ON alerts(node_id, timestamp);
        `);

        console.log("[DB] Database initialized");
    }

    // --- Node Registry ---
    registerNode(data) {
        const stmt = this.db.prepare(`
            INSERT INTO nodes (node_id, mac, ip, firmware_version, status, last_seen, registered_at)
            VALUES (?, ?, ?, ?, 'online', ?, ?)
            ON CONFLICT(node_id) DO UPDATE SET
                mac = excluded.mac,
                ip = excluded.ip,
                firmware_version = excluded.firmware_version,
                status = 'online',
                last_seen = excluded.last_seen
        `);
        const now = Date.now();
        stmt.run(data.node_id, data.mac, data.ip, data.firmware_version, now, now);
    }

    setNodeStatus(nodeId, status) {
        this.db.prepare("UPDATE nodes SET status = ?, last_seen = ? WHERE node_id = ?")
            .run(status, Date.now(), nodeId);
    }

    getNodes() {
        return this.db.prepare("SELECT * FROM nodes ORDER BY registered_at").all();
    }

    // --- Sensor Readings ---
    insertReading(nodeId, data) {
        const stmt = this.db.prepare(`
            INSERT INTO sensor_readings
            (node_id, timestamp, ph, ec, gas, air_temp, humidity, water_temp, wqi, wqi_level, motor_status)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        `);
        stmt.run(
            nodeId, Date.now(),
            data.ph, data.ec, data.gas,
            data.airTemp, data.humidity, data.waterTemp,
            data.wqi, data.wqiLevel, data.motorStatus
        );
    }

    getReadings(nodeId, limit = 100) {
        return this.db.prepare(
            "SELECT * FROM sensor_readings WHERE node_id = ? ORDER BY timestamp DESC LIMIT ?"
        ).all(nodeId, limit);
    }

    getLatestReading(nodeId) {
        return this.db.prepare(
            "SELECT * FROM sensor_readings WHERE node_id = ? ORDER BY timestamp DESC LIMIT 1"
        ).get(nodeId);
    }

    // --- Alerts ---
    insertAlert(nodeId, level, message, wqi) {
        this.db.prepare(
            "INSERT INTO alerts (node_id, timestamp, level, message, wqi) VALUES (?, ?, ?, ?, ?)"
        ).run(nodeId, Date.now(), level, message, wqi);
    }

    getAlerts(limit = 50) {
        return this.db.prepare(
            "SELECT * FROM alerts ORDER BY timestamp DESC LIMIT ?"
        ).all(limit);
    }

    acknowledgeAlert(alertId) {
        this.db.prepare("UPDATE alerts SET acknowledged = 1 WHERE id = ?").run(alertId);
    }

    // --- Export ---
    getReadingsCSV(nodeId, from, to) {
        return this.db.prepare(
            "SELECT * FROM sensor_readings WHERE node_id = ? AND timestamp BETWEEN ? AND ? ORDER BY timestamp"
        ).all(nodeId, from, to);
    }

    close() {
        this.db.close();
    }
}

module.exports = AquaNetDB;
