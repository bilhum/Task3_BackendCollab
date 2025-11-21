const express = require("express");
const { PrismaClient } = require("@prisma/client");

const app = express();
const prisma = new PrismaClient();

app.use(express.json());

app.post("/logs", async (req, res) => {
  try {
    const { source, data } = req.body;

    let saved;

    if (source === "serial") {
      // Simpan ke tabel SerialLog
      saved = await prisma.serialLog.create({
        data: {
          deviceId: data.device_id ?? null,
          payload: data
        }
      });

    } else if (source === "esp32/log") {
      // Simpan ke tabel ESP32
      saved = await prisma.mqttDevice1Log.create({
        data: {
          topic: source,
          payload: data
        }
      });

    } else if (source === "raspi/log") {
      // Simpan ke tabel Raspberry Pi
      saved = await prisma.mqttDevice2Log.create({
        data: {
          topic: source,
          payload: data
        }
      });

    } else {
      return res.status(400).json({ error: "Unknown source" });
    }

    res.json(saved);

  } catch (err) {
    console.error("API ERROR:", err);
    res.status(500).json({ error: err.message });
  }
});

app.listen(3000, () => {
  console.log("Server berjalan pada port 3000");
});
