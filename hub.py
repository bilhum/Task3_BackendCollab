import asyncio
import json
import serial
import aiohttp
from aiomqtt import Client
from config import BROKER, PORT, TOPICS, SERIAL_PORT, BAUD_RATE

API_URL = "http://localhost:3000/logs"

async def send_to_api(payload):
    async with aiohttp.ClientSession() as session:
        try:
            async with session.post(API_URL, json=payload) as res:
                if res.status == 200:
                    print("[API] Saved:", await res.json())
                else:
                    print("[API] Failed:", res.status, await res.text())
        except Exception as e:
            print("[API] Error:", e)


class SerialReader:
    def __init__(self, port, baud):
        self.port = port
        self.baud = baud
        self.ser = None

    async def start(self):
        try:
            self.ser = serial.Serial(self.port, self.baud, timeout=1)
            print(f"[Serial] Connected to {self.port}")

            while True:
                line = self.ser.readline().decode(errors="ignore").strip()
                if not line:
                    await asyncio.sleep(0.05)
                    continue

                try:
                    data = json.loads(line)
                    print("[Serial Data]", data)

                    await send_to_api({
                        "source": "serial",
                        "data": data
                    })

                except json.JSONDecodeError:
                    print("[Serial] Invalid JSON:", line)

                await asyncio.sleep(0.05)

        except serial.SerialException as e:
            print("[Serial] Error:", e)


class MQTTReader:
    def __init__(self, broker, port, topics):
        self.broker = broker
        self.port = port
        self.topics = topics

    async def start(self):
        try:
            async with Client(self.broker, self.port) as client:
                messages = client.messages

                for topic in self.topics:
                    await client.subscribe(topic)
                    print(f"[MQTT] Subscribed to {topic}")

                async for message in messages:
                    try:
                        payload = json.loads(message.payload.decode())
                        print(f"[MQTT Data] {message.topic}: {payload}")

                        await send_to_api({
                            "source": str(message.topic),  # FIX
                            "data": payload
                        })

                    except json.JSONDecodeError:
                        print(f"[MQTT] Invalid JSON on {message.topic}")

        except Exception as e:
            print("[MQTT] Connection error:", e)


async def main():
    serial_task = SerialReader(SERIAL_PORT, BAUD_RATE)
    mqtt_task = MQTTReader(BROKER, PORT, TOPICS)

    await asyncio.gather(
        serial_task.start(),
        mqtt_task.start(),
    )

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\n[Hub] Stopped manually.")
