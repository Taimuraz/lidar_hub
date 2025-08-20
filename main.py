import asyncio
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
import aio_pika
from lidar_manager import LidarManager

app = FastAPI()
lidar_manager = LidarManager()

RABBITMQ_URL = "amqp://guest:guest@localhost/"
PUBLISH_INTERVAL = 0.1  # секунды между публикациями

# WebSocket endpoint для лидаров
@app.websocket("/ws/lidar/{lidar_name}")
async def lidar_ws(websocket: WebSocket, lidar_name: str):
    await websocket.accept()
    await lidar_manager.register_lidar(lidar_name)
    try:
        async with aio_pika.connect_robust(RABBITMQ_URL) as connection:
            channel = await connection.channel()
            while True:
                data = await websocket.receive_bytes()
                await lidar_manager.update_data(lidar_name, data)
                # Публикуем в RabbitMQ
                await channel.default_exchange.publish(
                    aio_pika.Message(body=data),
                    routing_key=f"lidar.{lidar_name}"
                )
    except WebSocketDisconnect:
        await lidar_manager.set_offline(lidar_name, error="Disconnected")
    except Exception as e:
        await lidar_manager.set_offline(lidar_name, error=str(e))

# Endpoint для проверки статуса всех лидаров
@app.get("/status")
async def status():
    return await lidar_manager.get_status()
