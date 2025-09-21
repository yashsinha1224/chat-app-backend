from fastapi import FastAPI, WebSocket
from fastapi.middleware.cors import CORSMiddleware
import asyncio
from typing import Dict, List
import json
from websockets.exceptions import ConnectionClosed
from database import database as db 
from pydantic import BaseModel
from typing import Optional
import uuid

app = FastAPI()

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],  
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

active_connections: Dict[str, List[WebSocket]] = {}

class Room(BaseModel):
    name: str
    roomid: Optional[str] = None

class Message(BaseModel):
    room_id: str
    message: str

@app.websocket("/messages/{room_id}")
async def websocket_endpoint(room_id: str, websocket: WebSocket):
    if db.database is None:
        await websocket.close()
        return
        
    room = await db.database["Rooms"].find_one({"roomid": room_id})
    if not room:
        await websocket.close()
        return

    if room_id not in active_connections:
        active_connections[room_id] = []
    active_connections[room_id].append(websocket)

    try:
        await websocket.accept()

        while True:
            message = await websocket.receive_text()

            message_data = {
                "room_id": room_id,
                "message": message,
            }
            json_message = json.dumps(message_data)

            connections_to_remove = []
            for connection in active_connections[room_id]:
                try:
                    await connection.send_text(json_message)
                except ConnectionClosed:
                    connections_to_remove.append(connection)
                except Exception:
                    connections_to_remove.append(connection)
            
            for conn in connections_to_remove:
                if conn in active_connections[room_id]:
                    active_connections[room_id].remove(conn)

    except ConnectionClosed:
        pass
    except Exception:
        pass
    finally:
        # Clean up: remove the connection from active connections
        if room_id in active_connections and websocket in active_connections[room_id]:
            active_connections[room_id].remove(websocket)
            if not active_connections[room_id]:  # Remove empty room list
                del active_connections[room_id]

@app.post('/rooms')
async def create_room_handler(room: Room):
    try:
        room_dict = room.dict()
        if not room_dict.get('roomid'):
            room_dict['roomid'] = str(uuid.uuid4())
        
        await db.database["Rooms"].insert_one(room_dict)
        return {"message": f'Room Id: {room_dict["roomid"]} is created'}
    except Exception as e:
        return {"error": f"Error creating room: {str(e)}"}

@app.get("/rooms/{room_id}")
async def get_room_handler(room_id: str):
    try:
        room = await db.database["Rooms"].find_one({"roomid": room_id})
        if room:
            return {"id": room["roomid"], "name": room["name"]}
        return {"message": "Room not found"}
    except Exception as e:
        return {"error": f"Error fetching room: {str(e)}"}
    
@app.get('/')
async def root():
    return {"message": "Welcome to the Chat Application API"}

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)