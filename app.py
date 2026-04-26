import asyncio
import json
import logging
import uuid
from contextlib import suppress
from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict, Optional, Set

import asyncssh
from aiohttp import WSMsgType, web


logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)
BASE_DIR = Path(__file__).parent


@dataclass
class SSHSession:
    session_id: str
    ws: web.WebSocketResponse
    conn: Optional[asyncssh.SSHClientConnection] = None
    process: Optional[asyncssh.SSHClientProcess] = None
    stream_tasks: list = field(default_factory=list)
    connected: bool = False


class SessionManager:
    def __init__(self):
        self._sessions: Dict[str, SSHSession] = {}
        self._lock = asyncio.Lock()

    async def create_session(self, ws: web.WebSocketResponse) -> str:
        session_id = str(uuid.uuid4())[:8]
        async with self._lock:
            self._sessions[session_id] = SSHSession(session_id=session_id, ws=ws)
        logger.info(f"Created session: {session_id}")
        return session_id

    async def get_session(self, session_id: str) -> Optional[SSHSession]:
        async with self._lock:
            return self._sessions.get(session_id)

    async def remove_session(self, session_id: str) -> Optional[SSHSession]:
        async with self._lock:
            session = self._sessions.pop(session_id, None)
        if session:
            logger.info(f"Removed session: {session_id}")
        return session

    async def get_all_sessions(self) -> Dict[str, SSHSession]:
        async with self._lock:
            return dict(self._sessions)


session_manager = SessionManager()


async def ws_send_safe(ws: web.WebSocketResponse, payload: dict) -> None:
    if not ws.closed:
        await ws.send_str(json.dumps(payload))


async def stream_ssh_output(
    session: SSHSession, reader: asyncssh.SSHReader, stream_type: str
) -> None:
    try:
        while True:
            chunk = await reader.read(1024)
            if not chunk:
                break
            await ws_send_safe(
                session.ws,
                {"type": stream_type, "data": chunk, "session_id": session.session_id},
            )
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        await ws_send_safe(
            session.ws,
            {"type": "error", "data": f"读取远程输出失败: {exc}", "session_id": session.session_id},
        )


async def handle_connect(session: SSHSession, payload: dict) -> None:
    if session.conn and session.process:
        await ws_send_safe(
            session.ws,
            {"type": "info", "data": "当前会话已经连接", "session_id": session.session_id},
        )
        return

    host = payload.get("host")
    username = payload.get("username")
    password = payload.get("password")
    port = int(payload.get("port", 22))
    cols = int(payload.get("cols", 120))
    rows = int(payload.get("rows", 30))

    if not host or not username:
        await ws_send_safe(
            session.ws,
            {"type": "error", "data": "host 和 username 为必填项", "session_id": session.session_id},
        )
        return

    try:
        conn = await asyncssh.connect(
            host=host,
            port=port,
            username=username,
            password=password,
            known_hosts=None,
        )
        process = await conn.create_process(
            term_type="xterm-256color", term_size=(cols, rows)
        )

        session.conn = conn
        session.process = process
        session.stream_tasks = [
            asyncio.create_task(
                stream_ssh_output(session, process.stdout, "stdout")
            ),
            asyncio.create_task(
                stream_ssh_output(session, process.stderr, "stderr")
            ),
        ]
        session.connected = True

        await ws_send_safe(
            session.ws,
            {
                "type": "info",
                "data": f"已连接到 {username}@{host}:{port}",
                "session_id": session.session_id,
            },
        )
    except Exception as exc:
        await ws_send_safe(
            session.ws,
            {"type": "error", "data": f"SSH 连接失败: {exc}", "session_id": session.session_id},
        )
        if session.conn:
            session.conn.close()
            await session.conn.wait_closed()
        session.conn = None
        session.process = None
        for task in session.stream_tasks:
            task.cancel()
        session.stream_tasks = []


async def handle_input(session: SSHSession, payload: dict) -> None:
    data = payload.get("data", "")
    if session.process and session.connected:
        session.process.stdin.write(data)
    else:
        await ws_send_safe(
            session.ws,
            {"type": "error", "data": "SSH 尚未连接", "session_id": session.session_id},
        )


async def handle_resize(session: SSHSession, payload: dict) -> None:
    if session.process and session.connected:
        cols = int(payload.get("cols", 120))
        rows = int(payload.get("rows", 30))
        session.process.change_terminal_size(cols, rows)


async def handle_sync_input(payload: dict) -> None:
    target_session_ids = payload.get("target_sessions", [])
    data = payload.get("data", "")

    if not target_session_ids:
        return

    for session_id in target_session_ids:
        session = await session_manager.get_session(session_id)
        if session and session.process and session.connected:
            try:
                session.process.stdin.write(data)
            except Exception as exc:
                logger.error(f"Failed to send sync input to {session_id}: {exc}")


async def cleanup_session(session: SSHSession) -> None:
    for task in session.stream_tasks:
        task.cancel()
    for task in session.stream_tasks:
        with suppress(asyncio.CancelledError):
            await task

    if session.process:
        with suppress(Exception):
            session.process.stdin.write("\nexit\n")
        with suppress(Exception):
            session.process.terminate()

    if session.conn:
        session.conn.close()
        with suppress(Exception):
            await session.conn.wait_closed()

    session.connected = False
    session.conn = None
    session.process = None
    session.stream_tasks = []


async def websocket_handler(request: web.Request) -> web.WebSocketResponse:
    ws = web.WebSocketResponse(heartbeat=30)
    await ws.prepare(request)

    session_id = await session_manager.create_session(ws)
    session = await session_manager.get_session(session_id)

    await ws_send_safe(
        ws,
        {
            "type": "session_created",
            "session_id": session_id,
            "data": f"会话已创建: {session_id}",
        },
    )

    try:
        async for msg in ws:
            if msg.type != WSMsgType.TEXT:
                continue

            try:
                payload = json.loads(msg.data)
            except json.JSONDecodeError:
                await ws_send_safe(
                    ws,
                    {"type": "error", "data": "消息不是合法 JSON", "session_id": session_id},
                )
                continue

            msg_type = payload.get("type")
            msg_session_id = payload.get("session_id")

            if msg_session_id and msg_session_id != session_id:
                target_session = await session_manager.get_session(msg_session_id)
                if not target_session:
                    await ws_send_safe(
                        ws,
                        {
                            "type": "error",
                            "data": f"目标会话不存在: {msg_session_id}",
                            "session_id": session_id,
                        },
                    )
                    continue
                session = target_session

            if msg_type == "connect":
                await handle_connect(session, payload)

            elif msg_type == "input":
                await handle_input(session, payload)

            elif msg_type == "sync_input":
                await handle_sync_input(payload)

            elif msg_type == "resize":
                await handle_resize(session, payload)

            elif msg_type == "disconnect":
                break
    finally:
        await cleanup_session(session)
        await session_manager.remove_session(session_id)

        await ws_send_safe(
            ws,
            {"type": "disconnected", "data": "连接已关闭", "session_id": session_id},
        )
        await ws.close()

    return ws


def create_app() -> web.Application:
    app = web.Application()
    app.router.add_get("/ws", websocket_handler)
    app.router.add_get("/", lambda _: web.FileResponse(BASE_DIR / "static" / "index.html"))
    app.router.add_static("/static", BASE_DIR / "static")
    return app


if __name__ == "__main__":
    web.run_app(create_app(), host="0.0.0.0", port=8000)
