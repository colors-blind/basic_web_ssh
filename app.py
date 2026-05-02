import asyncio
import json
import logging
from contextlib import suppress
from pathlib import Path

import asyncssh
from aiohttp import WSMsgType, web


logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)
BASE_DIR = Path(__file__).parent


async def ws_send_safe(ws: web.WebSocketResponse, payload: dict) -> None:
    if not ws.closed:
        await ws.send_str(json.dumps(payload))


async def stream_ssh_output(
    ws: web.WebSocketResponse, reader: asyncssh.SSHReader, stream_type: str
) -> None:
    try:
        while True:
            chunk = await reader.read(1024)
            if not chunk:
                break
            await ws_send_safe(ws, {"type": stream_type, "data": chunk})
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        await ws_send_safe(ws, {"type": "error", "data": f"读取远程输出失败: {exc}"})


async def websocket_handler(request: web.Request) -> web.WebSocketResponse:
    ws = web.WebSocketResponse(heartbeat=30)
    await ws.prepare(request)

    conn: asyncssh.SSHClientConnection | None = None
    process: asyncssh.SSHClientProcess | None = None
    stream_tasks: list[asyncio.Task] = []
    connected = False

    await ws_send_safe(ws, {"type": "info", "data": "WebSocket 已连接，请点击“连接 SSH”"})

    try:
        async for msg in ws:
            if msg.type != WSMsgType.TEXT:
                continue

            try:
                payload = json.loads(msg.data)
            except json.JSONDecodeError:
                await ws_send_safe(ws, {"type": "error", "data": "消息不是合法 JSON"})
                continue

            msg_type = payload.get("type")

            if msg_type == "connect":
                if connected and conn and process:
                    await ws_send_safe(ws, {"type": "info", "data": "当前会话已经连接"})
                    continue

                host = payload.get("host")
                username = payload.get("username")
                password = payload.get("password")
                port = int(payload.get("port", 22))
                cols = int(payload.get("cols", 120))
                rows = int(payload.get("rows", 30))

                if not host or not username:
                    await ws_send_safe(ws, {"type": "error", "data": "host 和 username 为必填项"})
                    continue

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
                    stream_tasks = [
                        asyncio.create_task(
                            stream_ssh_output(ws, process.stdout, "stdout")
                        ),
                        asyncio.create_task(
                            stream_ssh_output(ws, process.stderr, "stderr")
                        ),
                    ]
                    connected = True
                    await ws_send_safe(
                        ws, {"type": "info", "data": f"已连接到 {username}@{host}:{port}"}
                    )
                except Exception as exc:
                    await ws_send_safe(ws, {"type": "error", "data": f"SSH 连接失败: {exc}"})
                    if conn:
                        conn.close()
                        await conn.wait_closed()
                    conn = None
                    process = None
                    connected = False
                    for task in stream_tasks:
                        task.cancel()
                    stream_tasks = []

            elif msg_type == "input":
                data = payload.get("data", "")
                if process and connected:
                    process.stdin.write(data)
                else:
                    await ws_send_safe(ws, {"type": "error", "data": "SSH 尚未连接"})

            elif msg_type == "resize":
                if process and connected:
                    cols = int(payload.get("cols", 120))
                    rows = int(payload.get("rows", 30))
                    process.change_terminal_size(cols, rows)

            elif msg_type == "disconnect":
                break
    finally:
        for task in stream_tasks:
            task.cancel()
        for task in stream_tasks:
            with suppress(asyncio.CancelledError):
                await task

        if process:
            with suppress(Exception):
                process.stdin.write("\nexit\n")
            with suppress(Exception):
                process.terminate()

        if conn:
            conn.close()
            with suppress(Exception):
                await conn.wait_closed()

        await ws_send_safe(ws, {"type": "disconnected", "data": "连接已关闭"})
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
