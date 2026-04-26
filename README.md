# Web SSH (Python asyncssh + xterm.js)

这是一个最小可运行的基于 Web 的 SSH 应用示例：

- 后端：`aiohttp` + `asyncssh`
- 前端：`xterm.js`
- 通信：浏览器与服务端使用 WebSocket，服务端将输入转发到 SSH，输出回传到终端

## 1. 安装依赖

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

## 2. 启动服务

```bash
python app.py
```

默认监听：`http://127.0.0.1:8000`

## 3. 使用方式

1. 浏览器打开 `http://127.0.0.1:8000`
2. 输入 `host/port/username/password`
3. 点击“连接 SSH”
4. 在终端中直接操作远程主机

## 注意事项

- 示例中 `known_hosts=None`，仅用于开发和演示，生产环境请启用主机指纹校验。
- 目前仅示例密码登录；可按需扩展私钥登录、多会话隔离、审计日志和权限控制。
