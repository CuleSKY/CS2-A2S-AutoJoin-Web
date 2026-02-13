# CS2 A2S AutoJoin Web

一个独立可运行的最小验证站点，用于验证完整链路：

`A2S_INFO 轮询 -> WebSocket 推送 code:201 -> 前端触发 steam://...+connect`

仅做空位监控与合法连接触发，不包含任何绕过满员或绕过服务器规则的行为。

## 环境要求

- Python 3.11+
- Windows + Chrome/Edge（前端触发 `steam://`）

## 安装与运行

```bash
python -m venv venv
pip install -r requirements.txt
python app.py
```

启动后打开：`http://localhost:<PORT>/`

默认端口为 `8080`，可在 `.env` 覆盖（参考 `.env.example`）。

## 输入与连接行为

- `connectStr` 支持：
  - `IP:PORT`
  - `域名:PORT`
  - `connect IP:PORT`
  - `connect 域名:PORT`
- 服务端会对域名做 DNS 解析后再发起 UDP A2S 查询。
- `startPlayers` 支持 45-65（整数），当 `players < startPlayers` 且存在空位时才触发自动连接。
- 每次后端成功推送 `code:201`，都会给该连接的 `attemptCount` +1（可作为“挤服尝试次数”安慰剂显示）。
- 自动触发连接时：
  - 若填写 `steamId`：`steam://rungame/730/<steamId>/+connect <HOST:PORT>`
  - 若未填写 `steamId`（默认）：`steam://rungameid/730//+connect <HOST:PORT>`

## 配置

复制 `.env.example` 为 `.env` 后按需修改：

- `PORT`
- `POLL_MIN_MS`, `POLL_MAX_MS`
- `WS_PUSH_HZ`
- `A2S_TIMEOUT_S`
- `CHALLENGE_TTL_S`
- `MIN_OPEN_SLOTS`
- `ABUSE_TOGGLE_LIMIT`
- `ABUSE_WINDOW_S`
- `ABUSE_BLOCK_S`

## WebSocket 协议

### Client -> Server

开始/继续自动挤服：

```json
{"type":"100","data":{"connectStr":"HOST:PORT","mode":"auto","startPlayers":63}}
```

停止自动挤服：

```json
{"type":"STOP_AUTO","data":{"connectStr":"IP:PORT"}}
```

已触发连接回执：

```json
{"type":"102","data":{"connectStr":"IP:PORT"}}
```

### Server -> Client

状态推送：

```json
{"code":"201","data":{"connectStr":"IP:PORT","players":62,"maxPlayers":64,"status":true,"attemptCount":123,"ts":1730000000}}
```

错误推送：

```json
{"code":"ERROR","data":{"message":"...","reason":"RATE_LIMIT"|"BAD_INPUT"|"INTERNAL"}}
```

## 目录

- `app.py`
- `a2s.py`
- `rate_limit.py`
- `requirements.txt`
- `.env.example`
- `static/index.html`
- `static/app.js`
- `static/style.css`
