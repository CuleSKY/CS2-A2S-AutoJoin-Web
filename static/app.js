(() => {
  const START_PLAYERS_MIN = 45;
  const START_PLAYERS_MAX = 65;
  const START_PLAYERS_DEFAULT = 63;

  const els = {
    connectStr: document.getElementById("connectStr"),
    steamId: document.getElementById("steamId"),
    startPlayers: document.getElementById("startPlayers"),
    btnStart: document.getElementById("btnStart"),
    btnStop: document.getElementById("btnStop"),
    btnCopy: document.getElementById("btnCopy"),
    btnManual: document.getElementById("btnManual"),
    playersValue: document.getElementById("playersValue"),
    maxPlayersValue: document.getElementById("maxPlayersValue"),
    statusValue: document.getElementById("statusValue"),
    updatedAtValue: document.getElementById("updatedAtValue"),
    errorText: document.getElementById("errorText"),
    autoCountValue: document.getElementById("autoCountValue")
  };

  let ws = null;
  let reconnectTimer = null;
  let autoRunning = false;
  let currentConnectStr = "";
  let currentStartPlayers = START_PLAYERS_DEFAULT;
  let pushAttemptCount = 0;
  let lastSteamLaunchAt = 0;
  let steamCooldownMs = randomCooldownMs();

  if (els.startPlayers && !els.startPlayers.value) {
    els.startPlayers.value = String(START_PLAYERS_DEFAULT);
  }

  function randomCooldownMs() {
    return 10000 + Math.floor(Math.random() * 10001);
  }

  function wsUrl() {
    const proto = window.location.protocol === "https:" ? "wss" : "ws";
    return `${proto}://${window.location.host}/ws`;
  }

  function setFeedback(message, type = "error") {
    els.errorText.textContent = message || "";
    els.errorText.classList.toggle("notice", type === "info");
  }

  function clearFeedback() {
    setFeedback("");
  }

  function stripConnectPrefix(raw) {
    let value = String(raw || "").trim();
    const cmdMatch = value.match(/^connect\s+(.+)$/i);
    if (cmdMatch) {
      value = cmdMatch[1].trim();
    }
    return value;
  }

  function isValidIPv4(host) {
    const parts = host.split(".");
    if (parts.length !== 4) {
      return false;
    }
    for (const part of parts) {
      if (!/^\d{1,3}$/.test(part)) {
        return false;
      }
      const n = Number(part);
      if (n < 0 || n > 255) {
        return false;
      }
    }
    return true;
  }

  function normalizeIPv4(host) {
    return host.split(".").map((x) => String(Number(x))).join(".");
  }

  function isValidHostname(host) {
    if (!host || host.length > 253) {
      return false;
    }
    const labels = host.split(".");
    for (const label of labels) {
      if (!label || label.length > 63) {
        return false;
      }
      if (label.startsWith("-") || label.endsWith("-")) {
        return false;
      }
      if (!/^[A-Za-z0-9-]+$/.test(label)) {
        return false;
      }
    }
    return true;
  }

  function normalizeConnectStr(raw) {
    const value = stripConnectPrefix(raw);
    if (!value) {
      return "";
    }

    const sep = value.lastIndexOf(":");
    if (sep <= 0 || sep >= value.length - 1) {
      return "";
    }

    const hostRaw = value.slice(0, sep).trim();
    const portRaw = value.slice(sep + 1).trim();
    if (!hostRaw || !/^\d+$/.test(portRaw)) {
      return "";
    }

    const port = Number(portRaw);
    if (!Number.isInteger(port) || port < 1 || port > 65535) {
      return "";
    }

    if (isValidIPv4(hostRaw)) {
      return `${normalizeIPv4(hostRaw)}:${port}`;
    }

    const hostname = hostRaw.replace(/\.$/, "").toLowerCase();
    if (!isValidHostname(hostname)) {
      return "";
    }
    return `${hostname}:${port}`;
  }

  function normalizeStartPlayers(raw) {
    const n = Number(String(raw || "").trim());
    if (!Number.isInteger(n)) {
      return null;
    }
    if (n < START_PLAYERS_MIN || n > START_PLAYERS_MAX) {
      return null;
    }
    return n;
  }

  function sendWs(payload) {
    if (!ws || ws.readyState !== WebSocket.OPEN) {
      setFeedback("WebSocket 未连接，稍后自动重连。", "error");
      return false;
    }
    ws.send(JSON.stringify(payload));
    return true;
  }

  function setStatusBadge(status, players, maxPlayers) {
    const node = els.statusValue;
    node.classList.remove("status-open", "status-full", "status-unknown");
    if (status === true) {
      node.textContent = "OPEN";
      node.classList.add("status-open");
      return;
    }
    if (players >= 0 && maxPlayers >= 0) {
      node.textContent = "FULL";
      node.classList.add("status-full");
      return;
    }
    node.textContent = "UNKNOWN";
    node.classList.add("status-unknown");
  }

  function updateAutoCount() {
    els.autoCountValue.textContent = String(pushAttemptCount);
  }

  function updateStatusCard(data) {
    const players = Number(data.players);
    const maxPlayers = Number(data.maxPlayers);
    const status = Boolean(data.status);
    const ts = Number(data.ts);
    const attemptCount = Number(data.attemptCount);

    els.playersValue.textContent = players >= 0 ? String(players) : "-";
    els.maxPlayersValue.textContent = maxPlayers >= 0 ? String(maxPlayers) : "-";
    setStatusBadge(status, players, maxPlayers);
    if (Number.isInteger(attemptCount) && attemptCount >= 0) {
      pushAttemptCount = attemptCount;
      updateAutoCount();
    }

    if (Number.isFinite(ts) && ts > 0) {
      els.updatedAtValue.textContent = new Date(ts * 1000).toLocaleTimeString();
    } else {
      els.updatedAtValue.textContent = "-";
    }
  }

  function buildSteamUri(connectStr) {
    const steamId = (els.steamId.value || "").trim();
    if (steamId) {
      return `steam://rungame/730/${steamId}/+connect ${connectStr}`;
    }
    return `steam://rungameid/730//+connect ${connectStr}`;
  }

  function triggerSteam(connectStr) {
    if (!connectStr) {
      return false;
    }
    const uri = buildSteamUri(connectStr);
    const a = document.createElement("a");
    a.href = uri;
    a.style.display = "none";
    document.body.appendChild(a);
    a.click();
    a.remove();
    return true;
  }

  function stopAutoAndNotify(preferredConnectStr = "") {
    const target = preferredConnectStr || currentConnectStr || normalizeConnectStr(els.connectStr.value);
    autoRunning = false;
    if (target) {
      sendWs({
        type: "STOP_AUTO",
        data: { connectStr: target }
      });
    }
  }

  function startAuto() {
    const connectStr = normalizeConnectStr(els.connectStr.value);
    if (!connectStr) {
      setFeedback("connectStr 无效，请输入 域名:端口 / IP:PORT / connect xxx:PORT", "error");
      return;
    }

    const startPlayers = normalizeStartPlayers(els.startPlayers ? els.startPlayers.value : START_PLAYERS_DEFAULT);
    if (startPlayers === null) {
      setFeedback(`开始挤服人数必须是 ${START_PLAYERS_MIN}-${START_PLAYERS_MAX} 的整数`, "error");
      return;
    }

    clearFeedback();
    currentConnectStr = connectStr;
    currentStartPlayers = startPlayers;
    pushAttemptCount = 0;
    updateAutoCount();
    if (els.startPlayers) {
      els.startPlayers.value = String(startPlayers);
    }
    autoRunning = true;

    sendWs({
      type: "100",
      data: {
        connectStr,
        mode: "auto",
        startPlayers
      }
    });
  }

  function copyConsoleCommand() {
    stopAutoAndNotify();
    const connectStr = normalizeConnectStr(els.connectStr.value);
    if (!connectStr) {
      setFeedback("connectStr 无效，无法复制", "error");
      return;
    }
    const cmd = `connect ${connectStr}`;
    if (navigator.clipboard && navigator.clipboard.writeText) {
      navigator.clipboard.writeText(cmd)
        .then(() => setFeedback(`已复制: ${cmd}`, "info"))
        .catch(() => setFeedback("复制失败，请手动复制", "error"));
      return;
    }
    setFeedback(`请手动复制: ${cmd}`, "info");
  }

  function manualConnect() {
    stopAutoAndNotify();
    const connectStr = normalizeConnectStr(els.connectStr.value);
    if (!connectStr) {
      setFeedback("connectStr 无效，无法手动连接", "error");
      return;
    }
    triggerSteam(connectStr);
    setFeedback("已触发手动连接", "info");
  }

  function handleStatusMessage(data) {
    if (!data || typeof data !== "object") {
      return;
    }
    updateStatusCard(data);

    const connectStr = String(data.connectStr || "");
    const status = Boolean(data.status);
    if (!autoRunning || !status || !currentConnectStr || connectStr !== currentConnectStr) {
      return;
    }

    const now = Date.now();
    if ((now - lastSteamLaunchAt) < steamCooldownMs) {
      return;
    }

    stopAutoAndNotify(currentConnectStr);

    const launched = triggerSteam(currentConnectStr);
    if (!launched) {
      return;
    }

    lastSteamLaunchAt = now;
    steamCooldownMs = randomCooldownMs();

    sendWs({
      type: "102",
      data: { connectStr: currentConnectStr }
    });
    setFeedback("检测到满足条件，已触发 Steam 连接", "info");
  }

  function handleErrorMessage(data) {
    if (!data || typeof data !== "object") {
      setFeedback("服务端错误", "error");
      return;
    }
    const message = String(data.message || "服务端错误");
    const reason = String(data.reason || "INTERNAL");
    setFeedback(`${reason}: ${message}`, "error");
  }

  function connectWs() {
    if (ws && (ws.readyState === WebSocket.OPEN || ws.readyState === WebSocket.CONNECTING)) {
      return;
    }

    ws = new WebSocket(wsUrl());

    ws.addEventListener("open", () => {
      clearFeedback();
      if (autoRunning && currentConnectStr) {
        sendWs({
          type: "100",
          data: {
            connectStr: currentConnectStr,
            mode: "auto",
            startPlayers: currentStartPlayers
          }
        });
      }
    });

    ws.addEventListener("message", (event) => {
      let payload = null;
      try {
        payload = JSON.parse(event.data);
      } catch (_err) {
        setFeedback("收到无效消息", "error");
        return;
      }

      if (payload.code === "201") {
        handleStatusMessage(payload.data);
        return;
      }
      if (payload.code === "ERROR") {
        handleErrorMessage(payload.data);
      }
    });

    ws.addEventListener("close", () => {
      if (reconnectTimer) {
        window.clearTimeout(reconnectTimer);
      }
      reconnectTimer = window.setTimeout(connectWs, 1000);
    });
  }

  els.btnStart.addEventListener("click", startAuto);
  els.btnStop.addEventListener("click", () => stopAutoAndNotify());
  els.btnCopy.addEventListener("click", copyConsoleCommand);
  els.btnManual.addEventListener("click", manualConnect);

  updateAutoCount();
  connectWs();
})();
