import http from "node:http";
import { WebSocketServer } from "ws";

const server = http.createServer((req, res) => { res.writeHead(200); res.end("ok"); });

/* ---------- chat rooms (kept in memory only; restarting the server clears them) ---------- */
const wss = new WebSocketServer({ noServer: true, maxPayload: 4096 });
const rooms = new Map(); // room code -> { clients: Set, history: [] }
const clean = (s, n) => String(s || "").replace(/[\u0000-\u001f]/g, " ").trim().slice(0, n);

function broadcast(room, obj) {
  const R = rooms.get(room);
  if (!R) return;
  const s = JSON.stringify(obj);
  for (const c of R.clients) if (c.readyState === 1) c.send(s);
}

wss.on("connection", (ws) => {
  let room = null, name = "", recent = [];
  const send = (o) => { if (ws.readyState === 1) ws.send(JSON.stringify(o)); };

  ws.on("message", (raw) => {
    let m;
    try { m = JSON.parse(raw.toString()); } catch { return; }

    if (m.type === "join" && !room) {
      const r = clean(m.room, 40).toLowerCase(), nm = clean(m.name, 20);
      if (r.length < 4 || !nm) return send({ type: "error", error: "Pick a name and a room code of at least 4 characters." });
      if (!rooms.has(r)) rooms.set(r, { clients: new Set(), history: [] });
      const R = rooms.get(r);
      if (R.clients.size >= 30) return send({ type: "error", error: "That room is full." });
      room = r; name = nm;
      R.clients.add(ws);
      send({ type: "joined", history: R.history });
      broadcast(room, { type: "system", text: name + " joined" });
      broadcast(room, { type: "count", n: R.clients.size });
    } else if (m.type === "msg" && room) {
      const now = Date.now();
      recent = recent.filter((t) => now - t < 5000);
      if (recent.length >= 5) return send({ type: "error", error: "Slow down a little." });
      recent.push(now);
      const text = clean(m.text, 300);
      if (!text) return;
      const msg = { type: "msg", name, text, t: now };
      const R = rooms.get(room);
      R.history.push(msg);
      if (R.history.length > 50) R.history.shift();
      broadcast(room, msg);
    }
  });

  ws.on("close", () => {
    if (!room) return;
    const R = rooms.get(room);
    R.clients.delete(ws);
    if (!R.clients.size) { rooms.delete(room); return; }
    broadcast(room, { type: "system", text: name + " left" });
    broadcast(room, { type: "count", n: R.clients.size });
  });
});

server.on("upgrade", (req, socket, head) => {
  if (req.url.startsWith("/chat")) wss.handleUpgrade(req, socket, head, (ws) => wss.emit("connection", ws, req));
  else socket.destroy();
});

server.listen(process.env.PORT || 8080);
