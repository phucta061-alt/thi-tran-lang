// Server co-op cho Thị Trấn Lặng: mỗi mã phòng là một Durable Object, chuyển tiếp tin giữa người chơi.
// Giao thức giống ttl-relay trên Render: welcome / pj / pl / pp / m.
export default {
  async fetch(req, env) {
    if (req.headers.get("Upgrade") !== "websocket") return new Response("ttl-relay ok");
    const u = new URL(req.url);
    const room = (u.searchParams.get("room") || "lobby").slice(0, 48);
    return env.ROOMS.get(env.ROOMS.idFromName(room)).fetch(req);
  },
};

export class Room {
  constructor(state) { this.state = state; }
  async fetch() {
    const socks = this.state.getWebSockets();
    if (socks.length >= 8) return new Response("full", { status: 429 });
    const [client, server] = Object.values(new WebSocketPair());
    const id = crypto.randomUUID().replace(/-/g, "").slice(0, 12);
    this.state.acceptWebSocket(server);
    server.serializeAttachment({ id, p: {} });
    const peers = socks.map((w) => { const a = w.deserializeAttachment(); return { peer: a.id, presence: a.p }; });
    server.send(JSON.stringify({ t: "welcome", id, peers }));
    this.bc({ t: "pj", peer: id }, server);
    return new Response(null, { status: 101, webSocket: client });
  }
  bc(o, except) {
    const m = JSON.stringify(o);
    for (const w of this.state.getWebSockets()) if (w !== except) { try { w.send(m); } catch (e) {} }
  }
  webSocketMessage(ws, raw) {
    if (typeof raw !== "string" || raw.length > 8192) return;
    let m; try { m = JSON.parse(raw); } catch (e) { return; }
    const a = ws.deserializeAttachment();
    if (m.t === "pres" && m.d && typeof m.d === "object") {
      const np = Object.assign({}, a.p, m.d);
      if (JSON.stringify(np).length > 4096) return;
      a.p = np; ws.serializeAttachment(a);
      this.bc({ t: "pp", peer: a.id, d: m.d }, ws);
    } else if (m.t === "emit" && typeof m.k === "string") {
      this.bc({ t: "m", peer: a.id, k: m.k, d: m.d }, ws);
    }
  }
  webSocketClose(ws) {
    const a = ws.deserializeAttachment();
    this.bc({ t: "pl", peer: a.id }, ws);
    try { ws.close(); } catch (e) {}
  }
  webSocketError(ws) { this.webSocketClose(ws); }
}
