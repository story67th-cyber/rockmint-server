// Rockmint online server (Cloudflare Worker + Durable Object)
export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const m = url.pathname.match(/^\/ws\/([A-Za-z0-9]{3,12})$/);
    if (!m) return new Response("Rockmint server OK", { headers: { "content-type": "text/plain" } });
    if (request.headers.get("Upgrade") !== "websocket") return new Response("Expected WebSocket", { status: 426 });
    const id = env.ROOM.idFromName(m[1].toUpperCase());
    return env.ROOM.get(id).fetch(request);
  }
};

export class Room {
  constructor(state, env) {
    this.state = state;
  }

  async fetch(request) {
    const pair = new WebSocketPair();
    const [client, server] = Object.values(pair);
    this.state.acceptWebSocket(server);
    const count = this.state.getWebSockets().length;
    if (count > 8) {
      server.close(1013, "Room full");
      return new Response(null, { status: 101, webSocket: client });
    }
    const pid = crypto.randomUUID().slice(0, 6);
    server.serializeAttachment({ id: pid, name: "Player" });
    return new Response(null, { status: 101, webSocket: client });
  }

  async webSocketMessage(ws, raw) {
    let msg;
    try { msg = JSON.parse(raw); } catch (e) { return; }
    const me = ws.deserializeAttachment() || { id: "x", name: "Player" };

    if (msg.t === "hello") {
      me.name = String(msg.name || "Player").slice(0, 16);
      me.hello = true;
      ws.serializeAttachment(me);
      let seed = await this.state.storage.get("seed");
      if (seed === undefined) {
        seed = msg.seed;
        await this.state.storage.put("seed", seed);
      }
      const edits = [];
      const all = await this.state.storage.list({ prefix: "e:" });
      for (const [k, v] of all) {
        const p = k.slice(2).split(",");
        edits.push([+p[0], +p[1], +p[2], v]);
      }
      const players = [];
      for (const s of this.state.getWebSockets()) {
        if (s === ws) continue;
        const a = s.deserializeAttachment();
        if (a && a.hello) players.push({ id: a.id, name: a.name });
      }
      ws.send(JSON.stringify({ t: "init", id: me.id, seed: seed, edits: edits, players: players }));
      this.broadcast(ws, { t: "join", id: me.id, name: me.name });
      return;
    }

    if (msg.t === "blk") {
      const x = msg.x | 0, y = msg.y | 0, z = msg.z | 0, b = msg.b | 0;
      await this.state.storage.put("e:" + x + "," + y + "," + z, b);
      this.broadcast(ws, { t: "blk", x: x, y: y, z: z, b: b });
      return;
    }

    if (msg.t === "p") {
      msg.id = me.id;
      this.broadcast(ws, msg);
      return;
    }

    // Voice chat signaling (WebRTC): pass it to the other players with the sender id. Nothing is stored.
    if (msg.t === "rtc") {
      this.broadcast(ws, { t: "rtc", id: me.id, to: msg.to, k: msg.k, d: msg.d });
    }
  }

  async webSocketClose(ws, code, reason, wasClean) {
    const me = ws.deserializeAttachment();
    try { ws.close(code, "bye"); } catch (e) {}
    if (me) this.broadcast(ws, { t: "leave", id: me.id });
  }

  async webSocketError(ws) {
    const me = ws.deserializeAttachment();
    if (me) this.broadcast(ws, { t: "leave", id: me.id });
  }

  broadcast(from, obj) {
    const s = JSON.stringify(obj);
    for (const w of this.state.getWebSockets()) {
      if (w !== from) { try { w.send(s); } catch (e) {} }
    }
  }
}
