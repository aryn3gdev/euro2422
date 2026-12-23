// Run with Node.js 22+ (built-in fetch and WebSocket).
const http = require("node:http");
const fs = require("node:fs");
const path = require("node:path");
const { randomUUID } = require("node:crypto");
const port = Number(process.env.PORT) || 8424;
const api = "https://24data.ptfs.app";
const clients = new Set();
const streams = ["main", "event"];
const plans = { main: new Map(), event: new Map() };
// An optional one-time snapshot preserves recent filings during a local restart.
if (process.env.EURO24_PLAN_SNAPSHOT) {
    const snapshot = JSON.parse(fs.readFileSync(process.env.EURO24_PLAN_SNAPSHOT,"utf8"));
    for (const stream of streams) {
        for (const plan of snapshot[stream]) {
            if (Date.now() - plan.filed < 7200000) plans[stream].set(plan.realcallsign || plan.callsign, plan);
        }
    }
}
const traffic = { main: null, event: null };
const atis = new Map();
let positions = null;
let socket, retry = 3000, lastFrame = 0;

function send(res, type, data) {
    if (res.destroyed || res.writableEnded) return;
    if (res.writableLength > 2_000_000) return res.destroy();
    res.write("event: " + type + "\ndata: " + JSON.stringify(data) + "\n\n");
}
function broadcast(type, data, stream) {
    for (const res of clients) {
        if (!stream || res.stream === stream) send(res, type, data);
    }
}
// Only advertise public session IDs. The send token stays on its own SSE connection.
function roster(stream) {
    const peers = [...clients].filter(c => c.stream === stream && c.station);
    const stations = peers.map(c => ({id:c.peerId, name:c.station}));
    for (const peer of peers) send(peer, "stations", stations);
}
async function privateMessage(req, res) {
    if (req.headers.origin !== "http://" + req.headers.host ||
        req.headers["content-type"] !== "application/json") return res.writeHead(403).end();
    try {
        let body = "";
        req.setEncoding("utf8");
        for await (const chunk of req) {
            body += chunk;
            if (body.length > 4096) return res.writeHead(413).end();
        }
        const {token, to, text} = JSON.parse(body);
        const sender = [...clients].find(c => c.station && c.chatToken === token);
        if (!sender) return res.writeHead(403).end();
        const target = [...clients].find(c => c.station && c.stream === sender.stream && c.peerId === to);
        if (!target || target === sender || target.destroyed || target.writableEnded ||
            target.writableLength > 2_000_000) return res.writeHead(409).end();
        if (typeof text !== "string" || !text.trim() || text.length > 500) return res.writeHead(400).end();
        send(target, "private", {from:sender.peerId, name:sender.station, text:text.trim()});
        res.writeHead(204).end();
    } catch { res.writeHead(400).end(); }
}
function subscribe(req, res, stream, station) {
    res.stream = stream;
    res.writeHead(200, {
        "Content-Type":"text/event-stream",
        "Cache-Control":"no-store", "Connection":"keep-alive"
    });
    res.write("retry: 3000\n\n");
    clients.add(res);
    res.on("close", () => {
        clients.delete(res);
        if (res.station) roster(stream);
    });
    if (station && /^[A-Z0-9_ .-]{1,24}$/.test(station)) {
        res.station = station;
        res.peerId = randomUUID();
        res.chatToken = randomUUID();
        send(res, "chatReady", {id:res.peerId, token:res.chatToken});
        roster(stream);
    }
    send(res, "traffic", traffic[stream]);
    send(res, "plans", [...plans[stream].values()]);
    send(res, "controllers", positions);
    send(res, "atis", [...atis.values()]);
}

const assets = new Map([
    ["/", "index.html"], ["/index.html","index.html"],
    ["/ATC24Map.png","ATC24Map.png"], ["/24SPY-LICENSE.md","24SPY-LICENSE.md"],
    ...["ILAR","ITKO","IBTH","IZOL"].map(code => ["/IMAGES/"+code+".svg","IMAGES/"+code+".svg"])
]);
const types = {".html":"text/html; charset=utf-8", ".png":"image/png",
    ".svg":"image/svg+xml", ".md":"text/plain; charset=utf-8"};
const server = http.createServer((req, res) => {
    if (process.env.RENDER === "true") {
        if (!req.headers.host) return res.writeHead(403).end();
    } else if (!["127.0.0.1:" + port, "localhost:" + port].includes(req.headers.host)) {
        return res.writeHead(403).end();
    }
    if (req.url === "/message" && req.method === "POST") return privateMessage(req, res);
    if (req.method !== "GET") return res.writeHead(405).end();
    const [route, query] = req.url.split("?");
    if (route === "/feed") {
        const params = new URLSearchParams(query);
        return subscribe(req, res, params.get("stream") === "event" ? "event" : "main", params.get("station"));
    }
    const file = assets.get(route);
    if (!file) return res.writeHead(404).end();
    res.setHeader("Content-Type", types[path.extname(file)]);
    res.setHeader("Cache-Control", file === "index.html" ? "no-store" : "private, max-age=300");
    const resource = fs.createReadStream(path.join(__dirname, file));
    resource.on("error", () => res.writeHead(404).end());
    resource.pipe(res);
});

function setTraffic(stream, data, timestamp, fallback = false) {
    if (!data || Array.isArray(data) || typeof data !== "object") return;
    const time = Date.parse(timestamp);
    traffic[stream] = { aircraft:data, fallback, time:Number.isFinite(time) ? time : Date.now(), received:Date.now() };
    broadcast("traffic", traffic[stream], stream);
}

function receive({t, d, s}) {
    const stream = t?.startsWith("EVENT_") ? "event" : "main";
    switch (t) {
        case "ACFT_DATA": case "EVENT_ACFT_DATA":
            setTraffic(stream, d, s);
            break;
        case "FLIGHT_PLAN": case "EVENT_FLIGHT_PLAN": {
            const callsign = d?.realcallsign || d?.callsign;
            if (typeof callsign !== "string") return;
            plans[stream].set(callsign, {...d, filed:Date.now()});
            broadcast("plans", [...plans[stream].values()], stream);
            break;
        }
        case "CONTROLLERS":
            if (!Array.isArray(d)) return;
            positions = d;
            broadcast("controllers", positions);
            break;
        case "ATIS":
            for (const item of Array.isArray(d) ? d : [d]) {
                if (item?.airport) atis.set(item.airport, item);
            }
            broadcast("atis", [...atis.values()]);
    }
}

async function snapshot(route) {
    const res = await fetch(api + route, {signal:AbortSignal.timeout(8000)});
    if (!res.ok) throw Error(route + " HTTP " + res.status);
    return res.json();
}
async function seed() {
    const before = positions;
    const previous = new Map(atis);
    await Promise.all([
        snapshot("/controllers").then(data => {
            if (positions === before) receive({t:"CONTROLLERS", d:data});
        }).catch(console.warn),
        snapshot("/atis").then(data => {
            if (!Array.isArray(data)) return;
            receive({t:"ATIS", d:data.filter(a => a && previous.get(a.airport) === atis.get(a.airport))});
        }).catch(console.warn)
    ]);
}

// Only poll a quiet feed while a local client is watching it. One request
// per stream per three seconds at most, regardless of tab count.
const polling = new Set();
async function fallback(stream) {
    if (polling.has(stream) || ![...clients].some(c => c.stream === stream)) return;
    const previous = traffic[stream];
    if (previous && !previous.fallback && Date.now() - previous.received < 6500) return;
    polling.add(stream);
    try {
        const data = await snapshot(stream === "main" ? "/acft-data" : "/acft-data/event");
        if (traffic[stream] === previous) setTraffic(stream, data, null, true);
    } catch (error) {
        console.warn("Snapshot unavailable:", error.message);
    } finally { polling.delete(stream); }
}

function connect() {
    const ws = new WebSocket("wss://24data.ptfs.app/wss");
    socket = ws;
    lastFrame = Date.now();
    ws.onopen = () => {
        console.log("24data stream connected");
        seed();
    };
    ws.onmessage = event => {
        if (socket !== ws) return;
        try {
            receive(JSON.parse(event.data));
            lastFrame = Date.now();
            retry = 3000;
        } catch (error) { console.warn("Invalid 24data frame", error.message); }
    };
    ws.onerror = () => console.warn("24data stream unavailable");
    ws.onclose = () => {
        if (socket !== ws) return;
        socket = null;
        positions = null;
        atis.clear();
        broadcast("controllers", null);
        broadcast("atis", []);
        setTimeout(connect, retry);
        retry = Math.min(60000, retry * 2);
    };
}
server.listen(port, "0.0.0.0", () => {
    console.log("Euro24 running at http://127.0.0.1:" + port);
    connect();
    setInterval(() => {
        const now = Date.now();
        if (socket && now - lastFrame > 20000) socket.close();
        for (const stream of streams) {
            if (traffic[stream] && now - traffic[stream].received > 12000) {
                traffic[stream] = null;
                broadcast("traffic", null, stream);
            }
            fallback(stream);
            const list = plans[stream];
            const count = list.size;
            for (const [id, plan] of list) {
                if (now - plan.filed > 7200000) list.delete(id);
            }
            if (count !== list.size) broadcast("plans", [...list.values()], stream);
        }
        for (const res of clients) res.write(": heartbeat\n\n");
    }, 3000);
});

