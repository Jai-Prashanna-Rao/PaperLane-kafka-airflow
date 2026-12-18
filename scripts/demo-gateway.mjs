import { createServer } from "node:http";
import { randomBytes } from "node:crypto";
import { spawn } from "node:child_process";
import { existsSync, mkdirSync, writeFileSync, unlinkSync } from "node:fs";
import { once } from "node:events";

const shop = "http://127.0.0.1:8090";
const project = process.argv[2];
if (!/^[a-z][a-z0-9-]{4,28}[a-z0-9]$/.test(project || "")) throw Error("Supply a Firebase project ID.");
const origin = "https://" + project + ".web.app";
const key = randomBytes(32).toString("hex");
const receipts = new Set();
let reset = 0, reads = 0, writes = 0;
const server = createServer(async (req, res) => {
  function reply(status, body) {
    res.writeHead(status, {"Content-Type":"application/json", "Cache-Control":"no-store"});
    res.end(JSON.stringify(body));
  }
  if (req.headers.origin !== origin) return reply(403, {});
  res.setHeader("Access-Control-Allow-Origin", origin);
  res.setHeader("Vary", "Origin");
  const method = {"/order":"POST", "/api/orders":"GET"}[req.url];
  if (typeof method !== "string") return reply(404, {});
  if (req.method === "OPTIONS") {
    res.writeHead(204, {
      "Access-Control-Allow-Methods": method,
      "Access-Control-Allow-Headers": "Authorization, Content-Type",
      "Access-Control-Max-Age": "600",
    });
    return res.end();
  }
  if (req.method !== method) return reply(405, {});
  if (req.headers.authorization !== "Bearer " + key) return reply(401, {});
  if (Date.now() > reset) {
    reset = Date.now() + 60000;
    reads = writes = 0;
  }
  if (method === "POST" ? ++writes > 20 : ++reads > 300)
    return reply(429, {detail:"Demo request limit reached. Wait one minute."});
  try {
    const options = { method, redirect:"error", signal:AbortSignal.timeout(22000) };
    if (method === "POST") {
      if (req.headers["content-type"]?.split(";")[0] !== "application/json") return reply(415, {});
      let body = "";
      req.setEncoding("utf8");
      for await (const part of req) {
        body += part;
        if (body.length > 2048) return reply(413, {});
      }
      options.body = body;
      options.headers = {"Content-Type":"application/json"};
    }
    const response = await fetch(shop + req.url, options);
    const data = await response.json();
    if (!response.ok) return reply(response.status, {detail:typeof data.detail === "string"
      ? data.detail : "Please check your order details."});
    if (method === "GET") return reply(200, data.filter(row => receipts.has(row.order_id)));
    receipts.add(data.order_id);
    reply(response.status, data);
  } catch {
    reply(503, {detail:"The local shop is unavailable."});
  }
});

mkdirSync("output", {recursive:true});
const linkFile = "output/Trainer-link.txt";
const stopFile = "output/Stop-session.flag";
const command = existsSync("output/tools/cloudflared.exe") ? "output/tools/cloudflared.exe" : "cloudflared";
server.listen(18791, "127.0.0.1");
await once(server, "listening");
for (const file of [linkFile,stopFile]) if (existsSync(file)) unlinkSync(file);

const tunnel = spawn(command, ["tunnel","--no-autoupdate","--protocol","http2",
  "--url","http://127.0.0.1:18791"], {windowsHide:true, stdio:["ignore","ignore","pipe"]});
let link, log = "";
tunnel.stderr.on("data", chunk => {
  log = (log + chunk).slice(-6000);
  const host = log.match(/https:\/\/([a-z0-9-]+)\.trycloudflare\.com/);
  if (!link && host) {
    link = origin + "/#demo=" + host[1] + "." + key;
    writeFileSync(linkFile, link + "\n", {mode:0o600});
    console.log("Invitation saved to output/Trainer-link.txt. Share privately. Keep Docker running.");
  }
  if (/ERR|error/i.test(chunk.toString())) console.error(chunk.toString().trim());
});
function stop(code = 0) {
  if (existsSync(linkFile)) unlinkSync(linkFile);
  tunnel.kill();
  process.exit(code);
}
tunnel.on("error", err => {console.error(err.message); stop(1);});
tunnel.on("exit", code => {if (!link) console.error(log); stop(code || 1);});
process.on("SIGINT", () => stop());
process.on("SIGTERM", () => stop());
setInterval(() => { if (existsSync(stopFile)) stop(); }, 1000);
setTimeout(() => stop(), 3 * 60 * 60 * 1000);
setTimeout(() => { if (!link) {console.error(log); stop(1);} }, 90000);
console.log("Starting the private demo. It ends automatically after three hours.");
