// temporary diagnostic: how long does the OS hold the cwd after stop_job returns cancelled
import { spawn } from "node:child_process";
import fs from "node:fs";
import net from "node:net";
import os from "node:os";
import path from "node:path";

const exe = process.argv[2] || "target/debug/dsh-win-sidecar.exe";
const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "diag-g4-"));
const state = path.join(tmp, "state");
const cwd = path.join(tmp, "cwd");
const logs = path.join(tmp, "logs");
for (const d of [state, cwd, logs]) fs.mkdirSync(d, { recursive: true });

function frame(obj) { const b = Buffer.from(JSON.stringify(obj), "utf8"); const h = Buffer.alloc(4); h.writeUInt32LE(b.length, 0); return Buffer.concat([h, b]); }
function reader(sock) {
  let buf = Buffer.alloc(0), waiter = null; const queue = [];
  sock.on("data", (d) => { buf = Buffer.concat([buf, d]);
    for (;;) { if (buf.length < 4) break; const n = buf.readUInt32LE(0); if (buf.length < 4 + n) break;
      const payload = buf.subarray(4, 4 + n); buf = buf.subarray(4 + n);
      const msg = JSON.parse(payload.toString("utf8")); const w = waiter; waiter = null;
      if (w) w(msg); else queue.push(msg); }
  });
  return () => new Promise((res) => { if (queue.length) return res(queue.shift()); waiter = res; });
}

const child = spawn(exe, ["--serve", "--state-dir", state], { stdio: ["ignore", "pipe", "pipe"] });
let banner = "";
child.stdout.on("data", (d) => { banner += d.toString("utf8"); });
child.stderr.on("data", () => {});
await new Promise((r) => setTimeout(r, 1200));
const info = JSON.parse(banner.trim().split("\n")[0]);
const sock = net.connect(info.pipe);
await new Promise((r) => sock.once("connect", r));
const next = reader(sock);
const call = (method, params, id) => { sock.write(frame({ jsonrpc: "2.0", id, method, params })); return next(); };
await call("hello", { token: info.token, client_name: "diag-g4", proto_version: 1 }, 1);
const start = await call("start_job", { session_id: "diag", command: 'cmd /c cmd /c node -e "const fs=require(\'fs\');const fd=fs.openSync(\'hold.txt\',\'w\');fs.writeSync(fd,\'held\');setInterval(()=>{},1000)"', cwd, done_condition: "manual", mode: "pipe", log_path: path.join(logs, "g4.log"), lease_ms: 120000, output_bytes_cap: 1048576 }, 2);
console.log("start:", JSON.stringify(start.result || start.error));
const jobId = start.result.job_id;
await new Promise((r) => setTimeout(r, 800));
const t0 = Date.now();
const stop = await call("stop_job", { job_id: jobId, force_user_stop: true, reason: "diag" }, 3);
const stopMs = Date.now() - t0;
console.log("stop:", JSON.stringify(stop.result || stop.error), "stop_ms=" + stopMs);
const timeline = [];
for (let i = 0; i < 24; i += 1) {
  const attempt = Date.now() - t0 - stopMs;
  try { fs.rmSync(cwd, { recursive: true, force: false }); timeline.push({ at_ms: attempt, ok: true }); break; }
  catch (err) { timeline.push({ at_ms: attempt, code: err.code, errno: err.errno }); }
  // recreate nothing; wait 25ms and retry the same removal
  await new Promise((r) => setTimeout(r, 25));
}
console.log("timeline:", JSON.stringify(timeline));
sock.destroy(); child.kill();
await new Promise((r) => setTimeout(r, 300));
fs.rmSync(tmp, { recursive: true, force: true });
