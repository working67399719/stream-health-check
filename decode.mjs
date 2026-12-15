import { readFileSync, writeFileSync } from "node:fs";
import vm from "node:vm";

const inputPath = process.argv[2] || "/tmp/playlist.js";
const outputPath = process.argv[3] || "/tmp/stream.json";
const code = readFileSync(inputPath, "utf8");
const context = {
  console,
  atob: (s) => Buffer.from(s, "base64").toString("binary"),
  btoa: (s) => Buffer.from(s, "binary").toString("base64"),
  setTimeout,
  clearTimeout,
};
context.window = context;
context.self = context;
context.globalThis = context;
vm.createContext(context);
vm.runInContext(code, context, { timeout: 5000 });

const keys = Object.keys(context).filter(
  (k) => !["console", "atob", "btoa", "setTimeout", "clearTimeout", "window", "self", "globalThis"].includes(k)
);
console.log("globals:", keys.join(","));

let result = null;
for (const name of ["re", "retrievePlaybackLink", "getLiveSrc", "liveSrc"]) {
  const value = context[name];
  if (typeof value === "function") {
    try {
      const out = value();
      console.log(name, "function returned", typeof out, String(out).slice(0, 60).replace(/\?.*/, "?<redacted>"));
      if (typeof out === "string" && out.includes(".m3u8")) result = out;
    } catch (e) {
      console.log(name, "error", e.message);
    }
  } else if (typeof value === "string") {
    console.log(name, "string", value.slice(0, 60).replace(/\?.*/, "?<redacted>"));
    if (value.includes(".m3u8")) result = value;
  }
}
if (!result) {
  for (const key of keys) {
    const value = context[key];
    if (typeof value === "string" && value.includes(".m3u8")) result = value;
    if (typeof value === "function") {
      try {
        const out = value();
        if (typeof out === "string" && out.includes(".m3u8")) result = out;
      } catch {}
    }
  }
}
if (result) {
  writeFileSync(outputPath, JSON.stringify({ url: result }));
  const u = new URL(result);
  console.log("OK host=" + u.hostname + " path=" + u.pathname);
} else {
  console.log("NO_M3U8");
  process.exitCode = 1;
}
