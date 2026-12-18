// Build a public preview from the same catalogue as the local FastAPI service.
import { mkdir, copyFile, writeFile, readFile, readdir } from "node:fs/promises";

const dir = "output/firebase-site";
const api = await fetch("http://127.0.0.1:8090/api/catalog");
if (!api.ok) throw Error("Start the Paperlane shop before building.");
const { items, cities } = await api.json();
if (!items?.field || !cities?.length) throw Error("Unexpected shop catalogue.");
await mkdir(dir + "/assets", { recursive: true });
for (const file of ["app.js", "style.css"])
  await copyFile("web/" + file, dir + "/assets/" + file);
const html = await readFile("web/index.html", "utf8");
await writeFile(dir + "/index.html", html.replace("<html ", '<html data-hosted="true" '));
await writeFile(dir + "/catalog.json", JSON.stringify({ items, cities }));
const files = await readdir(dir, { recursive: true });
if (files.length !== 5) throw Error("Unexpected files in the public folder. Check before deploying.");
console.log("Public files ready", files);
