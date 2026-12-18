// Export a static catalogue and connect guest checkout to the selected project.
import { mkdir, copyFile, writeFile, readFile, readdir } from "node:fs/promises";

const dir = "output/firebase-site";
const project = process.argv[2] || "paperlane-orders-jpr";
if (!/^[a-z][a-z0-9-]{4,28}[a-z0-9]$/.test(project)) throw Error("Invalid project ID.");
const api = await fetch("http://127.0.0.1:8090/api/catalog");
if (!api.ok) throw Error("Start the Paperlane shop before building.");
const { items, cities } = await api.json();
if (!items?.field || !cities?.length) throw Error("Unexpected shop catalogue.");
await mkdir(dir + "/assets", { recursive: true });
for (const file of ["app.js", "guest.js", "style.css"])
  await copyFile("web/" + file, dir + "/assets/" + file);
const html = await readFile("web/index.html", "utf8");
await writeFile(dir + "/index.html", html
  .replace("<html ", '<html data-hosted="true" data-project="' + project + '" ')
  .replace('<script src="/assets/app.js"', '<script src="/assets/guest.js" defer></script>\n    <script src="/assets/app.js"'));
await writeFile(dir + "/catalog.json", JSON.stringify({ items, cities }));
const files = await readdir(dir, { recursive: true });
if (files.length !== 6) throw Error("Unexpected files in the public folder. Check before deploying.");
console.log("Public files ready", files);
