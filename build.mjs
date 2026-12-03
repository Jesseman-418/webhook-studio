import { copyFile } from "node:fs/promises";
await Promise.all(["index.html", "style.css"].map(file => copyFile("web/" + file, "public/" + file)));
