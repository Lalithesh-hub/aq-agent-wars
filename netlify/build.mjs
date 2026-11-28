import { copyFile, mkdir } from "node:fs/promises";
import { resolve } from "node:path";

const outputDirectory = resolve("dist");
await mkdir(outputDirectory, { recursive: true });
await Promise.all(
  ["index.html", "earth.jpg", "logo.svg"].map((file) =>
    copyFile(resolve(file), resolve(outputDirectory, file)),
  ),
);