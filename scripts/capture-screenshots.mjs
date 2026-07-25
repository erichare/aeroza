#!/usr/bin/env node
/**
 * Capture the README screenshots from a running Aeroza console.
 *
 * Usage:
 *   node scripts/capture-screenshots.mjs                       # every shot, prod
 *   node scripts/capture-screenshots.mjs map replay            # just these two
 *   BASE_URL=http://localhost:3000 node scripts/capture-screenshots.mjs
 *
 * Requires the Playwright chromium build that `web/` already depends on:
 *   npm --workspace web run test:e2e:install
 */
import { mkdir, writeFile } from "node:fs/promises";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { chromium } from "playwright";

const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const OUT_DIR = path.join(ROOT, "docs/images");
const BASE_URL = process.env.BASE_URL ?? "https://www.aeroza.app";
const WIDTH = 1440;
/** Downscale from the 2x capture so the committed PNGs stay a sane size. */
const OUTPUT_WIDTH = 2000;

/**
 * Each shot: route, output name, how long to let live data settle, and an
 * optional viewport height so the frame lands on content, not whitespace.
 */
const SHOTS = [
  { name: "landing", route: "/", settleMs: 3500 },
  { name: "map", route: "/map", settleMs: 9000 },
  { name: "replay", route: "/replay", settleMs: 9000 },
  { name: "calibration", route: "/calibration", settleMs: 5000, height: 620 },
  { name: "console", route: "/console", settleMs: 12_000, height: 760 },
];

/** sharp rides along with next; optimisation is skipped if it isn't there. */
async function loadSharp() {
  try {
    return (await import("sharp")).default;
  } catch {
    process.stdout.write("  (sharp unavailable — writing unoptimised PNGs)\n");
    return null;
  }
}

async function main() {
  const only = process.argv.slice(2);
  const shots = only.length ? SHOTS.filter((s) => only.includes(s.name)) : SHOTS;
  if (!shots.length) {
    throw new Error(`No shots matched ${only.join(", ")}. Known: ${SHOTS.map((s) => s.name).join(", ")}`);
  }

  await mkdir(OUT_DIR, { recursive: true });
  const sharp = await loadSharp();
  const browser = await chromium.launch();
  const context = await browser.newContext({
    viewport: { width: WIDTH, height: 900 },
    deviceScaleFactor: 2,
  });

  try {
    for (const shot of shots) {
      const page = await context.newPage();
      if (shot.height) await page.setViewportSize({ width: WIDTH, height: shot.height });

      const url = `${BASE_URL}${shot.route}`;
      process.stdout.write(`→ ${url}\n`);
      await page.goto(url, { waitUntil: "load", timeout: 60_000 });
      // Map and replay stream tiles forever, so networkidle is best-effort —
      // fall through to the fixed settle wait when it never fires.
      await page.waitForLoadState("networkidle", { timeout: 15_000 }).catch(() => {});
      await page.waitForTimeout(shot.settleMs);

      const file = path.join(OUT_DIR, `${shot.name}.png`);
      const raw = await page.screenshot();
      if (sharp) {
        await sharp(raw).resize({ width: OUTPUT_WIDTH }).png({ compressionLevel: 9, quality: 90 }).toFile(file);
      } else {
        await writeFile(file, raw);
      }
      process.stdout.write(`  ${path.relative(ROOT, file)}\n`);
      await page.close();
    }
  } finally {
    await context.close();
    await browser.close();
  }
}

await main();
