import { expect, type Locator, type Page, test } from "@playwright/test";

const RADAR_ORIGIN = "https://radar.test";
const CONUS_BOUNDS = [-125, 24, -66, 50] as const;

const TRANSPARENT_PNG = Buffer.from(
  "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNk+M9QDwADhgGAWjR9awAAAABJRU5ErkJggg==",
  "base64",
);
const RED_PNG = Buffer.from(
  "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR4nGP4z8DwHwAFAAH/iZk9HQAAAABJRU5ErkJggg==",
  "base64",
);

interface GridFixture {
  fileKey: string;
  validAt: string;
  product: string;
  level: string;
  zarrUri: string;
  variable: string;
  dims: string[];
  shape: number[];
  dtype: string;
  nbytes: number;
  materialisedAt: string;
}

interface TileRequest {
  fileKey: string;
  url: string;
  x: number;
  y: number;
  z: number;
}

interface RadarMocksOptions {
  grids?: ReadonlyArray<GridFixture>;
  latestFileKey?: string;
  completedFileKeys?: ReadonlyArray<string>;
  latestDelayMs?: number;
  gridsDelayMs?: number;
  onApiTile?: (url: string) => void;
  onStaticTile?: (request: TileRequest) => void;
  staticTileStatus?: (request: TileRequest) => number;
  staticTileBody?: (request: TileRequest) => Buffer;
}

function grid(fileKey: string, ageMinutes: number): GridFixture {
  const validAt = new Date(Date.now() - ageMinutes * 60_000).toISOString();
  return {
    fileKey,
    product: "MergedReflectivityComposite",
    level: "00.50",
    validAt,
    zarrUri: `/tmp/${fileKey}.zarr`,
    variable: "reflectivity",
    dims: ["latitude", "longitude"],
    shape: [3500, 7000],
    dtype: "float32",
    nbytes: 98_000_000,
    materialisedAt: validAt,
  };
}

function parseStaticTile(url: string): TileRequest | null {
  const parsed = new URL(url);
  if (parsed.origin !== RADAR_ORIGIN || parsed.pathname === "/latest.json") {
    return null;
  }
  const parts = parsed.pathname.split("/").filter(Boolean);
  if (parts.length !== 4) return null;
  const [fileKey, zText, xText, yFile] = parts;
  if (!fileKey || !zText || !xText || !yFile) return null;
  const yText = yFile.replace(/\.(?:png|webp)$/, "");
  const z = Number(zText);
  const x = Number(xText);
  const y = Number(yText);
  if (![z, x, y].every(Number.isInteger)) return null;
  return { fileKey: decodeURIComponent(fileKey), url, x, y, z };
}

async function installRadarMocks(
  page: Page,
  options: RadarMocksOptions = {},
): Promise<void> {
  const grids = options.grids ?? [grid("ready", 2)];
  const latestFileKey = options.latestFileKey ?? grids.at(-1)?.fileKey ?? "ready";
  const latestGrid = grids.find((item) => item.fileKey === latestFileKey);

  await page.route("https://tiles.openfreemap.org/styles/positron", (route) =>
    route.fulfill({
      contentType: "application/json",
      json: { version: 8, sources: {}, layers: [] },
    }),
  );
  await page.route("**/us-states-10m.topojson", (route) =>
    route.fulfill({
      contentType: "application/json",
      json: {
        type: "Topology",
        objects: { states: { type: "GeometryCollection", geometries: [] } },
        arcs: [],
      },
    }),
  );
  await page.route(/\/v1\/alerts(?:\?|$)/, (route) =>
    route.fulfill({
      contentType: "application/json",
      json: { type: "FeatureCollection", features: [] },
    }),
  );
  await page.route(/\/v1\/mrms\/grids(?:\?|$)/, async (route) => {
    if (options.gridsDelayMs) {
      await new Promise((resolve) => setTimeout(resolve, options.gridsDelayMs));
    }
    await route.fulfill({
      contentType: "application/json",
      json: { type: "MrmsGridList", items: grids },
    });
  });
  await page.route(/\/v1\/mrms\/tiles\//, (route) => {
    options.onApiTile?.(route.request().url());
    return route.fulfill({ body: TRANSPARENT_PNG, contentType: "image/png" });
  });
  await page.route(`${RADAR_ORIGIN}/**`, async (route) => {
    const url = route.request().url();
    if (new URL(url).pathname === "/latest.json") {
      if (options.latestDelayMs) {
        await new Promise((resolve) => setTimeout(resolve, options.latestDelayMs));
      }
      await route.fulfill({
        contentType: "application/json",
        json: {
          fileKey: latestFileKey,
          validAt: latestGrid?.validAt ?? new Date().toISOString(),
          product: latestGrid?.product ?? "MergedReflectivityComposite",
          level: latestGrid?.level ?? "00.50",
          ...(options.completedFileKeys
            ? { completedFileKeys: options.completedFileKeys }
            : {}),
        },
      });
      return;
    }

    const tile = parseStaticTile(url);
    if (!tile) {
      await route.fulfill({ status: 404, body: "not found" });
      return;
    }
    options.onStaticTile?.(tile);
    const status = options.staticTileStatus?.(tile) ?? 200;
    if (status !== 200) {
      await route.fulfill({ status, body: "missing tile" });
      return;
    }
    await route.fulfill({
      body: options.staticTileBody?.(tile) ?? TRANSPARENT_PNG,
      contentType: "image/png",
    });
  });
}

async function waitForMap(page: Page): Promise<Locator> {
  const canvas = page.locator(".maplibregl-canvas");
  await expect(canvas).toBeVisible({ timeout: 10_000 });
  return canvas;
}

async function dragMapLeft(canvas: Locator, page: Page): Promise<void> {
  const box = await canvas.boundingBox();
  expect(box).not.toBeNull();
  if (!box) return;
  const y = box.y + box.height / 2;
  await page.mouse.move(box.x + box.width * 0.85, y);
  await page.mouse.down();
  await page.mouse.move(box.x + box.width * 0.1, y, { steps: 20 });
  await page.mouse.up();
  await page.waitForTimeout(250);
}

async function zoomInMap(page: Page, steps: number): Promise<void> {
  const zoomIn = page.locator(".maplibregl-ctrl-zoom-in");
  for (let step = 0; step < steps; step += 1) {
    await zoomIn.click();
    // MapLibre animates navigation-control zooms. Waiting for each
    // transition prevents rapid clicks from repeatedly targeting the
    // same in-flight zoom level and giving this regression a false pass.
    await page.waitForTimeout(400);
  }
}

function tileIntersectsConus({ x, y, z }: TileRequest): boolean {
  const n = 2 ** z;
  const west = (x / n) * 360 - 180;
  const east = ((x + 1) / n) * 360 - 180;
  const yToLatitude = (tileY: number): number =>
    (Math.atan(Math.sinh(Math.PI * (1 - (2 * tileY) / n))) * 180) /
    Math.PI;
  const north = yToLatitude(y);
  const south = yToLatitude(y + 1);
  const [conusWest, conusSouth, conusEast, conusNorth] = CONUS_BOUNDS;
  return (
    east >= conusWest &&
    west <= conusEast &&
    north >= conusSouth &&
    south <= conusNorth
  );
}

async function redPixelRatio(page: Page, canvas: Locator): Promise<number> {
  const png = await canvas.screenshot();
  return page.evaluate(async (base64: string) => {
    const blob = await (await fetch(`data:image/png;base64,${base64}`)).blob();
    const bitmap = await createImageBitmap(blob);
    const scratch = document.createElement("canvas");
    scratch.width = bitmap.width;
    scratch.height = bitmap.height;
    const context = scratch.getContext("2d");
    if (!context) return 0;
    context.drawImage(bitmap, 0, 0);
    const pixels = context.getImageData(0, 0, bitmap.width, bitmap.height).data;
    let red = 0;
    let visible = 0;
    for (let index = 0; index < pixels.length; index += 4) {
      const alpha = pixels[index + 3] ?? 0;
      if (alpha === 0) continue;
      visible += 1;
      const r = pixels[index] ?? 0;
      const g = pixels[index + 1] ?? 0;
      const b = pixels[index + 2] ?? 0;
      if (r > 140 && r > g * 1.5 && r > b * 1.5) red += 1;
    }
    return visible === 0 ? 0 : red / visible;
  }, png.toString("base64"));
}

test.describe("radar tile performance regressions", () => {
  test.beforeAll(() => {
    expect(
      process.env.NEXT_PUBLIC_AEROZA_TILES_URL,
      `Build this suite with NEXT_PUBLIC_AEROZA_TILES_URL=${RADAR_ORIGIN}`,
    ).toBe(RADAR_ORIGIN);
  });

  test("caps the raster source at z6 so deep zooms overzoom existing tiles", async ({
    page,
  }) => {
    const requests: TileRequest[] = [];
    await installRadarMocks(page, {
      onStaticTile: (request) => requests.push(request),
    });
    await page.goto("/map");
    await waitForMap(page);
    await expect.poll(() => requests.length, { timeout: 10_000 }).toBeGreaterThan(0);

    requests.length = 0;
    await zoomInMap(page, 6);

    await expect
      .poll(() => Math.max(-1, ...requests.map((request) => request.z)), {
        timeout: 10_000,
      })
      .toBeGreaterThanOrEqual(6);
    expect(Math.max(...requests.map((request) => request.z))).toBe(6);
  });

  test("does not request raster tiles that fall wholly outside CONUS bounds", async ({
    page,
  }) => {
    const requests: TileRequest[] = [];
    await installRadarMocks(page, {
      onStaticTile: (request) => requests.push(request),
    });
    await page.goto("/map");
    const canvas = await waitForMap(page);
    await expect.poll(() => requests.length, { timeout: 10_000 }).toBeGreaterThan(0);

    requests.length = 0;
    await dragMapLeft(canvas, page);
    await dragMapLeft(canvas, page);
    await page.waitForTimeout(750);

    expect(requests.filter((request) => !tileIntersectsConus(request))).toEqual([]);
  });

  test("clamps next-frame prefetches to z6 at deeper camera zooms", async ({
    page,
  }) => {
    const frames = [grid("frame-current", 4), grid("frame-next", 2)];
    const requests: TileRequest[] = [];
    await installRadarMocks(page, {
      grids: frames,
      latestFileKey: "frame-next",
      onStaticTile: (request) => requests.push(request),
    });
    await page.goto("/map");
    await waitForMap(page);
    await expect(page.getByRole("button", { name: /loop 1h/i })).toBeEnabled();

    await zoomInMap(page, 6);
    await page.waitForTimeout(300);
    requests.length = 0;

    await page.getByRole("button", { name: /loop 1h/i }).click();
    await expect
      .poll(
        () => requests.filter((request) => request.fileKey === "frame-next").length,
        { timeout: 1_200 },
      )
      .toBeGreaterThan(0);

    const nextFrameRequests = requests.filter(
      (request) => request.fileKey === "frame-next",
    );
    expect(new Set(nextFrameRequests.map((request) => request.z))).toEqual(
      new Set([6]),
    );
  });

  test("suppresses next-frame prefetch outside the radar coverage bounds", async ({
    page,
  }) => {
    const frames = [grid("frame-current", 4), grid("frame-next", 2)];
    const requests: TileRequest[] = [];
    await installRadarMocks(page, {
      grids: frames,
      latestFileKey: "frame-next",
      onStaticTile: (request) => requests.push(request),
    });
    await page.goto("/map");
    const canvas = await waitForMap(page);
    await expect(page.getByRole("button", { name: /loop 1h/i })).toBeEnabled();

    await dragMapLeft(canvas, page);
    await dragMapLeft(canvas, page);
    requests.length = 0;
    await page.getByRole("button", { name: /loop 1h/i }).click();
    await page.waitForTimeout(900);

    expect(
      requests.filter((request) => request.fileKey === "frame-next"),
    ).toEqual([]);
  });

  test("does not create the legacy live API source while static R2 awaits a completed key", async ({
    page,
  }) => {
    const apiTiles: string[] = [];
    await installRadarMocks(page, {
      latestDelayMs: 3_000,
      gridsDelayMs: 3_000,
      onApiTile: (url) => apiTiles.push(url),
    });
    await page.goto("/map");
    await waitForMap(page);
    await page.waitForTimeout(750);

    expect(apiTiles).toEqual([]);
  });

  test("keeps the prior frame painted when every tile in its replacement fails", async ({
    page,
  }) => {
    const frames = [grid("frame-good", 2), grid("frame-missing", 4)];
    await installRadarMocks(page, {
      grids: frames,
      latestFileKey: "frame-good",
      staticTileStatus: (request) =>
        request.fileKey === "frame-missing" ? 404 : 200,
      staticTileBody: () => RED_PNG,
    });
    await page.goto("/map");
    const canvas = await waitForMap(page);
    await expect
      .poll(() => redPixelRatio(page, canvas), { timeout: 10_000 })
      .toBeGreaterThan(0.5);

    await page.getByRole("button", { name: /loop 1h/i }).click();
    await expect(page.getByText(/Looping .*1\/2/)).toBeVisible({ timeout: 5_000 });
    await page.waitForTimeout(900);

    expect(await redPixelRatio(page, canvas)).toBeGreaterThan(0.5);
  });

  test("excludes catalog grids newer than the completed prewarm pointer from the loop", async ({
    page,
  }) => {
    const frames = [
      grid("ready-old", 8),
      grid("ready-latest", 6),
      grid("not-prewarmed", 2),
    ];
    const requests: TileRequest[] = [];
    await installRadarMocks(page, {
      grids: frames,
      latestFileKey: "ready-latest",
      onStaticTile: (request) => requests.push(request),
    });
    await page.goto("/map");
    await waitForMap(page);
    await expect
      .poll(
        () => requests.some((request) => request.fileKey === "ready-latest"),
        { timeout: 10_000 },
      )
      .toBe(true);

    requests.length = 0;
    await page.getByRole("button", { name: /loop 1h/i }).click();
    await page.getByRole("tab", { name: "8×" }).click();
    await page.waitForTimeout(1_000);

    expect(
      requests.some((request) => request.fileKey === "not-prewarmed"),
    ).toBe(false);
  });

  test("uses exact completed key membership instead of treating latest.json as a timestamp watermark", async ({
    page,
  }) => {
    const frames = [
      grid("completed-old", 8),
      grid("coalesced-middle", 6),
      grid("completed-latest", 4),
    ];
    const requests: TileRequest[] = [];
    await installRadarMocks(page, {
      grids: frames,
      latestFileKey: "completed-latest",
      completedFileKeys: ["completed-old", "completed-latest"],
      onStaticTile: (request) => requests.push(request),
    });
    await page.goto("/map");
    await waitForMap(page);
    await expect(page.getByRole("button", { name: /loop 1h/i })).toBeEnabled();

    requests.length = 0;
    await page.getByRole("button", { name: /loop 1h/i }).click();
    await page.getByRole("tab", { name: "8×" }).click();
    await page.waitForTimeout(1_000);

    expect(
      requests.filter((request) => request.fileKey === "coalesced-middle"),
    ).toEqual([]);
  });

  test("keeps the last-known-good frame when only part of its replacement loads", async ({
    page,
  }) => {
    const frames = [grid("frame-partial", 4), grid("frame-good", 2)];
    const partialRequests: TileRequest[] = [];
    const partialStatus = (request: TileRequest): number =>
      (request.x + request.y) % 2 === 0 ? 200 : 404;
    await installRadarMocks(page, {
      grids: frames,
      latestFileKey: "frame-good",
      completedFileKeys: frames.map((frame) => frame.fileKey),
      onStaticTile: (request) => {
        if (request.fileKey === "frame-partial") partialRequests.push(request);
      },
      staticTileStatus: (request) =>
        request.fileKey === "frame-partial" ? partialStatus(request) : 200,
      staticTileBody: (request) =>
        request.fileKey === "frame-good" ? RED_PNG : TRANSPARENT_PNG,
    });
    await page.goto("/map");
    const canvas = await waitForMap(page);
    await expect
      .poll(() => redPixelRatio(page, canvas), { timeout: 10_000 })
      .toBeGreaterThan(0.5);

    await page.getByRole("button", { name: /loop 1h/i }).click();
    await expect
      .poll(
        () => new Set(partialRequests.map(partialStatus)).size,
        { timeout: 5_000 },
      )
      .toBe(2);
    await page.waitForTimeout(500);

    expect(await redPixelRatio(page, canvas)).toBeGreaterThan(0.5);
  });

  test("allows latest.json to use its short HTTP cache policy", async ({ page }) => {
    await page.addInitScript(() => {
      const originalFetch = window.fetch.bind(window);
      const instrumentedWindow = window as typeof window & {
        __aerozaLatestCacheModes?: Array<RequestCache | undefined>;
      };
      instrumentedWindow.__aerozaLatestCacheModes = [];
      window.fetch = ((input: RequestInfo | URL, init?: RequestInit) => {
        const url = typeof input === "string" ? input : input.toString();
        if (url.endsWith("/latest.json")) {
          instrumentedWindow.__aerozaLatestCacheModes?.push(init?.cache);
        }
        return originalFetch(input, init);
      }) as typeof window.fetch;
    });
    await installRadarMocks(page);
    await page.goto("/map");

    await expect
      .poll(
        () =>
          page.evaluate(
            () =>
              (
                window as typeof window & {
                  __aerozaLatestCacheModes?: Array<RequestCache | undefined>;
                }
              ).__aerozaLatestCacheModes?.length ?? 0,
          ),
        { timeout: 10_000 },
      )
      .toBeGreaterThan(0);

    const cacheModes = await page.evaluate(
      () =>
        (
          window as typeof window & {
            __aerozaLatestCacheModes?: Array<RequestCache | undefined>;
          }
        ).__aerozaLatestCacheModes ?? [],
    );

    expect(cacheModes).not.toContain("no-store");
  });
});
