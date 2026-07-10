"use client";

import type { FeatureCollection, GeoJsonProperties, Geometry } from "geojson";
import maplibregl, {
  type GeoJSONSource,
  type Map as MapLibreMap,
  type MapMouseEvent,
} from "maplibre-gl";
import "maplibre-gl/dist/maplibre-gl.css";
import { useCallback, useEffect, useMemo, useRef, useState } from "react";

import {
  type AlertFeature,
  type AlertFeatureCollection,
  type Severity,
  TILES_BASE,
  buildLiveRadarTileUrlTemplate,
  buildRadarTileUrlTemplate,
  fetchAlerts,
} from "@/lib/api";
import { loadUsStateBoundaries } from "@/lib/usStates";

import { SeverityBadge } from "./SeverityBadge";
import { StatusDot } from "./StatusDot";

const SOURCE_ID = "alerts";
const FILL_LAYER_ID = "alerts-fill";
const OUTLINE_LAYER_ID = "alerts-outline";

const RADAR_SOURCE_ID = "mrms-radar";
const RADAR_LAYER_ID = "mrms-radar";
// Per-frame source/layer IDs in multi-source mode (see ``radarFrames``
// prop). The fileKey is interpolated verbatim — MapLibre treats source
// IDs as opaque strings so the embedded slashes/dots in MRMS keys are
// fine. Both a source and a layer share the same suffix so cleanup +
// visibility toggling can derive one from the other.
const RADAR_FRAME_SOURCE_PREFIX = "mrms-radar-frame:";
const RADAR_FRAME_LAYER_PREFIX = "mrms-radar-frame-layer:";
// Cross-fade between frames in multi-source mode. Short enough that
// the fade completes within one frame interval at 4× loop speed
// (200 ms) — anything longer would have the previous frame still
// fading out as the next one tried to fade in, which reads as ghosting.
const RADAR_FRAME_FADE_MS = 180;
// Give a valid frame enough time to finish on a cold edge before retrying.
// The previous frame remains painted throughout every attempt.
const RADAR_FRAME_LOAD_TIMEOUT_MS = 5_000;
const RADAR_FRAME_MAX_TIMEOUT_RETRIES = 2;
// R2 publishes a complete CONUS pyramid through z=6. Advertising that
// exact source contract makes MapLibre overzoom the existing z6 tiles at
// deeper camera zooms instead of issuing deterministic 404s for z7+.
const RADAR_MAX_ZOOM = 6;
const RADAR_BOUNDS: [number, number, number, number] = [-125, 24, -66, 50];
// Only prefetch a small center-biased subset of the next frame. MapLibre
// will still request every visible tile once the frame becomes visible;
// this lookahead is just a latency hint, not a second full tile loader.
const RADAR_PREFETCH_MAX_TILES = 12;
const PREFETCHED_TILE_URL_LIMIT = 4096;

function frameSourceId(fileKey: string): string {
  return RADAR_FRAME_SOURCE_PREFIX + fileKey;
}

function frameLayerId(fileKey: string): string {
  return RADAR_FRAME_LAYER_PREFIX + fileKey;
}

interface RadarTileEvent {
  sourceId?: string;
  tile?: { tileID?: { key?: string | number } };
  coord?: { key?: string | number };
}

interface FrameTileLoadState {
  requested: Set<string>;
  loaded: Set<string>;
}

interface FrameSwapRetry {
  targetKey: string;
  previousKey: string;
  attempt: number;
  requiredTileKeys: ReadonlyArray<string>;
}

function frameKeyFromSourceId(sourceId: string | undefined): string | null {
  if (!sourceId?.startsWith(RADAR_FRAME_SOURCE_PREFIX)) return null;
  return sourceId.slice(RADAR_FRAME_SOURCE_PREFIX.length);
}

function tileKeyFromEvent(event: RadarTileEvent): string | null {
  const key = event.coord?.key ?? event.tile?.tileID?.key;
  return key === undefined ? null : String(key);
}

function setLayerVisibility(
  map: MapLibreMap,
  layerId: string,
  visible: boolean,
): void {
  if (!map.getLayer(layerId)) return;
  const next = visible ? "visible" : "none";
  if (map.getLayoutProperty(layerId, "visibility") === next) return;
  map.setLayoutProperty(layerId, "visibility", next);
}

function setLayerOpacity(
  map: MapLibreMap,
  layerId: string,
  opacity: number,
): void {
  if (!map.getLayer(layerId)) return;
  map.setPaintProperty(layerId, "raster-opacity", opacity);
}

// Insert radar layer just below the alert polygons so alerts stay on top
// (severity polygons are the primary signal; radar is the backdrop).

const STATES_SOURCE_ID = "us-states";
const STATES_LINE_LAYER_ID = "us-states-line";
// State borders sit above radar so the line is always visible, but below
// alerts so a severe-storm polygon still wins for hit-testing. The line
// colour is a desaturated prussian ink that reads on both the glacier
// basemap and through translucent radar without competing with the alert
// palette.
const STATE_BORDER_COLOR = "#1a2638";

const REFRESH_INTERVAL_MS = 30_000;
// Bust the radar tile cache once per minute so the layer trends fresh as
// new MRMS grids land. We don't reload the whole layer — appending a
// `?_=N` query string forces MapLibre to re-fetch tiles without needing
// to recreate the source.
const RADAR_REFRESH_INTERVAL_MS = 60_000;

const SEVERITY_ORDER: Severity[] = [
  "Extreme",
  "Severe",
  "Moderate",
  "Minor",
  "Unknown",
];

// Hex colors keyed off the same palette that powers SeverityBadge — kept here
// because MapLibre paint expressions can't read CSS custom properties. Tuned
// for the Meridian theme: cooler / more muted than the warm-parchment
// versions, with a single warm note (Severe) so the urgency ladder still
// reads at a glance over the glacier basemap.
const SEVERITY_FILL_COLOR: Record<Severity, string> = {
  Extreme: "#a84140",   // signal coral
  Severe: "#c4892f",    // autumn brass
  Moderate: "#3a7894",  // muted petrol
  Minor: "#3f8474",     // sea green
  Unknown: "#647686",   // cool slate
};

// OpenFreeMap's hosted vector basemap. Picked over CARTO raster for two
// reasons:
//
//   1. Vector tiles let MapLibre re-rasterise on the GPU per-zoom, so
//      city / road / place labels scale smoothly with the camera (Google
//      Maps style) instead of jumping a tile-zoom at a time.
//   2. Free, no API key, OSM-licensed, CORS-open. Same operational
//      profile as CARTO but without the "labels look fuzzy when the
//      radar is on top" problem the raster `voyager_only_labels` had.
//
// `positron` is the light variant — a near-monochrome glacier palette
// that pairs with the Meridian theme and stays out of the way of the
// radar reflectivity ramp. Switch to `liberty` or `bright` here if a
// more saturated look is wanted.
const BASEMAP_STYLE_URL = "https://tiles.openfreemap.org/styles/positron";

/**
 * MapLibre layer IDs that render text or icons. Used by the radar /
 * alerts / states layers as a `beforeId` anchor so they paint *under*
 * city / road labels — labels stay readable through translucent radar
 * and alert polygons. positron's symbol layers all start with `place_`,
 * `transportation_name_`, `water_name_`, etc., so checking `type ===
 * "symbol"` is the simplest stable hook.
 */
function firstSymbolLayerId(map: MapLibreMap): string | undefined {
  const layers = map.getStyle().layers ?? [];
  return layers.find((layer) => layer.type === "symbol")?.id;
}

interface AlertsMapProps {
  initialBounds?: [number, number, number, number]; // [west, south, east, north]
  /**
   * Filter the rendered alerts to those active at this moment in time. Uses
   * each feature's `effective`/`onset` (start) and `expires`/`ends` (end) to
   * decide. When omitted, every fetched alert is shown.
   */
  displayedAt?: Date | null;
  /**
   * Show the MRMS reflectivity raster underneath the alert polygons. Tiles
   * come from `/v1/mrms/tiles/{z}/{x}/{y}.png` (latest grid).
   */
  showRadar?: boolean;
  /**
   * Pin the radar layer to a specific MRMS grid by its source file key.
   * When set, the tile URL gets `?fileKey=...` appended and the cache-bust
   * refresh tick is suppressed (the radar is no longer "live"). Used by
   * /replay to scrub the radar through historical grids.
   */
  radarFileKey?: string | null;
  /**
   * Optional pre-warm hint: the next radar fileKey the caller is about
   * to swap to. When set, the map fires off ``new Image()`` requests
   * for every visible tile under that key while the *current* frame
   * is still on screen — by the time the loop advances, MapLibre's
   * cache holds the bytes and the swap is instant. Pinned tiles are
   * forever-immutable on the server (``Cache-Control: immutable``),
   * so the prefetch is a one-time cost per (fileKey, viewport).
   */
  prefetchNextFileKey?: string | null;
  /**
   * Hide the in-map severity / dBZ legend overlay. Used by the landing-page
   * hero embed where the legend sits in a sibling panel and would otherwise
   * crowd the smaller viewport.
   */
  hideLegend?: boolean;
  /**
   * Optional callback firing whenever the radar layer's tile-load state
   * flips. ``true`` means MapLibre is mid-fetch on at least one radar
   * tile (i.e. the layer is incomplete on screen); ``false`` means the
   * map is idle. Used by the auto-loop on /map to skip a frame tick
   * when the previous frame's tiles haven't finished loading — paces
   * the loop against actual server throughput rather than a fixed
   * interval that overruns under burst load.
   */
  onRadarLoadingChange?: (loading: boolean) => void;
  /**
   * Pre-stage these grids as separate MapLibre raster sources so the
   * loop's frame swap is a visibility toggle instead of a
   * ``setTiles()`` call. Why it matters:
   *
   * MapLibre's ``setTiles()`` calls ``SourceCache.reload()``, which
   * does ``this._cache.reset()`` — every URL swap **clears the
   * source's tile cache**. Even when the browser HTTP cache holds
   * the bytes (immutable, max-age=1y), MapLibre still has to re-fetch,
   * re-decode, and re-upload to the GPU on every loop iteration. The
   * visible symptom: iter 1 looks sharp (tiles arrive cleanly), iter
   * 2+ goes blurry as the cache-reset chain forces re-decode mid-
   * camera-movement on every frame.
   *
   * One source per fileKey sidesteps the reset entirely. Each
   * source's tiles cache forever; toggling visibility between layers
   * is instant. After one full loop, every subsequent iteration is
   * essentially free.
   *
   * Pass the auto-loop's full grid set here. Omit (or pass empty) to
   * stay on the legacy single-source code path — that path is fine
   * for static views like the home hero and the /replay scrubber
   * where the URL changes rarely.
   *
   * ``| undefined`` is explicit so the loop's
   * ``loopActive ? loopGrids : undefined`` ternary type-checks under
   * ``exactOptionalPropertyTypes: true``.
   */
  radarFrames?: ReadonlyArray<{ fileKey: string }> | undefined;
  /**
   * Caller-supplied alert collection. When set, the map renders these
   * features instead of polling ``/v1/alerts``. Used by /replay to show
   * the historical NWS warnings that were in force during a featured
   * event — the live `/v1/alerts` endpoint only carries currently-active
   * alerts and would always be empty for past windows.
   *
   * `displayedAt` still applies — the same active-at-time filter runs
   * against whichever source is in play. Pass `null` to fall back to
   * the live polling behaviour.
   */
  externalAlerts?: AlertFeatureCollection | null;
  onLoaded?: (collection: AlertFeatureCollection) => void;
}

const DEFAULT_BOUNDS = RADAR_BOUNDS;

/**
 * Was the alert active at `asOf`?
 *
 * Start = `onset` || `effective` (earliest known begin time).
 * End   = `ends` || `expires` (latest known finish time).
 *
 * Missing-start means "always started before now"; missing-end means
 * "open-ended". Both falsy → the alert is treated as currently in force at
 * any time, which matches /v1/alerts's "currently active" filter.
 */
function wasActiveAt(feature: AlertFeature, asOf: Date): boolean {
  const t = asOf.getTime();
  const p = feature.properties;
  const startStr = p.onset ?? p.effective;
  const endStr = p.ends ?? p.expires;
  const startMs = startStr ? Date.parse(startStr) : Number.NEGATIVE_INFINITY;
  const endMs = endStr ? Date.parse(endStr) : Number.POSITIVE_INFINITY;
  return t >= startMs && t <= endMs;
}

export function AlertsMap({
  initialBounds,
  displayedAt,
  showRadar = true,
  radarFileKey = null,
  prefetchNextFileKey = null,
  hideLegend = false,
  externalAlerts = null,
  onLoaded,
  onRadarLoadingChange,
  radarFrames,
}: AlertsMapProps) {
  const containerRef = useRef<HTMLDivElement | null>(null);
  const mapRef = useRef<MapLibreMap | null>(null);
  const [selected, setSelected] = useState<AlertFeature | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [ready, setReady] = useState(false);
  const [frameSwapRetry, setFrameSwapRetry] =
    useState<FrameSwapRetry | null>(null);
  const [frameViewportRevision, setFrameViewportRevision] = useState(0);
  // Cache the most recent fetch so re-filtering on `displayedAt` change
  // doesn't trigger a network round trip.
  const lastCollectionRef = useRef<AlertFeatureCollection | null>(null);
  // Track which fileKeys we've staged as per-frame radar sources +
  // layers. Reconciled against the ``radarFrames`` prop so we add new
  // ones as the loop window slides forward and tear down ones that
  // dropped out. Reset when the underlying map is destroyed (cleanup
  // below) so a remount doesn't think the prior map's sources still
  // exist on the new one.
  const frameSourceKeysRef = useRef<Set<string>>(new Set());
  // Keep at most one previous radar frame visible while the next one
  // loads. This avoids the "blank frame, then tiles pop back in" effect
  // without prefetching every frame in the loop up front.
  const visibleFrameKeyRef = useRef<string | null>(null);
  const radarTargetKeyRef = useRef<string | null>(radarFileKey);
  radarTargetKeyRef.current = radarFileKey;
  const viewportMovingRef = useRef(false);
  // A frame is safe to promote only after every tile MapLibre requested for
  // its visible viewport decoded successfully. MapLibre treats 404 tiles as
  // settled and still reaches idle, so source-loaded/idle alone cannot
  // distinguish a complete frame from a checkerboard of missing tiles.
  const frameTileLoadStatesRef = useRef<Map<string, FrameTileLoadState>>(
    new Map(),
  );
  // One loading bit shared by map events and frame-swap rollback. Keeping
  // the dedupe state in a ref prevents a timeout rollback from notifying the
  // parent without also resetting the value future dataloading events read.
  const radarLoadingRef = useRef(false);
  const setRadarLoading = useCallback(
    (loading: boolean): void => {
      if (radarLoadingRef.current === loading) return;
      radarLoadingRef.current = loading;
      onRadarLoadingChange?.(loading);
    },
    [onRadarLoadingChange],
  );
  // De-dupe next-frame prefetches. Completed URLs are remembered with a
  // small FIFO cap; in-flight URLs are tracked separately so effect
  // reruns don't duplicate requests before the browser resolves them.
  const prefetchedTileUrlsRef = useRef<Set<string>>(new Set());
  const prefetchInFlightUrlsRef = useRef<Set<string>>(new Set());

  // Effective frame set the multi-source machinery operates over.
  //
  // The parent's ``radarFrames`` wins (the loop on /map passes the
  // full window). When it's absent but ``radarFileKey`` is pinned,
  // we synthesise a single-element frame list so live-mode pin
  // *also* goes through the per-source code path. This is the fix
  // for "tiles disappear when MRMS publishes a new grid":
  // ``setTiles()`` calls ``SourceCache.reload()`` which resets the
  // source's tile cache, blanking the radar layer until the new
  // tiles re-fetch (~30-50s for a CONUS-scale viewport). Adding a
  // new source per fileKey lets the previous frame stay painted
  // until the new one is ready.
  const effectiveFrames = useMemo<
    ReadonlyArray<{ fileKey: string }> | undefined
  >(() => {
    if (radarFrames && radarFrames.length > 0) return radarFrames;
    if (radarFileKey !== null) return [{ fileKey: radarFileKey }];
    return undefined;
  }, [radarFrames, radarFileKey]);

  // Build the map exactly once. Strict mode's mount→cleanup→remount within
  // the same tick wrecks MapLibre's WebGL context, so we defer the actual
  // construction to a microtask — by the time it runs, the strict-mode
  // double-invocation has settled and we only ever create one map.
  useEffect(() => {
    if (!containerRef.current || mapRef.current) return;
    let cancelled = false;
    let createdMap: MapLibreMap | null = null;

    const timer = setTimeout(() => {
      if (cancelled || !containerRef.current || mapRef.current) return;
      const map = new maplibregl.Map({
        container: containerRef.current,
        style: BASEMAP_STYLE_URL,
        bounds: initialBounds ?? DEFAULT_BOUNDS,
        fitBoundsOptions: { padding: 40, animate: false },
        attributionControl: { compact: true },
      });
      mapRef.current = map;
      createdMap = map;
      map.addControl(
        new maplibregl.NavigationControl({ showCompass: false }),
        "top-right",
      );
      map.on("load", onMapLoad);
    }, 0);

    function onMapLoad() {
      const map = mapRef.current;
      if (!map) return;

      // Anchor every overlay we add (radar, state borders, alerts)
      // before positron's first symbol layer so city / road / place
      // labels stay rasterised on top — readable through translucent
      // radar and alert fills.
      const beforeLabels = firstSymbolLayerId(map);

      // The cache-busted live source is strictly the local-dev/API fallback.
      // A configured static origin has no unkeyed "live" object, so adding
      // this source while latest.json is unresolved would immediately fan
      // out requests to an unrelated legacy endpoint.
      if (TILES_BASE === null) {
        map.addSource(RADAR_SOURCE_ID, {
          type: "raster",
          tiles: [buildRadarTileUrl(radarFileKey)],
          tileSize: 256,
          minzoom: 0,
          maxzoom: RADAR_MAX_ZOOM,
          bounds: RADAR_BOUNDS,
          attribution: "MRMS · NOAA / NSSL",
        });
        map.addLayer(
          {
            id: RADAR_LAYER_ID,
            type: "raster",
            source: RADAR_SOURCE_ID,
            // Pinned mode is handled by per-frame sources below. Keeping the
            // local fallback layer hidden preserves pinned→live transitions
            // without issuing any hidden-source tile requests.
            layout: {
              visibility:
                showRadar && radarFileKey === null ? "visible" : "none",
            },
            paint: {
              "raster-opacity": 0.78,
              "raster-resampling": "linear",
              "raster-fade-duration": radarFileKey === null ? 200 : 700,
            },
          },
          beforeLabels,
        );
      }

      // US state boundaries — fetched once, shared across map instances
      // via the in-module promise cache. We add the source and layer
      // immediately with an empty FeatureCollection placeholder, then
      // swap in the real data when the fetch resolves. That avoids a
      // race between map.addLayer() and a slow asset response on a cold
      // CDN.
      map.addSource(STATES_SOURCE_ID, {
        type: "geojson",
        data: { type: "FeatureCollection", features: [] },
      });
      map.addLayer(
        {
          id: STATES_LINE_LAYER_ID,
          type: "line",
          source: STATES_SOURCE_ID,
          paint: {
            "line-color": STATE_BORDER_COLOR,
            // Width grows gently with zoom — too thick at z=4 covers
            // small states; too thin at z=8 disappears against echoes.
            "line-width": [
              "interpolate",
              ["linear"],
              ["zoom"],
              3, 0.45,
              5, 0.8,
              8, 1.2,
              10, 1.6,
            ],
            "line-opacity": 0.55,
          },
        },
        beforeLabels,
      );
      void loadUsStateBoundaries()
        .then((collection) => {
          const source = map.getSource(STATES_SOURCE_ID) as
            | GeoJSONSource
            | undefined;
          if (!source) return;
          source.setData(
            collection as unknown as FeatureCollection<Geometry, GeoJsonProperties>,
          );
        })
        .catch((err: unknown) => {
          // A missing/bad state-borders file shouldn't break the map —
          // log to the console for debugging and continue without
          // borders. The radar + alerts layers carry the rest of the UX.
          console.warn("us-states.load_failed", err);
        });

      map.addSource(SOURCE_ID, {
        type: "geojson",
        data: { type: "FeatureCollection", features: [] },
      });
      map.addLayer(
        {
          id: FILL_LAYER_ID,
          type: "fill",
          source: SOURCE_ID,
          paint: {
            "fill-color": [
              "match",
              ["get", "severity"],
              "Extreme", SEVERITY_FILL_COLOR.Extreme,
              "Severe", SEVERITY_FILL_COLOR.Severe,
              "Moderate", SEVERITY_FILL_COLOR.Moderate,
              "Minor", SEVERITY_FILL_COLOR.Minor,
              SEVERITY_FILL_COLOR.Unknown,
            ],
            "fill-opacity": [
              "case",
              ["boolean", ["feature-state", "hover"], false],
              0.6,
              0.4,
            ],
          },
          // Push severe events on top so a Minor doesn't obscure an Extreme.
        },
        beforeLabels,
      );
      map.addLayer(
        {
          id: OUTLINE_LAYER_ID,
          type: "line",
          source: SOURCE_ID,
          paint: {
            "line-color": [
              "match",
              ["get", "severity"],
              "Extreme", SEVERITY_FILL_COLOR.Extreme,
              "Severe", SEVERITY_FILL_COLOR.Severe,
              "Moderate", SEVERITY_FILL_COLOR.Moderate,
              "Minor", SEVERITY_FILL_COLOR.Minor,
              SEVERITY_FILL_COLOR.Unknown,
            ],
            "line-width": 1.4,
            "line-opacity": 0.9,
          },
        },
        beforeLabels,
      );

      const handleClick = (e: MapMouseEvent) => {
        const features = map.queryRenderedFeatures(e.point, {
          layers: [FILL_LAYER_ID],
        });
        const f = features[0];
        if (!f) {
          setSelected(null);
          return;
        }
        // queryRenderedFeatures strips Polygon/MultiPolygon arrays into a JSON
        // string under feature.properties — but our props are flat scalars,
        // so we coerce back to the typed shape used by the side panel.
        setSelected({
          type: "Feature",
          geometry: f.geometry as AlertFeature["geometry"],
          properties: f.properties as unknown as AlertFeature["properties"],
        });
      };
      map.on("click", FILL_LAYER_ID, handleClick);
      map.on("mouseenter", FILL_LAYER_ID, () => {
        map.getCanvas().style.cursor = "pointer";
      });
      map.on("mouseleave", FILL_LAYER_ID, () => {
        map.getCanvas().style.cursor = "";
      });

      setReady(true);
    }

    return () => {
      cancelled = true;
      clearTimeout(timer);
      if (createdMap && mapRef.current === createdMap) {
        createdMap.remove();
        mapRef.current = null;
        // Per-frame sources lived on the map we just destroyed; the
        // reconciliation effect tracks them in this Set to avoid
        // double-adding. Resetting here keeps that bookkeeping
        // honest if the component remounts onto a fresh map. The
        // ``react-hooks/exhaustive-deps`` warning about the ref
        // value possibly changing doesn't apply — the Set itself is
        // stable across renders, and we *do* want to mutate the
        // current instance, not whatever was captured at effect
        // start.
        // eslint-disable-next-line react-hooks/exhaustive-deps
        frameSourceKeysRef.current.clear();
        // Map-instance-scoped request bookkeeping; wipe it so a remount
        // can warm the new viewport honestly.
        visibleFrameKeyRef.current = null;
        // eslint-disable-next-line react-hooks/exhaustive-deps
        frameTileLoadStatesRef.current.clear();
        // eslint-disable-next-line react-hooks/exhaustive-deps
        prefetchedTileUrlsRef.current.clear();
        // eslint-disable-next-line react-hooks/exhaustive-deps
        prefetchInFlightUrlsRef.current.clear();
      }
    };
    // `radarFileKey` and `showRadar` are read here only to seed the
    // initial map state. Subsequent changes are picked up by the
    // sibling effects below — re-running this init effect would tear
    // down and recreate the entire map on every prop change, which is
    // exactly what we don't want.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [initialBounds]);

  // Poll /v1/alerts on a timer; replace the GeoJSON source data each tick.
  // Skipped entirely when the caller supplies `externalAlerts` — those
  // are managed by the sibling effect below and re-fetching live alerts
  // on top of historical ones would just flicker the map.
  useEffect(() => {
    if (!ready) return;
    if (externalAlerts !== null) return;
    let cancelled = false;

    const refresh = async () => {
      try {
        const data = await fetchAlerts({ limit: 200 });
        if (cancelled) return;
        lastCollectionRef.current = data;
        applyToSource(data, displayedAt ?? null);
        setError(null);
        onLoaded?.(data);
      } catch (err) {
        if (!cancelled) {
          setError(err instanceof Error ? err.message : "Failed to load alerts");
        }
      }
    };

    void refresh();
    const interval = setInterval(refresh, REFRESH_INTERVAL_MS);
    return () => {
      cancelled = true;
      clearInterval(interval);
    };
    // `displayedAt` is intentionally omitted — the dedicated effect below
    // re-filters from cache without a network round trip.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [ready, onLoaded, externalAlerts]);

  // External (caller-supplied) alerts. Replaces the polled collection
  // entirely while in scope; reverts to the live polling effect when
  // the prop goes back to null.
  useEffect(() => {
    if (!ready) return;
    if (externalAlerts === null) return;
    lastCollectionRef.current = externalAlerts;
    applyToSource(externalAlerts, displayedAt ?? null);
    setError(null);
    onLoaded?.(externalAlerts);
    // `displayedAt` re-application is handled by the dedicated effect
    // below so this one only runs on actual collection swaps.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [ready, externalAlerts]);

  // Re-apply the filter whenever the scrubbed time changes, using the cached
  // last collection. No re-fetch needed.
  useEffect(() => {
    if (!ready) return;
    const cached = lastCollectionRef.current;
    if (!cached) return;
    applyToSource(cached, displayedAt ?? null);
  }, [ready, displayedAt]);

  // Toggle radar visibility without rebuilding the source.
  useEffect(() => {
    if (!ready || !mapRef.current) return;
    const map = mapRef.current;
    const framesActive = (effectiveFrames?.length ?? 0) > 0;
    setLayerVisibility(map, RADAR_LAYER_ID, showRadar && !framesActive);
  }, [ready, showRadar, effectiveFrames]);

  // Surface the radar source's tile-load state to the parent. The /map
  // auto-loop uses it to skip a frame when the previous frame's tiles
  // are still in flight — pacing the loop against actual server
  // throughput rather than a fixed interval. We track loading via two
  // events:
  //
  //   - ``dataloading`` on the radar source: at least one tile is
  //     mid-fetch → loading = true
  //   - ``idle`` on the map: nothing left to load → loading = false
  //
  // The pair are sticky from the parent's perspective: dataloading
  // can fire multiple times before the matching idle, but
  // ``onRadarLoadingChange`` is only invoked when the boolean
  // actually flips, so the parent isn't spammed.
  useEffect(() => {
    if (!ready || !mapRef.current) return;
    const map = mapRef.current;

    const handleDataLoading = (event: { sourceId?: string }) => {
      // Match either the legacy single source or any per-frame source
      // (multi-source mode prefixes the fileKey onto the source ID).
      const id = event.sourceId;
      if (id === undefined) return;
      if (id !== RADAR_SOURCE_ID && !id.startsWith(RADAR_FRAME_SOURCE_PREFIX)) {
        return;
      }
      setRadarLoading(true);
    };
    const handleIdle = () => setRadarLoading(false);

    map.on("dataloading", handleDataLoading);
    map.on("idle", handleIdle);
    return () => {
      map.off("dataloading", handleDataLoading);
      map.off("idle", handleIdle);
    };
  }, [ready, setRadarLoading]);

  // Legacy single-source live mode — only reachable when ``TILES_BASE``
  // is unset and no fileKey has resolved yet (cold load before
  // /v1/mrms/latest comes back, or local dev without R2). Periodically
  // swap the cache-bust query so MapLibre re-fetches the live endpoint
  // and the user sees fresh grids as they materialise.
  //
  // Skipped entirely when ``effectiveFrames`` is active — pinned and
  // loop modes both go through the multi-source path below, which
  // avoids the ``setTiles()`` cache-reset that would otherwise blank
  // the radar for ~30-50s on every grid swap.
  useEffect(() => {
    if (TILES_BASE !== null) return;
    if (!ready || !showRadar) return;
    if ((effectiveFrames?.length ?? 0) > 0) return;
    if (radarFileKey !== null) return;
    const swap = () => {
      const map = mapRef.current;
      if (!map) return;
      const source = map.getSource(RADAR_SOURCE_ID);
      if (!source) return;
      // setTiles() is the documented way to swap a raster source's URL
      // template without losing the layer's place in the stack.
      // Casting via unknown — MapLibre's runtime exposes setTiles on
      // raster sources but the static .d.ts types it as part of an
      // internal interface only.
      (source as unknown as { setTiles?: (tiles: string[]) => void }).setTiles?.(
        [buildRadarTileUrl(null)],
      );
    };
    swap();
    const id = setInterval(swap, RADAR_REFRESH_INTERVAL_MS);
    return () => clearInterval(id);
  }, [ready, showRadar, radarFileKey, effectiveFrames]);

  // Multi-source mode: reconcile per-frame radar sources/layers with
  // ``effectiveFrames``. Each fileKey gets its own MapLibre raster
  // source so MapLibre's per-source tile cache survives across loop
  // iterations and live-mode pin swaps — the architectural fix for
  // both the "iter 1 sharp, iter 2 blurry" loop symptom and the
  // "tiles disappear when MRMS publishes a new grid" live symptom
  // (see ``effectiveFrames`` docstring).
  //
  // Sources stay invisible (``visibility: none``) until the active
  // frame matches; the visibility-toggle effect below picks the
  // currently-active one. ``visibility: none`` also tells MapLibre
  // *not* to fetch tiles for invisible sources, so adding 19 sources
  // up front doesn't fan out into 19× the initial bandwidth — each
  // source only fetches when the loop reaches its frame.
  //
  // Teardown is guarded against the currently-visible frame: when
  // ``effectiveFrames`` shrinks and the previously-visible key drops
  // out (e.g. live mode swapping from A to [B]), we keep A's source
  // alive so the visibility effect can cross-fade through it. The
  // idle handler in that effect actually removes A once tiles for
  // B are painted.
  useEffect(() => {
    if (!ready || !mapRef.current) return;
    const map = mapRef.current;
    const beforeLabels = firstSymbolLayerId(map);
    const desired = new Set((effectiveFrames ?? []).map((f) => f.fileKey));
    const existing = frameSourceKeysRef.current;

    for (const fileKey of desired) {
      if (existing.has(fileKey)) continue;
      const sourceId = frameSourceId(fileKey);
      const layerId = frameLayerId(fileKey);
      // Defensive: the underlying map may have already had the source
      // added by a stale ref state — getSource is the authoritative check.
      if (!map.getSource(sourceId)) {
        map.addSource(sourceId, {
          type: "raster",
          tiles: [buildRadarTileUrl(fileKey)],
          tileSize: 256,
          minzoom: 0,
          maxzoom: RADAR_MAX_ZOOM,
          bounds: RADAR_BOUNDS,
          attribution: "MRMS · NOAA / NSSL",
        });
      }
      if (!map.getLayer(layerId)) {
        map.addLayer(
          {
            id: layerId,
            type: "raster",
            source: sourceId,
            layout: { visibility: "none" },
            paint: {
              "raster-opacity": 0.78,
              "raster-resampling": "linear",
              "raster-fade-duration": RADAR_FRAME_FADE_MS,
            },
          },
          beforeLabels,
        );
      }
      existing.add(fileKey);
    }

    // Tear down sources for fileKeys that dropped out of the active
    // window — but preserve ``visibleFrameKeyRef.current`` so the
    // cross-fade in the visibility effect has something to fade from.
    // The visibility effect drops the previous source once tiles for
    // the new target are painted; without this guard, a live-mode
    // ``radarFileKey`` change from A → B would tear down A here
    // before B's tiles arrive, reintroducing the blank-radar gap.
    const visibleKey = visibleFrameKeyRef.current;
    for (const fileKey of [...existing]) {
      if (desired.has(fileKey)) continue;
      if (fileKey === visibleKey) continue;
      const sourceId = frameSourceId(fileKey);
      const layerId = frameLayerId(fileKey);
      if (map.getLayer(layerId)) map.removeLayer(layerId);
      if (map.getSource(sourceId)) map.removeSource(sourceId);
      existing.delete(fileKey);
      frameTileLoadStatesRef.current.delete(fileKey);
    }
  }, [ready, effectiveFrames]);

  // Track the exact visible-tile attempt set for each frame. ``dataloading``
  // marks a requested tile pending and ``sourcedata`` marks that same tile
  // decoded. An aborted request remains in the attempt denominator unless a
  // viewport move clears the whole cohort; otherwise hiding a timed-out layer
  // could erase precisely the missing tiles and certify a partial frame.
  useEffect(() => {
    if (!ready || !mapRef.current) return;
    const map = mapRef.current;
    const stateFor = (fileKey: string): FrameTileLoadState => {
      const existing = frameTileLoadStatesRef.current.get(fileKey);
      if (existing) return existing;
      const created: FrameTileLoadState = {
        requested: new Set(),
        loaded: new Set(),
      };
      frameTileLoadStatesRef.current.set(fileKey, created);
      return created;
    };
    const handleDataLoading = (event: RadarTileEvent) => {
      const fileKey = frameKeyFromSourceId(event.sourceId);
      const tileKey = tileKeyFromEvent(event);
      if (fileKey === null || tileKey === null) return;
      const state = stateFor(fileKey);
      state.requested.add(tileKey);
      // A repeated request is a new attempt. It must decode again before the
      // frame can be considered complete; a historical success is not proof
      // that the currently requested tile is paintable.
      state.loaded.delete(tileKey);
    };
    const handleSourceData = (event: RadarTileEvent) => {
      const fileKey = frameKeyFromSourceId(event.sourceId);
      const tileKey = tileKeyFromEvent(event);
      if (fileKey === null || tileKey === null || !event.tile) return;
      const state = stateFor(fileKey);
      state.requested.add(tileKey);
      state.loaded.add(tileKey);
    };
    const handleDataAbort = (event: RadarTileEvent) => {
      const fileKey = frameKeyFromSourceId(event.sourceId);
      const tileKey = tileKeyFromEvent(event);
      if (fileKey === null || tileKey === null) return;
      const state = frameTileLoadStatesRef.current.get(fileKey);
      // Viewport animation legitimately retires offscreen parent/child tiles;
      // remove those from the moving cohort. Layer-hide/timeouts are not a
      // viewport change, so their aborted tiles stay unsatisfied.
      if (viewportMovingRef.current) state?.requested.delete(tileKey);
      state?.loaded.delete(tileKey);
    };
    const handleViewportMoveStart = () => {
      viewportMovingRef.current = true;
      frameTileLoadStatesRef.current.clear();
      setFrameSwapRetry(null);
      setFrameViewportRevision((revision) => revision + 1);
    };
    const handleViewportMoveEnd = () => {
      viewportMovingRef.current = false;
      frameTileLoadStatesRef.current.clear();

      // Rebuild only an uncommitted candidate source. setTiles with the same
      // immutable URL deliberately reloads MapLibre's source cache so the
      // stable post-move viewport emits a fresh, exact tile cohort; the
      // already committed frame remains untouched and painted underneath.
      const targetKey = radarTargetKeyRef.current;
      if (targetKey !== null && targetKey !== visibleFrameKeyRef.current) {
        const source = map.getSource(frameSourceId(targetKey)) as
          | { setTiles?: (tiles: string[]) => unknown }
          | undefined;
        source?.setTiles?.([buildRadarTileUrl(targetKey)]);
      }
      setFrameSwapRetry(null);
      setFrameViewportRevision((revision) => revision + 1);
    };
    map.on("dataloading", handleDataLoading);
    map.on("sourcedata", handleSourceData);
    map.on("dataabort", handleDataAbort);
    map.on("movestart", handleViewportMoveStart);
    map.on("moveend", handleViewportMoveEnd);
    return () => {
      map.off("dataloading", handleDataLoading);
      map.off("sourcedata", handleSourceData);
      map.off("dataabort", handleDataAbort);
      map.off("movestart", handleViewportMoveStart);
      map.off("moveend", handleViewportMoveEnd);
    };
  }, [ready]);

  // Frame visibility. In multi-source mode we reveal the target frame
  // immediately, but keep the previous frame visible until MapLibre
  // reaches idle. That makes swaps additive while tiles are in flight:
  // the new frame paints over the old one as it arrives instead of
  // blanking the radar layer first.
  //
  // After idle, the previous frame is hidden — and if it's no longer
  // in ``effectiveFrames`` (live-mode pin swap, not loop), its
  // source/layer is removed entirely so we don't accumulate stale
  // radar sources over time.
  useEffect(() => {
    if (!ready || !mapRef.current) return;
    const map = mapRef.current;
    const framesActive = (effectiveFrames?.length ?? 0) > 0;

    const hideAllFrameLayers = (clearCommittedFrame: boolean) => {
      for (const fileKey of frameSourceKeysRef.current) {
        setLayerVisibility(map, frameLayerId(fileKey), false);
      }
      if (clearCommittedFrame) visibleFrameKeyRef.current = null;
    };

    if (!framesActive || !showRadar || radarFileKey === null) {
      // A visibility-only toggle must not forget the last frame that passed
      // exact-cohort validation. If a replacement is still incomplete when
      // radar is re-enabled, that committed frame remains the safe fallback.
      // Map teardown clears the ref separately; inactive frame mode has no
      // source that can remain a valid fallback, so clear it only there.
      hideAllFrameLayers(!framesActive);
      if (framesActive) setLayerVisibility(map, RADAR_LAYER_ID, false);
      return;
    }

    setLayerVisibility(map, RADAR_LAYER_ID, false);
    const previousKey = visibleFrameKeyRef.current;
    const targetKey = radarFileKey;
    const retryAttempt =
      frameSwapRetry?.targetKey === targetKey &&
      frameSwapRetry.previousKey === previousKey
        ? frameSwapRetry.attempt
        : 0;

    for (const fileKey of frameSourceKeysRef.current) {
      const visible = fileKey === targetKey || fileKey === previousKey;
      setLayerVisibility(map, frameLayerId(fileKey), visible);
      // Keep the candidate paint-transparent while MapLibre fetches it. The
      // source remains layout-visible (and therefore loads), but users see a
      // coherent last-known-good frame instead of a checkerboard during the
      // validation window.
      setLayerOpacity(
        map,
        frameLayerId(fileKey),
        fileKey === targetKey && previousKey !== null && previousKey !== targetKey
          ? 0
          : 0.78,
      );
    }

    const dropStaleSource = (fileKey: string): void => {
      const sourceId = frameSourceId(fileKey);
      const layerId = frameLayerId(fileKey);
      if (map.getLayer(layerId)) map.removeLayer(layerId);
      if (map.getSource(sourceId)) map.removeSource(sourceId);
      frameSourceKeysRef.current.delete(fileKey);
      frameTileLoadStatesRef.current.delete(fileKey);
    };

    const hideStaleFrames = () => {
      for (const fileKey of frameSourceKeysRef.current) {
        const isTarget = fileKey === targetKey;
        setLayerVisibility(map, frameLayerId(fileKey), isTarget);
        if (isTarget) setLayerOpacity(map, frameLayerId(fileKey), 0.78);
      }
      // Reconciliation guards ``previousKey`` from teardown so the
      // cross-fade has something to paint. Now that the new tiles
      // are live, drop it — unless it's still part of the active
      // frame set (loop mode keeps the window's frames alive
      // intentionally so wrap-around is instant).
      if (previousKey && previousKey !== targetKey) {
        const desired = new Set(
          (effectiveFrames ?? []).map((f) => f.fileKey),
        );
        if (!desired.has(previousKey)) dropStaleSource(previousKey);
      }
      // This ref tracks the committed, user-visible frame—not merely the
      // candidate currently loading behind it. Viewport-driven effect reruns
      // must keep validating against the last known good key.
      visibleFrameKeyRef.current = targetKey;
    };

    const restorePreviousFrame = () => {
      for (const fileKey of frameSourceKeysRef.current) {
        const isPrevious = fileKey === previousKey;
        setLayerVisibility(map, frameLayerId(fileKey), isPrevious);
        setLayerOpacity(map, frameLayerId(fileKey), isPrevious ? 0.78 : 0);
      }
      visibleFrameKeyRef.current = previousKey;
      // An all-404 source may never drive the map-wide loading tracker back
      // to idle. The failed target is hidden now, so let the loop continue
      // from the last frame that actually painted.
      setRadarLoading(false);
    };

    const targetFrameIsComplete = (): boolean => {
      const tileState = frameTileLoadStatesRef.current.get(targetKey);
      const requiredTileKeys =
        retryAttempt > 0 && frameSwapRetry !== null
          ? frameSwapRetry.requiredTileKeys
          : [...(tileState?.requested ?? [])];
      return (
        tileState !== undefined &&
        requiredTileKeys.length > 0 &&
        requiredTileKeys.every((tileKey) => tileState.loaded.has(tileKey))
      );
    };

    if (previousKey && previousKey !== targetKey) {
      // ``idle`` only means requests settled; MapLibre treats 404 tiles as
      // settled too. Promote the target only when every requested viewport
      // tile emitted a successful sourcedata event. Otherwise roll back to
      // the last-known-good frame instead of accepting a partial pyramid.
      // A timeout retry may find that the original request completed while
      // React was restoring the previous layer. Promote it immediately
      // instead of waiting for an idle event that has already fired.
      if (targetFrameIsComplete()) {
        hideStaleFrames();
        return;
      }

      let done = false;
      let timer: number | undefined;
      const finishFrameSwap = (timedOut: boolean): void => {
        if (done) return;
        done = true;
        map.off("idle", handleIdle);
        if (timer !== undefined) window.clearTimeout(timer);
        if (targetFrameIsComplete()) {
          hideStaleFrames();
        } else {
          // Snapshot the original attempt's denominator before hiding the
          // target emits dataabort and mutates its live tracking set.
          const requiredTileKeys =
            retryAttempt > 0 && frameSwapRetry !== null
              ? frameSwapRetry.requiredTileKeys
              : [
                  ...(frameTileLoadStatesRef.current.get(targetKey)
                    ?.requested ?? []),
                ];
          // A timeout is ambiguous: requests may still be healthy but slow.
          // Keep both layout-visible (candidate opacity remains zero) so its
          // in-flight requests are not aborted, and replace only the guard
          // with an exponentially longer one. A settled incomplete frame, or
          // a candidate that exhausts every guard, rolls back definitively.
          if (
            timedOut &&
            retryAttempt < RADAR_FRAME_MAX_TIMEOUT_RETRIES
          ) {
            setFrameSwapRetry({
              targetKey,
              previousKey,
              attempt: retryAttempt + 1,
              requiredTileKeys,
            });
          } else {
            restorePreviousFrame();
          }
        }
      };
      const handleIdle = (): void => finishFrameSwap(false);
      map.once("idle", handleIdle);
      timer = window.setTimeout(
        () => finishFrameSwap(true),
        RADAR_FRAME_LOAD_TIMEOUT_MS * 2 ** retryAttempt,
      );
      return () => {
        map.off("idle", handleIdle);
        if (timer !== undefined) window.clearTimeout(timer);
      };
    }
    hideStaleFrames();
  }, [
    ready,
    radarFileKey,
    showRadar,
    effectiveFrames,
    frameSwapRetry,
    frameViewportRevision,
    setRadarLoading,
  ]);

  // Prefetch a bounded center-biased subset of the next loop frame's
  // tiles. This is intentionally modest: MapLibre remains the only
  // full-frame tile loader, while the Image() lookahead just reduces
  // the perceived latency at the center of the viewport.
  useEffect(() => {
    if (!ready || !showRadar) return;
    if (!prefetchNextFileKey) return;
    if (prefetchNextFileKey === radarFileKey) return; // already on screen
    const map = mapRef.current;
    if (!map) return;
    const tiles = prioritizedTileCoords(
      visibleTileCoords(map),
      RADAR_PREFETCH_MAX_TILES,
    );
    if (tiles.length === 0) return;
    const urlTemplate = buildRadarTileUrl(prefetchNextFileKey);
    const completed = prefetchedTileUrlsRef.current;
    const inFlight = prefetchInFlightUrlsRef.current;
    const requested: TilePrefetchRequest[] = [];
    for (const { z, x, y } of tiles) {
      const url = urlTemplate
        .replace("{z}", String(z))
        .replace("{x}", String(x))
        .replace("{y}", String(y));
      if (completed.has(url) || inFlight.has(url)) continue;
      const img = new Image();
      const request: TilePrefetchRequest = { done: false, img, url };
      inFlight.add(url);
      img.decoding = "async";
      img.onload = () => {
        request.done = true;
        inFlight.delete(url);
        rememberPrefetchedTileUrl(completed, url);
      };
      img.onerror = () => {
        request.done = true;
        inFlight.delete(url);
      };
      img.src = url;
      requested.push(request);
    }
    return () => {
      for (const request of requested) {
        if (request.done) continue;
        request.img.onload = null;
        request.img.onerror = null;
        request.img.src = "";
        inFlight.delete(request.url);
      }
    };
  }, [ready, showRadar, prefetchNextFileKey, radarFileKey]);

  function applyToSource(
    collection: AlertFeatureCollection,
    asOf: Date | null,
  ): void {
    if (!mapRef.current) return;
    const source = mapRef.current.getSource(SOURCE_ID) as GeoJSONSource | undefined;
    if (!source) return;
    const features = collection.features.filter((f) => {
      if (f.geometry === null) return false;
      if (!asOf) return true;
      return wasActiveAt(f, asOf);
    });
    // Cast via unknown because the SDK's `coordinates: unknown` is
    // intentionally looser than the geojson lib's recursive number-array
    // types — MapLibre accepts the shape at runtime regardless.
    const filtered = {
      type: "FeatureCollection" as const,
      features,
    } as unknown as FeatureCollection<Geometry, GeoJsonProperties>;
    source.setData(filtered);
  }

  return (
    <div className="relative h-full w-full">
      <div
        ref={containerRef}
        style={{ width: "100%", height: "100%" }}
      />
      {hideLegend ? null : <Legend showRadar={showRadar} />}
      {error ? (
        <div className="absolute bottom-3 left-3 rounded-md border border-warning/40 bg-bg/85 px-3 py-2 text-xs text-warning shadow-lg backdrop-blur">
          <StatusDot tone="warning" label={error} />
        </div>
      ) : null}
      {selected ? (
        <AlertDetailCard
          feature={selected}
          onClose={() => setSelected(null)}
        />
      ) : null}
    </div>
  );
}

// Pinned to the same dBZ stops as `aeroza/tiles/colormap.py` so the on-map
// legend tells the truth about what the user is looking at. Two stops
// per row keeps the strip readable at 12rem wide.
const DBZ_LEGEND_STOPS: ReadonlyArray<{ dbz: number; color: string }> = [
  { dbz: 5, color: "#04e9e7" },
  { dbz: 15, color: "#0300f4" },
  { dbz: 25, color: "#01c501" },
  { dbz: 35, color: "#fdf802" },
  { dbz: 45, color: "#fd9500" },
  { dbz: 55, color: "#d40000" },
  { dbz: 65, color: "#f800fd" },
];

function Legend({ showRadar }: { showRadar: boolean }) {
  return (
    <div className="absolute bottom-3 right-3 z-10 flex flex-col gap-2 rounded-lg border border-border/60 bg-bg/85 px-3 py-2 text-[11px] shadow-lg backdrop-blur">
      <div>
        <div className="mb-1 font-mono text-[10px] uppercase tracking-wider text-muted">
          Severity
        </div>
        <ul className="flex flex-col gap-1">
          {SEVERITY_ORDER.map((s) => (
            <li key={s} className="flex items-center gap-2 text-text">
              <span
                className="inline-block h-2.5 w-3.5 rounded-sm"
                style={{ background: SEVERITY_FILL_COLOR[s], opacity: 0.55 }}
              />
              <span>{s}</span>
            </li>
          ))}
        </ul>
      </div>
      {showRadar ? <DbzRampLegend /> : null}
    </div>
  );
}

function DbzRampLegend() {
  // CSS gradient mirrors the discrete stops used by the server-side
  // colormap. Linear-RGB blending here matches the renderer's behaviour
  // closely enough for a legend; the on-map echoes are the source of
  // truth for visible colour.
  const gradient = `linear-gradient(to right, ${DBZ_LEGEND_STOPS.map(
    (s, i) =>
      `${s.color} ${(i / (DBZ_LEGEND_STOPS.length - 1)) * 100}%`,
  ).join(", ")})`;
  return (
    <div className="border-t border-border/40 pt-2">
      <div
        className="mb-1 flex items-center gap-1 font-mono text-[10px] uppercase tracking-wider text-muted"
        title={
          // Inline tooltip — most viewers know dBZ but a few don't, and a
          // one-line explainer beats them having to leave the map. The
          // 35 dBZ anchor connects this legend to the calibration
          // panel's POD/FAR/CSI threshold so the two surfaces visibly
          // talk about the same number.
          "Decibel-relative-to-Z. Logarithmic radar reflectivity, integrating drop size and rate. " +
          "Light rain ~20 · moderate ~30 · 35+ is operational meteorology's 'convective cell' cutoff (matches /calibration's threshold) · 50+ likely large hail or intense storms."
        }
      >
        <span>Reflectivity (dBZ)</span>
        <span aria-hidden className="rounded-full border border-border/60 px-1 text-[8px] leading-tight text-muted/70">
          ?
        </span>
      </div>
      <div
        className="h-2 w-44 rounded-sm"
        style={{ background: gradient, opacity: 0.85 }}
        aria-hidden
      />
      <div className="mt-1 flex justify-between font-mono text-[9px] text-muted">
        <span>5</span>
        <span>25</span>
        <span title="Operational 'convective cell' cutoff — the threshold the /calibration page scores POD/FAR/CSI at by default">
          35
        </span>
        <span>50</span>
        <span>65+</span>
      </div>
    </div>
  );
}

function AlertDetailCard({
  feature,
  onClose,
}: {
  feature: AlertFeature;
  onClose: () => void;
}) {
  const p = feature.properties;
  return (
    <aside className="absolute right-3 top-3 z-10 max-h-[calc(100%-1.5rem)] w-[22rem] overflow-y-auto rounded-xl border border-border/60 bg-bg/90 p-4 shadow-2xl backdrop-blur">
      <div className="mb-2 flex items-start justify-between gap-3">
        <div className="min-w-0">
          <div className="flex items-center gap-2">
            <SeverityBadge severity={p.severity} />
            <h3 className="truncate text-sm font-semibold text-text">{p.event}</h3>
          </div>
          <p className="mt-0.5 truncate font-mono text-[10px] text-muted">
            {p.senderName ?? "—"}
          </p>
        </div>
        <button
          type="button"
          onClick={onClose}
          className="rounded-md border border-border/60 px-1.5 py-0.5 text-xs text-muted hover:border-accent/50 hover:text-accent"
          aria-label="Close detail"
        >
          ✕
        </button>
      </div>

      {p.headline ? (
        <p className="mb-3 text-xs leading-relaxed text-text/90">{p.headline}</p>
      ) : null}

      <dl className="grid grid-cols-[7rem_1fr] gap-x-2 gap-y-1.5 text-[11px]">
        <DetailRow label="Urgency" value={p.urgency} />
        <DetailRow label="Certainty" value={p.certainty} />
        <DetailRow label="Areas" value={p.areaDesc} />
        <DetailRow
          label="Effective"
          value={p.effective ? new Date(p.effective).toLocaleString() : "—"}
        />
        <DetailRow
          label="Onset"
          value={p.onset ? new Date(p.onset).toLocaleString() : "—"}
        />
        <DetailRow
          label="Expires"
          value={p.expires ? new Date(p.expires).toLocaleString() : "—"}
        />
        <DetailRow
          label="Ends"
          value={p.ends ? new Date(p.ends).toLocaleString() : "—"}
        />
      </dl>

      <p className="mt-3 break-all font-mono text-[9px] text-muted/60">{p.id}</p>
    </aside>
  );
}

function DetailRow({ label, value }: { label: string; value: string | null | undefined }) {
  return (
    <>
      <dt className="font-mono uppercase tracking-wide text-muted/80">{label}</dt>
      <dd className="text-text">{value ?? "—"}</dd>
    </>
  );
}

/**
 * Build the radar tile URL template for the MapLibre raster source.
 *
 * Live mode (no fileKey): cache-busts on every call so MapLibre re-fetches
 * tiles when we swap the URL — surfacing freshly-materialised grids.
 *
 * Pinned mode (fileKey set): asks the server for the specific grid's
 * tiles. The fileKey is encoded with `encodeURIComponent` because real
 * MRMS keys carry slashes (`CONUS/.../MergedReflectivityComposite_...`)
 * and the route's query parser treats them as opaque.
 */
function buildRadarTileUrl(fileKey: string | null): string {
  // Pinned mode: production hits the static R2 origin
  // (``tiles.aeroza.app/{fileKey}/{z}/{x}/{y}.webp``); local dev
  // falls through to the on-demand FastAPI route. Either way the
  // URL is a MapLibre raster-source template — the ``{z}/{x}/{y}``
  // placeholders are filled per-request by MapLibre, not by us.
  if (fileKey !== null) {
    return buildRadarTileUrlTemplate(fileKey, "webp");
  }
  // Live mode (no pinned fileKey) is only reachable on the legacy
  // FastAPI fallback path — once ``TILES_BASE`` is configured, the
  // map page resolves to a concrete fileKey via ``/v1/mrms/latest``
  // before it ever asks for a tile template here.
  return buildLiveRadarTileUrlTemplate();
}

interface TileCoord {
  z: number;
  x: number;
  y: number;
}

interface TilePrefetchRequest {
  done: boolean;
  img: HTMLImageElement;
  url: string;
}

function rememberPrefetchedTileUrl(cache: Set<string>, url: string): void {
  cache.add(url);
  while (cache.size > PREFETCHED_TILE_URL_LIMIT) {
    const oldest = cache.values().next().value;
    if (oldest === undefined) return;
    cache.delete(oldest);
  }
}

function prioritizedTileCoords(
  coords: ReadonlyArray<TileCoord>,
  maxTiles: number,
): TileCoord[] {
  if (coords.length <= maxTiles) return [...coords];
  const centerX = coords.reduce((sum, coord) => sum + coord.x, 0) / coords.length;
  const centerY = coords.reduce((sum, coord) => sum + coord.y, 0) / coords.length;
  return [...coords]
    .sort((a, b) => {
      const aDist = Math.abs(a.x - centerX) + Math.abs(a.y - centerY);
      const bDist = Math.abs(b.x - centerX) + Math.abs(b.y - centerY);
      return aDist - bDist;
    })
    .slice(0, maxTiles);
}

/**
 * Compute the slippy-tile coords currently inside the map's viewport.
 *
 * Standard XYZ tile math: ``2^z`` total tiles per axis at zoom ``z``;
 * x is uniform in longitude, y is the Mercator latitude formula.
 * MapLibre's ``getZoom()`` returns a fractional zoom — we round it, then
 * clamp to the highest published radar zoom so the lookahead requests the
 * same overzoomed source tile that the visible raster consumes.
 *
 * The bounds intersect is conservative — for tiles partially in
 * view we still prefetch them so a tiny pan during the loop doesn't
 * flash an unprefetched edge.
 */
function visibleTileCoords(map: MapLibreMap): TileCoord[] {
  const z = Math.min(RADAR_MAX_ZOOM, Math.round(map.getZoom()));
  if (z < 0) return [];
  const bounds = map.getBounds();
  const n = 1 << z;

  const lonToX = (lon: number): number =>
    Math.floor(((lon + 180) / 360) * n);
  const latToY = (lat: number): number => {
    const clamped = Math.max(-85.0511, Math.min(85.0511, lat));
    const rad = (clamped * Math.PI) / 180;
    return Math.floor(
      ((1 - Math.log(Math.tan(rad) + 1 / Math.cos(rad)) / Math.PI) / 2) * n,
    );
  };

  // Intersect the viewport with the source coverage before generating XYZ
  // coordinates. Panning into the Atlantic/Pacific should produce no
  // speculative image requests, while a viewport straddling the boundary
  // still warms the tiles that genuinely overlap CONUS.
  const west = Math.max(bounds.getWest(), RADAR_BOUNDS[0]);
  const east = Math.min(bounds.getEast(), RADAR_BOUNDS[2]);
  const south = Math.max(bounds.getSouth(), RADAR_BOUNDS[1]);
  const north = Math.min(bounds.getNorth(), RADAR_BOUNDS[3]);
  if (west > east || south > north) return [];

  const xMin = Math.max(0, Math.min(n - 1, lonToX(west)));
  const xMax = Math.max(0, Math.min(n - 1, lonToX(east)));
  // Mercator y grows southward; north is the smaller index.
  const yMin = Math.max(0, Math.min(n - 1, latToY(north)));
  const yMax = Math.max(0, Math.min(n - 1, latToY(south)));

  const coords: TileCoord[] = [];
  for (let x = xMin; x <= xMax; x += 1) {
    for (let y = yMin; y <= yMax; y += 1) {
      coords.push({ z, x, y });
    }
  }
  return coords;
}
