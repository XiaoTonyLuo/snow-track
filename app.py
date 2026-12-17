#!/usr/bin/env python3
"""Snow Track: local dashboard server for ski resort snowfall forecasts.

Fetches multi-model forecasts from Open-Meteo (free, no API key) and serves
a static dashboard plus a cached JSON API.
"""

import argparse
import json
import mimetypes
import os
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

ROOT = os.path.dirname(os.path.abspath(__file__))
CONFIG_PATH = os.path.join(ROOT, "resorts.json")
STATIC_DIR = os.path.join(ROOT, "static")
STATIC_DATA_PATH = os.path.join(STATIC_DIR, "data.json")
CACHE_PATH = os.path.join(ROOT, "data", "cache.json")

API_URL = "https://api.open-meteo.com/v1/forecast"
CACHE_TTL = 15 * 60
FORCE_MIN_INTERVAL = 60

HOURLY_VARS = [
    "snowfall",
    "rain",
    "showers",
    "precipitation",
    "temperature_2m",
    "wind_speed_10m",
    "wind_gusts_10m",
    "snow_depth",
    "freezing_level_height",
]
DAILY_VARS = [
    "snowfall_sum",
    "rain_sum",
    "showers_sum",
    "temperature_2m_max",
    "temperature_2m_min",
    "wind_gusts_10m_max",
    "precipitation_sum",
]
DIGITS = {
    "snowfall": 2,
    "rain": 2,
    "showers": 2,
    "precipitation": 1,
    "temperature_2m": 1,
    "wind_speed_10m": 1,
    "wind_gusts_10m": 1,
    "snow_depth": 3,
    "freezing_level_height": 0,
    "snowfall_sum": 2,
    "rain_sum": 1,
    "showers_sum": 1,
    "temperature_2m_max": 1,
    "temperature_2m_min": 1,
    "wind_gusts_10m_max": 1,
    "precipitation_sum": 1,
}

_lock = threading.Lock()
_state = {"config": None, "payload": None, "fetched_at": 0.0}


def load_config():
    with open(CONFIG_PATH, "r", encoding="utf-8") as f:
        return json.load(f)


def _clean(values, digits):
    if values is None:
        return None
    return [None if v is None else round(v, digits) for v in values]


def _urlopen_json(url, attempts=5):
    for attempt in range(attempts):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "snow-track/1.0"})
            with urllib.request.urlopen(req, timeout=30) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            retryable = exc.code in (429, 500, 502, 503, 504)
            if not retryable or attempt == attempts - 1:
                raise
            retry_after = exc.headers.get("Retry-After")
            delay = float(retry_after) if retry_after and retry_after.isdigit() else 2.0 * (2 ** attempt)
            time.sleep(min(delay, 15))
        except urllib.error.URLError:
            if attempt == attempts - 1:
                raise
            time.sleep(2.0 * (2 ** attempt))
    raise RuntimeError("unreachable")


POINT_ORDER = ["top", "mid", "base"]
POINT_LABELS = {"top": "山顶", "mid": "半山", "base": "山脚"}


def _avg_series(series_list, digits):
    n = len(series_list[0])
    out = []
    for i in range(n):
        vals = [s[i] for s in series_list if s[i] is not None]
        out.append(round(sum(vals) / len(vals), digits) if vals else None)
    return out


def _add_consensus(point_models, models):
    members = [m for m in models if m != "best_match" and m in point_models]
    if len(members) < 2:
        return
    hourly = {"time": point_models[members[0]]["hourly"]["time"]}
    daily = {"time": point_models[members[0]]["daily"]["time"]}
    for v in HOURLY_VARS:
        series = [point_models[m]["hourly"].get(v) for m in members]
        series = [s for s in series if s is not None]
        hourly[v] = _avg_series(series, DIGITS[v]) if series else None
    for v in DAILY_VARS:
        series = [point_models[m]["daily"].get(v) for m in members]
        series = [s for s in series if s is not None]
        daily[v] = _avg_series(series, DIGITS[v]) if series else None
    point_models["consensus"] = {"hourly": hourly, "daily": daily}


def _daily_from_hourly(hourly):
    time = hourly.get("time") or []
    dates = []
    groups = []
    for i, t in enumerate(time):
        day = t[:10]
        if not dates or dates[-1] != day:
            dates.append(day)
            groups.append([])
        groups[-1].append(i)

    def agg(arr, fn, digits):
        if not arr:
            return None
        out = []
        for ids in groups:
            vals = [arr[i] for i in ids if arr[i] is not None]
            out.append(round(fn(vals), digits) if vals else None)
        return out

    return {
        "time": dates,
        "snowfall_sum": agg(hourly.get("snowfall"), sum, 2),
        "rain_sum": agg(hourly.get("rain"), sum, 1),
        "showers_sum": agg(hourly.get("showers"), sum, 1),
        "temperature_2m_max": agg(hourly.get("temperature_2m"), max, 1),
        "temperature_2m_min": agg(hourly.get("temperature_2m"), min, 1),
        "wind_gusts_10m_max": agg(hourly.get("wind_gusts_10m"), max, 1),
        "precipitation_sum": agg(hourly.get("precipitation"), sum, 1),
    }


def _parse_point(point_data, models):
    hourly_raw = point_data.get("hourly", {})
    hourly_time = hourly_raw.get("time", [])

    models_out = {}
    for m in models:
        if f"snowfall_{m}" not in hourly_raw:
            continue
        hourly = {"time": hourly_time}
        for v in HOURLY_VARS:
            hourly[v] = _clean(hourly_raw.get(f"{v}_{m}"), DIGITS[v])
        daily = _daily_from_hourly(hourly)
        has_data = any(
            v is not None
            for k in HOURLY_VARS for v in (hourly.get(k) or [])
        ) or any(
            v is not None
            for k in DAILY_VARS for v in (daily.get(k) or [])
        )
        if not has_data:
            continue
        models_out[m] = {"hourly": hourly, "daily": daily}
    return models_out


def fetch_resort(resort, models, days):
    points_cfg = resort.get("points")
    if not points_cfg:
        points_cfg = {
            "mid": {
                "elevation": resort["elevation"],
                "lat": resort["lat"],
                "lon": resort["lon"],
            }
        }
    keys = [k for k in POINT_ORDER if k in points_cfg] + [
        k for k in points_cfg if k not in POINT_ORDER
    ]
    tz = resort.get("tz", "auto")
    params = {
        "latitude": ",".join(str(points_cfg[k]["lat"]) for k in keys),
        "longitude": ",".join(str(points_cfg[k]["lon"]) for k in keys),
        "hourly": ",".join(HOURLY_VARS),
        "timezone": tz,
        "forecast_days": days,
        "models": ",".join(models),
        "elevation": ",".join(str(points_cfg[k]["elevation"]) for k in keys),
    }
    url = API_URL + "?" + urllib.parse.urlencode(params)
    data = _urlopen_json(url)
    if isinstance(data, dict):
        if data.get("error"):
            raise RuntimeError(data.get("reason", "open-meteo error"))
        data = [data]
    if len(data) != len(keys):
        raise RuntimeError(f"expected {len(keys)} points, got {len(data)}")

    points_out = []
    for key, point_data in zip(keys, data):
        if point_data.get("error"):
            raise RuntimeError(point_data.get("reason", "open-meteo error"))
        point_models = _parse_point(point_data, models)
        if not point_models:
            raise RuntimeError(f"no models returned for point {key}")
        _add_consensus(point_models, models)
        points_out.append({
            "key": key,
            "label": POINT_LABELS.get(key, key),
            **points_cfg[key],
            "tz": tz,
            "grid": {
                "lat": point_data.get("latitude"),
                "lon": point_data.get("longitude"),
                "elevation": point_data.get("elevation"),
            },
            "models": point_models,
        })

    center = points_cfg.get("mid", points_cfg[keys[0]])
    return {
        "id": resort["id"],
        "name": resort["name"],
        "country": resort.get("country", ""),
        "area": resort.get("area", ""),
        "lat": center["lat"],
        "lon": center["lon"],
        "tz": tz,
        "points": points_out,
    }


def fetch_all(cfg, previous=None):
    models = cfg.get("models", ["best_match"])
    payload_models = list(models)
    if "consensus" not in payload_models:
        pos = payload_models.index("best_match") + 1 if "best_match" in payload_models else 0
        payload_models.insert(pos, "consensus")
    days = int(cfg.get("forecast_days", 8))
    resorts = cfg["resorts"]
    prev_by_id = {}
    if previous:
        prev_by_id = {r["id"]: r for r in previous.get("resorts", [])}

    results = [None] * len(resorts)
    errors = []
    with ThreadPoolExecutor(max_workers=min(2, max(1, len(resorts)))) as pool:
        futures = {
            pool.submit(fetch_resort, r, models, days): i
            for i, r in enumerate(resorts)
        }
        for fut, i in futures.items():
            r = resorts[i]
            try:
                results[i] = fut.result()
            except Exception as exc:  # keep serving stale data for this resort
                errors.append({"resort": r["id"], "error": str(exc)})
                if r["id"] in prev_by_id:
                    results[i] = prev_by_id[r["id"]]

    resorts_out = [r for r in results if r is not None]
    if not resorts_out:
        raise RuntimeError("; ".join(e["error"] for e in errors) or "all fetches failed")

    return {
        "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "fetched_at": time.time(),
        "forecast_days": days,
        "models": payload_models,
        "resorts": resorts_out,
        "errors": errors,
    }


def _load_disk_cache():
    try:
        with open(CACHE_PATH, "r", encoding="utf-8") as f:
            return json.load(f)
    except (OSError, ValueError):
        return None


def _save_disk_cache(payload, cfg):
    try:
        os.makedirs(os.path.dirname(CACHE_PATH), exist_ok=True)
        tmp = CACHE_PATH + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump({"config": cfg, "fetched_at": payload["fetched_at"], "payload": payload}, f)
        os.replace(tmp, CACHE_PATH)
    except OSError:
        pass


def _export_static(payload):
    os.makedirs(STATIC_DIR, exist_ok=True)
    tmp = STATIC_DATA_PATH + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False, separators=(",", ":"))
    os.replace(tmp, STATIC_DATA_PATH)


def get_data(force=False, min_interval=FORCE_MIN_INTERVAL):
    with _lock:
        cfg = load_config()
        # Resort IDs survive coordinate edits. Never reuse forecasts for the old locations.
        if _state["config"] != cfg:
            _state.update(config=cfg, payload=None, fetched_at=0.0)
            disk = _load_disk_cache()
            if disk and disk.get("config") == cfg and disk.get("payload"):
                _state["payload"] = disk["payload"]
                _state["fetched_at"] = disk.get("fetched_at", 0.0)
        age = time.time() - _state["fetched_at"]
        if _state["payload"] and not force and age < CACHE_TTL:
            return _state["payload"]
        if _state["payload"] and force and age < min_interval:
            return _state["payload"]
        try:
            payload = fetch_all(cfg, previous=_state["payload"])
            _state["payload"] = payload
            _state["fetched_at"] = payload["fetched_at"]
            _save_disk_cache(payload, cfg)
            return payload
        except Exception as exc:
            if _state["payload"]:
                stale = dict(_state["payload"])
                stale["stale"] = True
                stale["error"] = str(exc)
                return stale
            raise


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        parsed = urllib.parse.urlparse(self.path)
        if parsed.path == "/api/data":
            qs = urllib.parse.parse_qs(parsed.query)
            force = qs.get("force", ["0"])[0] == "1"
            try:
                self._send_json(200, get_data(force=force))
            except Exception as exc:
                self._send_json(502, {"error": str(exc)})
            return
        self._serve_static(parsed.path)

    def _send_json(self, status, obj):
        body = json.dumps(obj, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def _serve_static(self, path):
        rel = "index.html" if path in ("/", "") else path.lstrip("/")
        full = os.path.normpath(os.path.join(STATIC_DIR, rel))
        if not full.startswith(STATIC_DIR + os.sep) or not os.path.isfile(full):
            self.send_error(404, "Not found")
            return
        ctype = mimetypes.guess_type(full)[0] or "application/octet-stream"
        with open(full, "rb") as f:
            body = f.read()
        self.send_response(200)
        self.send_header("Content-Type", ctype + ("; charset=utf-8" if ctype.startswith("text/") or ctype == "application/javascript" else ""))
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, fmt, *args):
        print("[snow-track] " + fmt % args, flush=True)


def main():
    parser = argparse.ArgumentParser(description="Snow Track dashboard server")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8787)
    parser.add_argument("--fetch-only", action="store_true", help="refresh cache and exit")
    args = parser.parse_args()

    if args.fetch_only:
        data = get_data(force=True, min_interval=0)
        if data.get("errors"):
            raise SystemExit(f"fetch incomplete: {data['errors']}")
        _export_static(data)
        print(f"fetched {len(data['resorts'])} resorts at {data['generated_at']}")
        return

    server = ThreadingHTTPServer((args.host, args.port), Handler)
    print(f"Snow Track running at http://{args.host}:{args.port}", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
