"""panoone.mapillary: Mapillary discovery as a first-party plugin (design §20, M2).

It reuses the data engine's Mapillary collector (mapillary-runtime/fetch.py)
and sends its HTTP through the kernel's egress gateway, which adds the access
token, so this process never sees it.

M2 prototype shortcuts, to be replaced: the collector and the SDK are imported
from the repository by relative path, and the collector runs in one worker
thread with its own thread pool.
"""

import asyncio
import json
import os
import re
import sys
import threading
import time
from copy import deepcopy
from pathlib import Path
from urllib.parse import urlencode, urlparse

HERE = os.path.dirname(os.path.abspath(__file__))
REPOSITORY = os.path.normpath(os.path.join(HERE, "..", ".."))
if Path(HERE, "panoone_sdk").is_dir():
    # The standalone package lives outside the application resources.
    REPOSITORY = str(next(root for root in Path(sys.executable).resolve().parents if (root / "mapillary-runtime" / "fetch.py").is_file()))
sys.path.insert(0, os.path.join(REPOSITORY, "sdk", "python", "src"))
sys.path.insert(0, os.path.join(REPOSITORY, "mapillary-runtime"))

from panoone_sdk import PluginError, egress_fetch, run_plugin  # noqa: E402

# The collector writes its own diagnostics; they go to the plugin's data folder (HOME).
os.environ.setdefault("PANOON_DIAGNOSTICS_DIR", os.path.join(os.environ.get("HOME") or HERE, "diagnostics"))

import fetch as engine  # noqa: E402  - the data engine's collector
from collection_recovery import CollectionRequestError, retry_after_seconds  # noqa: E402

NAMESPACE = "mapillary"
BATCH = 1000
GRAPH_LOOKUP_BATCH = 50
IMAGE_ID = re.compile(r"[0-9]{1,32}")
RETRYABLE = (408, 429, 500, 502, 503, 504)
THUMB_FIELDS = ("thumb_256_url", "thumb_1024_url", "thumb_2048_url", "thumb_original_url")
IMAGE_PLAN = json.loads(Path(HERE, "image-plan.json").read_text(encoding="utf-8"))


class GatewayResponse:
    """The parts of a requests.Response the collector reads."""

    def __init__(self, response):
        self.status_code = response.status
        self.headers = {name.title(): value for name, value in response.headers.items()}
        self.content = response.body

    def json(self):
        return json.loads(self.content)


class GatewayFetchManager(engine.FetchManager):
    """The collector with its HTTP sent through the egress gateway."""

    cancelled = None

    def get(self, url, params=None):
        target = urlparse(url)
        if target.scheme != "https" or target.netloc not in ("graph.mapillary.com", "tiles.mapillary.com"):
            raise ValueError("Mapillary 返回了无效的分页地址")
        params = {name: value for name, value in (params or {}).items() if name != "access_token" and value is not None}
        full = url + ("&" if target.query else "?") + urlencode(params) if params else url
        # The graph API takes the token as a header; the vector tiles only as a query parameter.
        tiles = target.netloc == "tiles.mapillary.com"
        inject = None if tiles else {"Authorization": "OAuth {{accessToken}}"}
        inject_query = {"access_token": "{{accessToken}}"} if tiles else None
        for attempt in range(self.retries):
            if self.cancelled is not None and self.cancelled.is_set():
                raise PluginError("cancelled", "the discovery was cancelled", code="cancelled")
            try:
                response = egress_fetch(full, inject=inject, inject_query=inject_query, timeout=self.timeout)
            except PluginError as error:
                if error.category not in ("network", "timeout", "proxy") or attempt + 1 == self.retries:
                    raise
                time.sleep(min(2 ** attempt, 15))
                continue
            if response.status == 200:
                return GatewayResponse(response)
            if response.status not in RETRYABLE:
                response.raise_for_status(message=f"Mapillary 请求失败，HTTP {response.status}")
            self.retry_after = max(self.retry_after, retry_after_seconds(response.headers.get("retry-after", "")))
            if attempt + 1 == self.retries:
                raise CollectionRequestError(f"Mapillary 请求失败，HTTP {response.status}", self.retry_after)
            time.sleep(max(min(2 ** attempt, 15), self.retry_after))
        raise RuntimeError("Mapillary 请求没有返回结果")


def _geometry(region):
    region = region or {}
    if region.get("type") == "Feature":
        region = region.get("geometry") or {}
    if region.get("type") not in ("Polygon", "MultiPolygon"):
        raise PluginError("invalid_data", "region must be a GeoJSON Polygon or MultiPolygon", code="invalid_region")
    return region


async def discover(params, ctx):
    settings = params.get("settings") or {}
    loop = asyncio.get_running_loop()
    scan_cache = params.get("scanCache")
    data_directory = Path(os.environ.get("HOME") or HERE)
    if scan_cache is not None:
        if not isinstance(scan_cache, str) or not re.fullmatch(r"[a-f0-9]{64}", scan_cache):
            raise PluginError("invalid_data", "invalid scan cache", code="invalid_scan_cache")
        data_directory = data_directory / "scan-cache" / scan_cache

    def progress(**event):
        if manager.cancelled.is_set():
            raise PluginError("cancelled", "the discovery was cancelled", code="cancelled")
        # The collector reports from its threads; the SDK context belongs to the event loop.
        if event.get("stage"):
            update = {"stage": event["stage"], "done": event.get("completed", 0), "total": event.get("total"),
                      "unit": "tiles" if event["stage"] == "discovery" else "sequences", "records": event.get("images"),
                      "etaSeconds": event.get("etaSeconds")}
            if event.get("rate") is not None:
                update["rate"] = event["rate"]
            loop.call_soon_threadsafe(ctx.progress, update)

    # The cache of tiles and sequences lives in the plugin's data folder, so a repeated region resumes.
    manager = GatewayFetchManager({
        "accessToken": "gateway",  # placeholder: the gateway adds the real token
        "regionGeometry": _geometry(params.get("region")),
        "outputDir": data_directory,
        "workers": int(settings.get("workers", 8)),
        "timeoutSecs": int(settings.get("timeoutSecs", 30)),
        "retries": int(settings.get("retries", 3)),
    })
    manager.cancelled = threading.Event()
    manager.report = progress
    # Mapillary answers some requests with 5xx for a while. As the app's automatic recovery
    # does, a failed run continues from its checkpoints for the sequences still open; after
    # the last round, the records found so far are kept and the result is marked partial.
    rounds = 0 if scan_cache else max(1, int(settings.get("recoveryRounds", 3)))
    failure = None
    for attempt in range(rounds + 1):
        try:
            path = await asyncio.to_thread(manager.run)
            failure = None
            break
        except asyncio.CancelledError:
            manager.cancelled.set()
            raise
        except CollectionRequestError as error:
            failure = error
            if attempt < rounds:
                await asyncio.sleep(max(error.retry_after or 0, 5 * (attempt + 1)))
    if failure is not None:
        if scan_cache or manager.sequences is None:
            raise PluginError("rate_limited" if failure.retry_after else "network", str(failure), code="mapillary_request_failed",
                              retryable=True, retry_after_ms=round(failure.retry_after * 1000) if failure.retry_after else None) from failure
        path = manager.cache / "images.json"
        manager.checkpoints.export_records(path)
    records = json.loads(path.read_text(encoding="utf-8"))
    for start in range(0, len(records), BATCH):
        batch = records[start:start + BATCH]
        for record in batch:
            record.setdefault("source", NAMESPACE)
            record.setdefault("provider", NAMESPACE)
        await ctx.emit_records(batch, cursor=str(start + len(batch)))
    summary = {"records": len(records), "completeness": "complete" if failure is None else "partial"}
    if failure is not None:
        open_sequences = manager.sequences - manager.checkpoints.completed("sequence")
        summary.update(failedSequences=len(open_sequences), lastError=str(failure))
    result = {"summary": summary}
    if scan_cache:
        result["regionKey"] = engine.region_cache_key(manager.region)
    return result


async def check_credential(params, ctx):
    if params.get("credentialId") != "accessToken":
        raise PluginError("invalid_data", f"panoone.mapillary has no credential {params.get('credentialId')}", code="unknown_credential")
    response = await ctx.fetch("https://graph.mapillary.com/me?fields=id", inject={"Authorization": "OAuth {{accessToken}}"})
    if response.status == 200:
        return {"status": "valid"}
    if response.status in (401, 403):
        return {"status": "invalid", "message": f"Mapillary answered {response.status}"}
    return {"status": "unknown", "message": f"Mapillary answered {response.status}"}


async def parse_ids(params, _ctx):
    if "text" not in params:
        raise PluginError("unsupported", "Mapillary requires inline ID text", code="id_files_unsupported")
    ids = {}
    invalid = []
    for line, text in enumerate(params["text"].splitlines(), 1):
        for value in re.split(r"[\s,;]+", text.lstrip("\ufeff")):
            if not value:
                continue
            if IMAGE_ID.fullmatch(value):
                ids[value] = None
            else:
                invalid.append({"line": line, "source": value, "reason": "invalid_id"})
    return {"ids": list(ids), "invalid": invalid}


async def lookup(params, ctx):
    ids = list(dict.fromkeys(params["ids"]))
    valid = [image_id for image_id in ids if IMAGE_ID.fullmatch(image_id)]
    records = {}
    missing = {image_id: "invalid_id" for image_id in ids if not IMAGE_ID.fullmatch(image_id)}
    for start in range(0, len(valid), GRAPH_LOOKUP_BATCH):
        batch = valid[start:start + GRAPH_LOOKUP_BATCH]
        query = urlencode({"ids": ",".join(batch), "fields": engine.FIELDS})
        response = await ctx.fetch(f"https://graph.mapillary.com/?{query}",
                                   inject={"Authorization": "OAuth {{accessToken}}"})
        response.raise_for_status(message=f"Mapillary lookup HTTP {response.status}")
        try:
            payload = response.json()
        except ValueError as error:
            raise PluginError("invalid_data", "Mapillary lookup returned invalid JSON", code="invalid_lookup_response") from error
        if not isinstance(payload, dict) or "error" in payload:
            raise PluginError("invalid_data", "Mapillary lookup returned an invalid response", code="invalid_lookup_response")
        for image_id in batch:
            item = payload.get(image_id)
            if item is None:
                missing[image_id] = "not_found"
            elif not isinstance(item, dict) or str(item.get("id")) != image_id:
                missing[image_id] = "unavailable" if isinstance(item, dict) and "error" in item else "invalid_record"
            else:
                records[image_id] = {**item, "id": image_id, "source": NAMESPACE, "provider": NAMESPACE}
    return {"records": [records[image_id] for image_id in ids if image_id in records],
            "missing": [{"id": image_id, "reason": missing[image_id]} for image_id in ids if image_id in missing]}


async def resolve(params, _ctx):
    if any(asset["kind"] != "image" for asset in params["assets"]):
        raise PluginError("invalid_data", "Unsupported Mapillary asset kind", code="unsupported_asset")
    plan = deepcopy(IMAGE_PLAN)
    if params.get("acquireSettings", {}).get("tileRetries") is None:
        plan["fetch"]["retries"]["attempts"] = 4
    return {"templates": [plan]}


async def refresh(params, ctx):
    records = []
    failed = []
    keys = {}
    for key in params["keys"]:
        source, _, image_id = key.partition(":")
        if source != NAMESPACE or not image_id.isascii() or not image_id.isdecimal():
            failed.append({"key": key, "reason": "invalid_id"})
        else:
            keys[image_id] = key
    if keys:
        query = urlencode({"ids": ",".join(keys), "fields": ",".join(("id", *THUMB_FIELDS))})
        response = await ctx.fetch(
            f"https://graph.mapillary.com/?{query}",
            inject={"Authorization": "OAuth {{accessToken}}"},
        )
        response.raise_for_status(message=f"Mapillary refresh HTTP {response.status}")
        refreshed = response.json()
        for image_id, key in keys.items():
            item = refreshed.get(image_id)
            if not isinstance(item, dict) or str(item.get("id")) != image_id:
                failed.append({"key": key, "reason": "not_found"})
                continue
            fields = {field: item.get(field) for field in THUMB_FIELDS}
            fields = {field: value if isinstance(value, str) else None for field, value in fields.items()}
            if any(fields.values()):
                records.append({"key": key, "fields": fields})
            else:
                failed.append({"key": key, "reason": "missing_thumbnails"})
    return {"records": records, "failed": failed}


if __name__ == "__main__":
    sys.exit(run_plugin(
        methods={"source.discover": discover, "source.checkCredential": check_credential,
                 "source.parseIds": parse_ids, "source.lookup": lookup,
                 "source.resolve": resolve, "source.refresh": refresh},
        capabilities={"runtime": "python"},
    ))
