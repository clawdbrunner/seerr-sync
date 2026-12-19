#!/usr/bin/env python3
"""
seerr-sync (standalone) — one-way request replication from a primary Seerr
instance to one or more subordinate Seerr instances.

Extracted from I-am-PUID-0/DUMB (utils/seerr_sync.py, dev branch @ 2026-07)
and adapted to run outside the DUMB platform. Core engine (polling,
fingerprinting, status propagation, delete mirroring, state persistence,
failure retry) is kept structurally identical to upstream for easy diffing.

Changes vs upstream:
  1. DUMB internals replaced:
       - utils.global_logger -> stdlib logging (level via config/env)
       - utils.config_loader.CONFIG_MANAGER -> flat JSON config file
       - utils.url_security -> inlined verbatim below
  2. Internal-instance support removed. This build is external-only: both the
     primary and all subordinates are reached by URL + API key. All
     _get_seerr_connection / settings.json key-reading code is gone.
  3. USER ATTRIBUTION IMPLEMENTED. Upstream's docs/schema advertise
     options.user_mapping ("admin" | "email_match") but no upstream code reads
     it — every synced request is created as the API-key owner. This build
     implements it: with "email_match", the subordinate's user list is fetched
     (GET /api/v1/user, paginated, cached per cycle) and the request is
     created with "userId" set to the local user whose email / plexUsername /
     username matches the primary request's requestedBy. Requires the
     subordinate API key to be an admin key (the main Seerr API key is).
     options.user_fallback controls a non-match: "admin" creates the request
     as the key owner (warning logged); "skip" records it as a failure so it
     is retried after retry_failed_after_hours (e.g. after you import the
     missing user).
  4. options.strip_4k_flag (default false): force is4k=false on requests
     created on subordinates. For stacks that dropped the HD/4K Arr split and
     handle 4K via quality profiles. Fingerprinting still tracks the
     primary's is4k, so an HD and a 4K request for the same title collapse
     into one subordinate request; the second is adopted via the match map
     (see change #7) instead of producing a permanent 409 loop.
  5. Runs in the foreground (container PID 1 friendly); clean exit on
     SIGTERM/SIGINT; state is saved after every cycle as upstream does.
  6. SEASON-AWARE FINGERPRINTS (patch vs upstream). Upstream's fingerprint is
     media_type:tmdbId:is4k with no season component, so a follow-up request
     for additional seasons of an already-requested TV show collapses onto
     the first request's fingerprint and is silently never synced. This build
     appends the sorted season-number list for TV requests
     (e.g. "tv:12345:False:1,2,3"), giving each season-batch its own entry.
  7. EXISTING-REQUEST ADOPTION (patch vs upstream). Upstream treats every 409
     ("already exists") as already-synced without recording the subordinate
     request ID, so the script re-POSTs every cycle forever and status changes
     never propagate to those requests. This build pre-fetches the
     subordinate's full request list each cycle, builds a match-key map, and
     adopts pre-existing requests into state — whether they were created
     directly on the subordinate, existed before the sync started, or arose
     from the strip_4k_flag collapse. Adopted requests immediately enter the
     normal status-propagation path.
  8. NON-PENDING SUBORDINATE GUARD (patch vs upstream). Upstream POSTs
     approve/decline whenever the stored status differs from the primary's,
     even when the subordinate request is no longer pending (e.g. it already
     completed, or a 4K primary request was collapsed onto a completed
     non-4K subordinate via strip_4k_flag). Seerr answers 409 and, because
     state is never updated, the POST repeats every cycle forever. This build
     only propagates approve/decline to a PENDING subordinate request, treats
     a 409 from approve/decline as terminal, records the primary status in
     state with a "subordinate_not_pending:<status>" note, and makes the
     remaining status-update warnings actionable (ids, action, HTTP code,
     response body excerpt).

Configuration
-------------
JSON file, path from $SEERR_SYNC_CONFIG (default /config/seerr_sync_config.json):

{
  "enabled": true,
  "poll_interval_seconds": 60,          // min 10
  "log_level": "INFO",
  "primary":      { "url": "https://seerr.example.com", "api_key": "..." },
  "subordinates": [
    { "url": "http://192.168.1.10:5055", "api_key": "..." }
  ],
  "options": {
    "sync_pending":  true,
    "sync_approved": true,
    "sync_declined": false,
    "sync_deletes":  false,             // see WARNING below
    "retry_failed_after_hours": 24,     // 0 = retry every cycle
    "user_mapping":  "email_match",     // "email_match" | "admin"
    "user_fallback": "admin",           // "admin" | "skip"
    "strip_4k_flag": false
  }
}

State file: $SEERR_SYNC_STATE (default /config/seerr_sync_state.json), same
format as upstream, so a state file produced by DUMB is reusable here.

WARNING (inherited from upstream): delete mirroring compares the subordinate
state against the *filtered* polled set. If sync_declined=false and a request
is declined on the primary, it vanishes from the polled set and
sync_deletes=true will delete it from subordinates. Enable sync_deletes only
if that behavior is acceptable.

No third-party dependencies. Python 3.9+.
"""

from typing import Optional
import json
import logging
import os
import signal
import sys
import time
import urllib.error
import urllib.request
from urllib.parse import urlparse

# ---------------------------------------------------------------------------
# Logging (replaces utils.global_logger)
# ---------------------------------------------------------------------------

logging.basicConfig(
    stream=sys.stdout,
    format="%(asctime)s %(levelname)s %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%S%z",
    level=os.environ.get("SEERR_SYNC_LOG_LEVEL", "INFO").upper(),
)
logger = logging.getLogger("seerr-sync")

# ---------------------------------------------------------------------------
# URL safety helpers (inlined from utils/url_security.py, unchanged)
# ---------------------------------------------------------------------------

ALLOWED_URL_SCHEMES = {"http", "https"}


def validate_url_scheme(url: str) -> str:
    parsed = urlparse(url)
    if parsed.scheme not in ALLOWED_URL_SCHEMES:
        allowed = ", ".join(sorted(ALLOWED_URL_SCHEMES))
        raise ValueError(f"Unsupported URL scheme for {url!r}; expected {allowed}")
    if not parsed.netloc:
        raise ValueError(f"Missing host for URL: {url!r}")
    if parsed.username is not None or parsed.password is not None:
        raise ValueError(f"User credentials are not allowed in URL: {url!r}")
    return url


def safe_request(url: str, **kwargs) -> urllib.request.Request:
    safe_url = validate_url_scheme(url)
    return urllib.request.Request(safe_url, **kwargs)


def safe_urlopen(target, **kwargs):
    url = target.full_url if isinstance(target, urllib.request.Request) else target
    validate_url_scheme(url)
    return urllib.request.urlopen(target, **kwargs)


# ---------------------------------------------------------------------------
# Configuration (replaces utils.config_loader.CONFIG_MANAGER)
# ---------------------------------------------------------------------------

_CONFIG_FILE = os.environ.get("SEERR_SYNC_CONFIG", "/config/seerr_sync_config.json")
_SYNC_STATE_FILE = os.environ.get("SEERR_SYNC_STATE", "/config/seerr_sync_state.json")

# Request status constants from the Seerr API
REQUEST_STATUS_PENDING = 1
REQUEST_STATUS_APPROVED = 2
REQUEST_STATUS_DECLINED = 3

_SHUTDOWN = False


def _load_config() -> dict:
    """Load the JSON config file. Re-read every cycle so edits apply live."""
    try:
        with open(_CONFIG_FILE, "r") as f:
            return json.load(f)
    except FileNotFoundError:
        logger.error("Config file not found: %s", _CONFIG_FILE)
    except Exception as e:
        logger.error("Failed to load config %s: %s", _CONFIG_FILE, e)
    return {}


def validate_config(cfg: dict) -> list:
    """Validate the config. Returns a list of error strings (empty = OK)."""
    errors = []
    if not cfg.get("enabled"):
        return []  # Sync disabled, no validation needed

    primary = cfg.get("primary", {})
    if not primary.get("url"):
        errors.append("primary.url is not set.")
    if not primary.get("api_key"):
        errors.append("primary.api_key is not set.")

    subs = cfg.get("subordinates", [])
    if not subs:
        errors.append("No subordinates defined. Need at least one.")
    for i, sub in enumerate(subs):
        if not sub.get("url"):
            errors.append(f"Subordinate {i + 1} is missing url.")
        if not sub.get("api_key"):
            errors.append(f"Subordinate {i + 1} is missing api_key.")

    options = cfg.get("options", {})
    um = options.get("user_mapping", "admin")
    if um not in ("admin", "email_match"):
        errors.append(f"options.user_mapping must be 'admin' or 'email_match', got {um!r}.")
    uf = options.get("user_fallback", "admin")
    if uf not in ("admin", "skip"):
        errors.append(f"options.user_fallback must be 'admin' or 'skip', got {uf!r}.")
    return errors


# ---------------------------------------------------------------------------
# Sync state persistence (unchanged from upstream)
# ---------------------------------------------------------------------------


def _load_sync_state() -> dict:
    """Load persistent sync state from file."""
    if os.path.exists(_SYNC_STATE_FILE):
        try:
            with open(_SYNC_STATE_FILE, "r") as f:
                return json.load(f)
        except Exception as e:
            logger.warning("Failed to load seerr sync state: %s", e)
    return {"last_poll_ts": None, "requests": {}, "failed": {}}


def _save_sync_state(state: dict) -> None:
    """Save sync state to file."""
    try:
        os.makedirs(os.path.dirname(_SYNC_STATE_FILE), exist_ok=True)
        with open(_SYNC_STATE_FILE, "w") as f:
            json.dump(state, f, indent=2)
    except Exception as e:
        logger.warning("Failed to save seerr sync state: %s", e)


# ---------------------------------------------------------------------------
# Seerr HTTP helpers (unchanged from upstream)
# ---------------------------------------------------------------------------


def _seerr_req(
    url: str,
    api_key: str,
    method: str = "GET",
    data: Optional[dict] = None,
    timeout: int = 30,
) -> Optional[dict]:
    """Make a request to a Seerr instance."""
    headers = {
        "X-Api-Key": api_key,
        "Accept": "application/json",
        "User-Agent": "seerr-sync/1.0",
    }
    body = None
    if data is not None:
        headers["Content-Type"] = "application/json"
        body = json.dumps(data).encode("utf-8")
    req = safe_request(url, data=body, headers=headers, method=method)
    try:
        with safe_urlopen(req, timeout=timeout) as resp:
            raw = resp.read()
            if not raw:
                return None
            return json.loads(raw.decode("utf-8"))
    except urllib.error.HTTPError as e:
        try:
            error_body = e.read().decode("utf-8")
        except Exception:
            error_body = ""
        logger.debug("Seerr API error %s from %s: %s", e.code, url, error_body)
        # Keep the body for callers: the stream can only be read once.
        try:
            e.seerr_body = error_body
        except Exception:
            pass
        raise
    except Exception as e:
        logger.debug("Seerr request failed to %s: %s", url, e)
        raise


def _join_url(base: str, path: str) -> str:
    """Join base URL with path."""
    return f"{base.rstrip('/')}/{path.lstrip('/')}"


def _request_fingerprint(request: dict) -> str:
    """Generate a unique fingerprint for a request based on media info.

    TV requests include their season numbers (patch vs upstream): upstream's
    fingerprint is per-media, so a follow-up request for additional seasons of
    an already-requested show collapses onto the first request's fingerprint
    and is silently never synced. Including the season list gives each
    season-batch its own fingerprint.
    """
    media = request.get("media", {})
    media_type = media.get("mediaType", "unknown")
    tmdb_id = media.get("tmdbId", 0)
    is_4k = request.get("is4k", False)
    fp = f"{media_type}:{tmdb_id}:{is_4k}"
    if media_type == "tv":
        fp += ":" + _seasons_key(request)
    return fp


def _seasons_key(request: dict) -> str:
    """Canonical, sorted season-number list for a request (e.g. "1,2,3")."""
    seasons = sorted(
        {
            s.get("seasonNumber")
            for s in request.get("seasons", [])
            if s.get("seasonNumber") is not None
        }
    )
    return ",".join(str(n) for n in seasons)


def _request_match_key(request: dict, strip_4k: bool) -> str:
    """Key used to match a primary request against existing subordinate
    requests for adoption (patch vs upstream).

    Unlike the state fingerprint, this must be computed identically on both
    sides: when strip_4k_flag is on, is4k is ignored because subordinate
    requests are always created with is4k=false in that mode.
    """
    media = request.get("media", {})
    media_type = media.get("mediaType", "unknown")
    tmdb_id = media.get("tmdbId", 0)
    key = f"{media_type}:{tmdb_id}"
    if not strip_4k:
        key += f":{request.get('is4k', False)}"
    if media_type == "tv":
        key += f":{_seasons_key(request)}"
    return key


def _fetch_subordinate_requests(url: str, api_key: str, strip_4k: bool) -> tuple:
    """Fetch all requests from a subordinate.

    Returns (match_map, status_by_id): match_map is match_key -> {id, status};
    status_by_id is subordinate request id -> live status (used by the
    non-pending guard, patch #8).

    Used to adopt pre-existing subordinate requests into sync state instead of
    re-POSTing them every cycle (patch vs upstream: upstream treats every 409
    as already-synced without recording the subordinate ID, so status changes
    never reach those requests).  Failures are non-fatal: returns two empty
    maps and the cycle falls back to create/409 behaviour.
    """
    match_map: dict = {}
    status_by_id: dict = {}
    take = 100
    skip = 0
    try:
        while True:
            endpoint = _join_url(
                url, f"/api/v1/request?take={take}&skip={skip}&sort=modified"
            )
            response = _seerr_req(endpoint, api_key)
            if not response:
                break
            results = response.get("results", [])
            if not results:
                break
            for req in results:
                key = _request_match_key(req, strip_4k)
                match_map.setdefault(
                    key, {"id": req.get("id"), "status": req.get("status")}
                )
                if req.get("id") is not None:
                    status_by_id[req.get("id")] = req.get("status")
            page_info = response.get("pageInfo", {})
            total_results = page_info.get("results", 0)
            if skip + len(results) >= total_results:
                break
            skip += take
    except Exception as e:
        logger.warning(
            "Seerr sync: Failed to fetch subordinate requests from %s: %s",
            url,
            e,
        )
        return {}, {}
    return match_map, status_by_id


def _wait_for_seerr(url: str, api_key: str, timeout_s: int = 30) -> bool:
    """Wait for a Seerr instance to be ready."""
    deadline = time.time() + max(1, timeout_s)
    status_url = _join_url(url, "/api/v1/status")
    while time.time() < deadline:
        try:
            _seerr_req(status_url, api_key, timeout=5)
            return True
        except Exception:
            time.sleep(2)
    return False


# ---------------------------------------------------------------------------
# Primary polling (unchanged from upstream)
# ---------------------------------------------------------------------------


def _poll_requests(url: str, api_key: str, options: dict) -> list:
    """Poll all requests from a Seerr instance."""
    requests = []
    take = 100
    skip = 0
    while True:
        try:
            endpoint = _join_url(
                url, f"/api/v1/request?take={take}&skip={skip}&sort=modified"
            )
            response = _seerr_req(endpoint, api_key)
            if not response:
                break
            results = response.get("results", [])
            if not results:
                break
            for req in results:
                # Filter by status based on options
                status = req.get("status")
                if status == REQUEST_STATUS_PENDING and not options.get(
                    "sync_pending", True
                ):
                    continue
                if status == REQUEST_STATUS_APPROVED and not options.get(
                    "sync_approved", True
                ):
                    continue
                if status == REQUEST_STATUS_DECLINED and not options.get(
                    "sync_declined", False
                ):
                    continue
                requests.append(req)
            # Check if there are more pages
            page_info = response.get("pageInfo", {})
            total_results = page_info.get("results", 0)
            if skip + len(results) >= total_results:
                break
            skip += take
        except Exception as e:
            logger.warning("Failed to poll requests from %s: %s", url, e)
            break
    return requests


# ---------------------------------------------------------------------------
# User mapping (NEW — implements what upstream only documents)
# ---------------------------------------------------------------------------


def _fetch_user_map(url: str, api_key: str) -> dict:
    """Fetch all users from a Seerr instance and index them for matching.

    Returns {"by_email": {email_lower: id}, "by_name": {name_lower: id}}.
    "by_name" indexes plexUsername, jellyfinUsername, and username.
    """
    by_email = {}
    by_name = {}
    take = 100
    skip = 0
    while True:
        endpoint = _join_url(url, f"/api/v1/user?take={take}&skip={skip}")
        response = _seerr_req(endpoint, api_key)
        if not response:
            break
        results = response.get("results", [])
        if not results:
            break
        for user in results:
            uid = user.get("id")
            if uid is None:
                continue
            email = (user.get("email") or "").strip().lower()
            if email:
                by_email.setdefault(email, uid)
            for key in ("plexUsername", "jellyfinUsername", "username"):
                name = (user.get(key) or "").strip().lower()
                if name:
                    by_name.setdefault(name, uid)
        page_info = response.get("pageInfo", {})
        total_results = page_info.get("results", 0)
        if skip + len(results) >= total_results:
            break
        skip += take
    return {"by_email": by_email, "by_name": by_name}


def _map_user_id(primary_request: dict, user_map: dict) -> Optional[int]:
    """Resolve the subordinate userId for a primary request's requester.

    Matches by email first, then plex/jellyfin/local username. Returns None if
    no match.
    """
    requested_by = primary_request.get("requestedBy") or {}
    email = (requested_by.get("email") or "").strip().lower()
    if email and email in user_map.get("by_email", {}):
        return user_map["by_email"][email]
    for key in ("plexUsername", "jellyfinUsername", "username"):
        name = (requested_by.get(key) or "").strip().lower()
        if name and name in user_map.get("by_name", {}):
            return user_map["by_name"][name]
    return None


def _requester_label(primary_request: dict) -> str:
    """Human-readable requester identity for logs."""
    requested_by = primary_request.get("requestedBy") or {}
    return (
        requested_by.get("email")
        or requested_by.get("plexUsername")
        or requested_by.get("username")
        or f"user#{requested_by.get('id', '?')}"
    )


# ---------------------------------------------------------------------------
# Subordinate mutations (upstream, extended with userId + strip_4k_flag)
# ---------------------------------------------------------------------------


def _create_request(
    url: str,
    api_key: str,
    primary_request: dict,
    options: dict,
    user_map: Optional[dict],
):
    """Create a new request on a subordinate instance.

    Returns (request_id, error_message). If successful, error_message is None.
    If failed, request_id is None and error_message contains the reason.
    """
    media = primary_request.get("media", {})
    media_type = media.get("mediaType")
    tmdb_id = media.get("tmdbId")

    if not media_type or not tmdb_id:
        return None, "missing media type or TMDB ID"

    is_4k = primary_request.get("is4k", False)
    if options.get("strip_4k_flag", False):
        is_4k = False

    payload = {
        "mediaType": media_type,
        "mediaId": tmdb_id,
        "is4k": is_4k,
    }

    # User attribution (see module docstring, change #3)
    if options.get("user_mapping", "admin") == "email_match":
        user_id = _map_user_id(primary_request, user_map or {})
        if user_id is not None:
            payload["userId"] = user_id
        elif options.get("user_fallback", "admin") == "skip":
            return None, f"no local user match for {_requester_label(primary_request)}"
        else:
            logger.warning(
                "Seerr sync: no local user match for %s (tmdb=%s); creating as API-key owner",
                _requester_label(primary_request),
                tmdb_id,
            )

    # For TV shows, include seasons if specified
    if media_type == "tv":
        seasons = primary_request.get("seasons", [])
        if seasons:
            # Extract season numbers from season objects, filtering out None
            season_numbers = []
            for s in seasons:
                if isinstance(s, dict):
                    sn = s.get("seasonNumber")
                    if sn is not None:
                        season_numbers.append(sn)
                elif isinstance(s, int):
                    season_numbers.append(s)
            if season_numbers:
                payload["seasons"] = season_numbers
            # If we have seasons but all were None, don't include empty array
            # Seerr may fail with empty seasons array

    try:
        endpoint = _join_url(url, "/api/v1/request")
        response = _seerr_req(endpoint, api_key, method="POST", data=payload)
        if response:
            req_id = response.get("id")
            if req_id:
                return req_id, None
            # Seerr returns a message-only body (HTTP 202 with
            # {"message": "No seasons available to request"}) when all
            # requested seasons are already in the library.
            msg = response.get("message", "")
            if "no seasons available" in msg.lower():
                return None, "already_available"
            # Seerr returns the media object (with "type" and "media" keys,
            # no "id") when the content is already available — there's nothing
            # to create. Treat as already-available, not a failure.
            if response.get("type") and response.get("media"):
                return None, "already_available"
            # Genuinely unexpected response
            return None, f"response missing id: {json.dumps(response)[:200]}"
        return None, "empty response"
    except urllib.error.HTTPError as e:
        try:
            error_body = e.read().decode("utf-8")
            error_data = json.loads(error_body)
            error_msg = error_data.get("message", f"HTTP {e.code}")
        except Exception:
            error_msg = f"HTTP {e.code}"
        if e.code == 409:
            # Conflict - request already exists, not really an error
            return None, "already_exists"
        # Seerr returns 400 with "No seasons available to request" when all
        # requested seasons are already in the library. Not a real failure.
        if e.code == 400 and "no seasons available" in error_msg.lower():
            return None, "already_available"
        return None, error_msg
    except Exception as e:
        return None, str(e)


def _update_request_status(
    url: str,
    api_key: str,
    request_id: int,
    status: int,
    sub_label: Optional[str] = None,
    primary_id=None,
) -> str:
    """Update a request's status (approve/decline).

    Returns "ok", "conflict" (HTTP 409: the subordinate request is not
    pending; terminal, the caller records it in state) or "error"
    (retryable; the caller leaves state untouched).
    """
    if status == REQUEST_STATUS_APPROVED:
        action = "approve"
    elif status == REQUEST_STATUS_DECLINED:
        action = "decline"
    else:
        return "error"
    endpoint = _join_url(url, f"/api/v1/request/{request_id}/{action}")
    try:
        _seerr_req(endpoint, api_key, method="POST")
        return "ok"
    except urllib.error.HTTPError as e:
        if e.code == 409:
            return "conflict"
        body = getattr(e, "seerr_body", None)
        if body is None:
            try:
                body = e.read().decode("utf-8", "replace")
            except Exception:
                body = ""
        logger.warning(
            "Seerr sync: Failed to update request status on %s: sub request %s "
            "(primary %s) action=%s HTTP %s: %s",
            sub_label or url,
            request_id,
            primary_id if primary_id is not None else "?",
            action,
            e.code,
            (body or "")[:200],
        )
        return "error"
    except Exception as e:
        logger.warning(
            "Seerr sync: Failed to update request status on %s: sub request %s "
            "(primary %s) action=%s HTTP n/a: %s",
            sub_label or url,
            request_id,
            primary_id if primary_id is not None else "?",
            action,
            str(e)[:200],
        )
        return "error"


def _delete_request(url: str, api_key: str, request_id: int) -> bool:
    """Delete a request from a subordinate instance."""
    try:
        endpoint = _join_url(url, f"/api/v1/request/{request_id}")
        _seerr_req(endpoint, api_key, method="DELETE")
        return True
    except Exception as e:
        logger.warning("Failed to delete request: %s", e)
        return False


def _get_subordinate_label(sub: dict) -> str:
    """Get a human-readable label for a subordinate."""
    return sub.get("url", "unknown")


# ---------------------------------------------------------------------------
# Sync cycle (upstream logic; external-only, user-map cache added)
# ---------------------------------------------------------------------------


def run_sync_cycle(cfg: dict) -> None:
    """Run a single sync cycle."""
    if not cfg.get("enabled"):
        return

    errors = validate_config(cfg)
    if errors:
        for error in errors:
            logger.error("Seerr sync config error: %s", error)
        return

    options = cfg.get("options", {})
    state = _load_sync_state()

    primary = cfg.get("primary", {})
    primary_url = primary.get("url", "").rstrip("/")
    primary_api_key = primary.get("api_key", "")

    # Wait for primary to be ready
    if not _wait_for_seerr(primary_url, primary_api_key, timeout_s=10):
        logger.warning("Seerr sync: Primary instance not ready, skipping cycle")
        return

    subordinates = [
        {"url": s.get("url", "").rstrip("/"), "api_key": s.get("api_key", "")}
        for s in cfg.get("subordinates", [])
    ]

    # Poll requests from primary
    primary_requests = _poll_requests(primary_url, primary_api_key, options)

    # Build fingerprint map of current primary requests
    primary_fingerprints = {}
    for req in primary_requests:
        fp = _request_fingerprint(req)
        primary_fingerprints[fp] = req

    total_requests = len(primary_requests)
    retry_failed_after_hours = options.get("retry_failed_after_hours", 24)

    # Sync to each subordinate
    for sub in subordinates:
        sub_label = _get_subordinate_label(sub)
        sub_url = sub["url"]
        sub_api_key = sub["api_key"]

        stats = {
            "new": 0,
            "adopted": 0,
            "already_synced": 0,
            "status_updated": 0,
            "deleted": 0,
            "failed": 0,
            "skipped_failed": 0,
            "skipped_not_pending": 0,
        }

        # Wait for subordinate to be ready
        if not _wait_for_seerr(sub_url, sub_api_key, timeout_s=10):
            logger.warning("Seerr sync: Subordinate %s not ready, skipping", sub_label)
            continue

        # Fetch subordinate requests for adoption matching (patch vs upstream)
        strip_4k = options.get("strip_4k_flag", False)
        sub_match_map, sub_status_by_id = _fetch_subordinate_requests(
            sub_url, sub_api_key, strip_4k
        )

        # User map is fetched lazily, at most once per subordinate per cycle
        user_map: Optional[dict] = None
        need_user_map = options.get("user_mapping", "admin") == "email_match"

        # Process each primary request
        for fp, req in primary_fingerprints.items():
            req_state = state.get("requests", {}).get(fp, {})
            sub_state = req_state.get("subordinates", {}).get(sub_label, {})

            existing_id = sub_state.get("id")
            existing_status = sub_state.get("status")
            current_status = req.get("status")

            # Adoption (patch vs upstream): if this fingerprint isn't tracked
            # for this subordinate yet, check whether a matching request
            # already exists there (created directly, or synced before state
            # existed). If so, adopt it into state so status propagation works.
            if not existing_id:
                adopted = sub_match_map.get(_request_match_key(req, strip_4k))
                if adopted and adopted.get("id"):
                    existing_id = adopted["id"]
                    existing_status = adopted.get("status")
                    state.setdefault("requests", {}).setdefault(
                        fp, {"primary_id": req.get("id"), "subordinates": {}}
                    )
                    state["requests"][fp]["primary_id"] = req.get("id")
                    state["requests"][fp].setdefault("subordinates", {})[
                        sub_label
                    ] = {
                        "id": existing_id,
                        "status": existing_status,
                        "synced_at": time.strftime(
                            "%Y-%m-%dT%H:%M:%SZ", time.gmtime()
                        ),
                    }
                    stats["adopted"] += 1
                    media = req.get("media", {})
                    logger.info(
                        "Seerr sync: Adopted existing request %s on %s for %s (tmdb=%s)",
                        existing_id,
                        sub_label,
                        media.get("mediaType", "unknown"),
                        media.get("tmdbId", "?"),
                    )

            if existing_id:
                # Request was already synced, check for status changes
                if existing_status != current_status:
                    if current_status in (
                        REQUEST_STATUS_APPROVED,
                        REQUEST_STATUS_DECLINED,
                    ):
                        action = (
                            "approve"
                            if current_status == REQUEST_STATUS_APPROVED
                            else "decline"
                        )
                        # Non-pending guard (patch #8): approve/decline only
                        # applies to a PENDING subordinate request.
                        live_status = sub_status_by_id.get(existing_id)
                        if (
                            live_status is not None
                            and live_status != REQUEST_STATUS_PENDING
                        ):
                            result = "not_pending"
                            live_label = str(live_status)
                        else:
                            result = _update_request_status(
                                sub_url,
                                sub_api_key,
                                existing_id,
                                current_status,
                                sub_label=sub_label,
                                primary_id=req.get("id"),
                            )
                            # 409: Seerr says the request is not pending, but
                            # the live status is unknown here.
                            live_label = "unknown-409"
                        media = req.get("media", {})
                        if result == "ok":
                            status_name = (
                                "approved"
                                if current_status == REQUEST_STATUS_APPROVED
                                else "declined"
                            )
                            logger.info(
                                "Seerr sync: Status changed to %s on %s for %s (tmdb=%s)",
                                status_name,
                                sub_label,
                                media.get("mediaType", "unknown"),
                                media.get("tmdbId", "?"),
                            )
                            stats["status_updated"] += 1
                            state.setdefault("requests", {}).setdefault(
                                fp, {"subordinates": {}}
                            )
                            state["requests"][fp].setdefault("subordinates", {})[
                                sub_label
                            ] = {
                                "id": existing_id,
                                "status": current_status,
                                "synced_at": time.strftime(
                                    "%Y-%m-%dT%H:%M:%SZ", time.gmtime()
                                ),
                            }
                        elif result in ("not_pending", "conflict"):
                            # Terminal: record the primary status so the next
                            # cycle counts this request as already synced.
                            logger.info(
                                "Seerr sync: Skipped %s on %s request %s "
                                "(primary %s, tmdb=%s): subordinate status %s "
                                "is not pending",
                                action,
                                sub_label,
                                existing_id,
                                req.get("id"),
                                media.get("tmdbId", "?"),
                                live_label,
                            )
                            stats["skipped_not_pending"] += 1
                            state.setdefault("requests", {}).setdefault(
                                fp, {"subordinates": {}}
                            )
                            state["requests"][fp].setdefault("subordinates", {})[
                                sub_label
                            ] = {
                                "id": existing_id,
                                "status": current_status,
                                "synced_at": time.strftime(
                                    "%Y-%m-%dT%H:%M:%SZ", time.gmtime()
                                ),
                                "note": f"subordinate_not_pending:{live_label}",
                            }
                        # "error": state untouched, retried next cycle.
                    else:
                        stats["already_synced"] += 1
                else:
                    stats["already_synced"] += 1
            else:
                # Check if this request previously failed for this subordinate
                # Use || as separator since fingerprints contain colons
                failed_key = f"{fp}||{sub_label}"
                failed_info = state.get("failed", {}).get(failed_key, {})
                if failed_info:
                    failed_at = failed_info.get("failed_at", "")
                    if failed_at and retry_failed_after_hours > 0:
                        try:
                            failed_time = time.mktime(
                                time.strptime(failed_at, "%Y-%m-%dT%H:%M:%SZ")
                            )
                            hours_since_failure = (time.time() - failed_time) / 3600
                            if hours_since_failure < retry_failed_after_hours:
                                stats["skipped_failed"] += 1
                                continue
                        except Exception:
                            pass  # If we can't parse time, try again

                # Lazily fetch the subordinate's user map on first need
                if need_user_map and user_map is None:
                    try:
                        user_map = _fetch_user_map(sub_url, sub_api_key)
                        logger.debug(
                            "Seerr sync: Loaded %d users (by email) from %s",
                            len(user_map.get("by_email", {})),
                            sub_label,
                        )
                    except Exception as e:
                        logger.warning(
                            "Seerr sync: Failed to fetch users from %s: %s",
                            sub_label,
                            e,
                        )
                        user_map = {}

                # New request, create on subordinate
                media = req.get("media", {})
                new_id, error_msg = _create_request(
                    sub_url, sub_api_key, req, options, user_map
                )

                if new_id:
                    logger.info(
                        "Seerr sync: New request synced to %s for %s (tmdb=%s) as %s",
                        sub_label,
                        media.get("mediaType", "unknown"),
                        media.get("tmdbId", "?"),
                        _requester_label(req),
                    )
                    stats["new"] += 1
                    state.get("failed", {}).pop(failed_key, None)
                    state.setdefault("requests", {}).setdefault(
                        fp, {"primary_id": req.get("id"), "subordinates": {}}
                    )
                    state["requests"][fp]["primary_id"] = req.get("id")
                    state["requests"][fp].setdefault("subordinates", {})[sub_label] = {
                        "id": new_id,
                        "status": current_status,
                        "synced_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                    }
                    # If already approved on primary, approve on subordinate too
                    if current_status == REQUEST_STATUS_APPROVED:
                        # Return value ignored (as upstream); failures are
                        # logged by _update_request_status, never raised.
                        _update_request_status(
                            sub_url,
                            sub_api_key,
                            new_id,
                            REQUEST_STATUS_APPROVED,
                            sub_label=sub_label,
                            primary_id=req.get("id"),
                        )
                elif error_msg in ("already_exists", "already_available"):
                    # Not really a failure, just already there or already in library
                    stats["already_synced"] += 1
                else:
                    stats["failed"] += 1
                    state.setdefault("failed", {})[failed_key] = {
                        "failed_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                        "error": error_msg,
                        "media_type": media.get("mediaType", "unknown"),
                        "tmdb_id": media.get("tmdbId"),
                    }
                    logger.warning(
                        "Seerr sync: Failed to sync %s (tmdb=%s) to %s: %s",
                        media.get("mediaType", "unknown"),
                        media.get("tmdbId", "?"),
                        sub_label,
                        error_msg,
                    )

        # Handle deletions if enabled
        if options.get("sync_deletes", False):
            synced_fps = set(state.get("requests", {}).keys())
            deleted_fps = synced_fps - set(primary_fingerprints.keys())
            for fp in deleted_fps:
                req_state = state.get("requests", {}).get(fp, {})
                sub_state = req_state.get("subordinates", {}).get(sub_label, {})
                sub_id = sub_state.get("id")
                if sub_id:
                    if _delete_request(sub_url, sub_api_key, sub_id):
                        logger.info(
                            "Seerr sync: Deleted request from %s (id=%d)",
                            sub_label,
                            sub_id,
                        )
                        stats["deleted"] += 1

        # Log summary for this subordinate
        if (
            stats["new"] > 0
            or stats["adopted"] > 0
            or stats["status_updated"] > 0
            or stats["deleted"] > 0
            or stats["failed"] > 0
        ):
            parts = []
            if stats["new"] > 0:
                parts.append(f"{stats['new']} new")
            if stats["adopted"] > 0:
                parts.append(f"{stats['adopted']} adopted")
            if stats["status_updated"] > 0:
                parts.append(f"{stats['status_updated']} status updates")
            if stats["deleted"] > 0:
                parts.append(f"{stats['deleted']} deleted")
            if stats["failed"] > 0:
                parts.append(f"{stats['failed']} failed")
            logger.info(
                "Seerr sync: %s - %s (of %d total requests)",
                sub_label,
                ", ".join(parts),
                total_requests,
            )
        else:
            skipped_msg = ""
            if stats["skipped_failed"] > 0:
                skipped_msg = f", {stats['skipped_failed']} skipped (previously failed)"
            logger.debug(
                "Seerr sync: %s - no changes (%d already synced%s)",
                sub_label,
                stats["already_synced"],
                skipped_msg,
            )

    # Clean up deleted fingerprints from state (once, after all subordinates)
    if options.get("sync_deletes", False):
        synced_fps = set(state.get("requests", {}).keys())
        deleted_fps = synced_fps - set(primary_fingerprints.keys())
        for fp in deleted_fps:
            state.get("requests", {}).pop(fp, None)

    # Clean up failed entries for requests that no longer exist on primary
    failed_to_remove = []
    for failed_key in state.get("failed", {}).keys():
        # failed_key format is "fingerprint||sub_label"
        fp = failed_key.split("||")[0] if "||" in failed_key else failed_key
        if fp not in primary_fingerprints:
            failed_to_remove.append(failed_key)
    for key in failed_to_remove:
        state.get("failed", {}).pop(key, None)

    # Update last poll timestamp
    state["last_poll_ts"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    _save_sync_state(state)


# ---------------------------------------------------------------------------
# Foreground loop + signal handling (replaces upstream's daemon thread)
# ---------------------------------------------------------------------------


def _handle_signal(signum, frame):
    global _SHUTDOWN
    logger.info("Received signal %d, shutting down after current cycle", signum)
    _SHUTDOWN = True


def main() -> int:
    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)

    logger.info("Seerr sync service started (config: %s)", _CONFIG_FILE)

    while not _SHUTDOWN:
        try:
            cfg = _load_config()
            log_level = cfg.get("log_level")
            if log_level:
                logging.getLogger().setLevel(log_level.upper())

            if not cfg.get("enabled"):
                logger.debug("Seerr sync disabled in config; sleeping")
                _sleep_interruptible(60)
                continue

            interval = cfg.get("poll_interval_seconds", 60)
            interval = max(10, interval)  # Minimum 10 seconds

            run_sync_cycle(cfg)
            _sleep_interruptible(interval)
        except Exception as e:
            logger.error("Seerr sync error: %s", e)
            _sleep_interruptible(60)

    logger.info("Seerr sync service stopped")
    return 0


def _sleep_interruptible(seconds: float) -> None:
    """Sleep in short increments so SIGTERM exits promptly."""
    deadline = time.time() + seconds
    while not _SHUTDOWN and time.time() < deadline:
        time.sleep(min(1.0, max(0.0, deadline - time.time())))


if __name__ == "__main__":
    sys.exit(main())
