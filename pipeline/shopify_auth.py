"""
Recovery from a rejected (expired) Shopify access token.

Tokens are loaded once at startup, but new brands have expiring tokens. When Shopify answers 401, ask
deployment-service (the only place tokens are refreshed) for the current one, remember it for the shop and
send the request once more. Permanent tokens come back unchanged, so the 401 is simply reported.

Tokens are also renewed before they die, so a run does not meet an expired one: sync_all() at the start of every
cycle (the service refreshes a token only in the last minutes of its life) and renew_all() from the hourly job
(forces a refresh). Whichever comes first refreshes it; the per-shop lock keeps them from interleaving.

A request that cannot be authenticated raises ShopifyAuthError: it is never "no data".
"""

import os
import threading
import time
from typing import Callable, Dict, List, Optional

import requests

from pipeline.state import logger

TOKEN_REQUEST_TIMEOUT_S = 120  # longer than the service can wait for another worker's refresh


class ShopifyFetchError(RuntimeError):
    """Shopify did not return the data. An empty but successful response is not an error."""


class ShopifyAuthError(ShopifyFetchError):
    """Shopify rejected the token and no working one could be obtained."""


_brand_ids: Dict[str, int] = {}  # shop -> brand_id
_fresh: Dict[str, str] = {}  # shop -> token that replaced the one loaded at startup
_refreshed_at: Dict[str, float] = {}  # shop -> time.monotonic() when the token last changed in this process
_locks: Dict[str, threading.Lock] = {}
_guard = threading.Lock()


def _shop(shop_or_url: str) -> str:
    host = str(shop_or_url or "").split("://")[-1].split("/")[0].lower()
    return host[: -len(".myshopify.com")] if host.endswith(".myshopify.com") else host


def register(shop_name: str, brand_id: int) -> None:
    """Call whenever a brand's token is (re)loaded."""
    with _guard:
        _brand_ids[_shop(shop_name)] = int(brand_id)
        _fresh.pop(_shop(shop_name), None)
        _refreshed_at.pop(_shop(shop_name), None)


def current_token(shop_or_url: str, access_token: str) -> str:
    return _fresh.get(_shop(shop_or_url), access_token)


def _shop_lock(shop: str) -> threading.Lock:
    with _guard:
        return _locks.setdefault(shop, threading.Lock())


def _service() -> Optional[tuple]:
    base_url = os.environ.get("SHOPIFY_TOKEN_SERVICE_URL", "").rstrip("/")
    key = os.environ.get("SHOPIFY_TOKEN_SERVICE_KEY", "")
    return (base_url, key) if base_url and key else None


def _ask_service(brand_id: int, stale_token: Optional[str]) -> str:
    """POST to the token service (caller holds the shop lock). Returns the token it gives back."""
    base_url, key = _service()
    payload = {"brand_id": brand_id}
    if stale_token is not None:
        payload["stale_token"] = stale_token
    try:
        response = requests.post(
            f"{base_url}/internal/shopify/token",
            json=payload,
            headers={"x-token-service-key": key},
            timeout=TOKEN_REQUEST_TIMEOUT_S,
            allow_redirects=False,
        )
        body = response.json()
    except Exception as error:
        raise ShopifyAuthError(f"token service request failed for brand {brand_id}: {type(error).__name__}") from None
    if response.status_code != 200:
        code = str(body.get("error", ""))[:60] if isinstance(body, dict) else ""
        logger.error(f"Token service returned HTTP {response.status_code} {code} for brand {brand_id}")
        raise ShopifyAuthError(f"token service returned {response.status_code} {code} for brand {brand_id}")
    token = body.get("access_token") if isinstance(body, dict) else None
    if not token:
        raise ShopifyAuthError(f"token service returned no token for brand {brand_id}")
    return token


def _remember(shop: str, brand_id: int, token: str, previous: str) -> None:
    if token != previous:
        _refreshed_at[shop] = time.monotonic()
        logger.info(f"Picked up a new Shopify token for brand {brand_id}")
    _fresh[shop] = token


def refresh(shop_or_url: str, rejected_token: str) -> str:
    """A token that differs from the rejected one, or ShopifyAuthError."""
    shop = _shop(shop_or_url)
    with _shop_lock(shop):
        cached = _fresh.get(shop)
        if cached and cached != rejected_token:
            return cached  # another thread already replaced it

        brand_id = _brand_ids.get(shop)
        if _service() is None or brand_id is None:
            raise ShopifyAuthError(f"Shopify rejected the token for {shop} (HTTP 401) and it cannot be renewed here")
        token = _ask_service(brand_id, rejected_token)
        if token == rejected_token:
            raise ShopifyAuthError(f"Shopify rejected the token for brand {brand_id} (HTTP 401) and there is no newer one")
        _remember(shop, brand_id, token, rejected_token)
        return token


def sync_token(shop_or_url: str, loaded_token: str) -> str:
    """Proactive twin of refresh(): ask the token service for the brand's current token WITHOUT a stale token, so
    nothing is forced. The service returns the stored token and refreshes it only when it is within its buffer of
    expiry (300 s of a 1 h token, i.e. the 55th minute); permanent tokens come back unchanged. Returns the token to
    use, or the loaded one when no service is configured here. Raises ShopifyAuthError when the service fails."""
    shop = _shop(shop_or_url)
    brand_id = _brand_ids.get(shop)
    if _service() is None or brand_id is None:
        return loaded_token
    with _shop_lock(shop):
        in_use = _fresh.get(shop, loaded_token)
        token = _ask_service(brand_id, None)
        _remember(shop, brand_id, token, in_use)
        return token


def renew(shop_or_url: str, loaded_token: str) -> str:
    """Forced refresh (the hourly job): asks the service to replace the token in use now. The same token coming back
    is not an error here: it is a permanent token, which is never refreshed. Returns the token to use, or the loaded
    one when no service is configured. Raises ShopifyAuthError when the service fails."""
    shop = _shop(shop_or_url)
    brand_id = _brand_ids.get(shop)
    if _service() is None or brand_id is None:
        return loaded_token
    with _shop_lock(shop):
        in_use = _fresh.get(shop, loaded_token)
        token = _ask_service(brand_id, in_use)
        _remember(shop, brand_id, token, in_use)
        return token


def sync_all(brand_indices) -> Dict[int, str]:
    """Start-of-cycle token sync for every brand about to run. Updates ACCESS_TOKEN_<n> and the per-shop cache, never
    raises, and one brand's failure does not stop the others. Returns {brand_index: error} for the failures."""
    failures: Dict[int, str] = {}
    for idx in brand_indices:
        shop = os.environ.get(f"SHOP_NAME_{idx}", "")
        loaded = os.environ.get(f"ACCESS_TOKEN_{idx}", "")
        if not shop:
            continue
        try:
            token = sync_token(shop, loaded)
            if token and token != loaded:
                os.environ[f"ACCESS_TOKEN_{idx}"] = token
        except Exception as error:
            failures[idx] = str(error)[:200]
            logger.warning(f"Shopify token sync failed for brand {idx}: {str(error)[:200]} (the 401 path remains as fallback)")
    return failures


def renew_all(brand_indices, skip_if_younger_than_s: float = 1800) -> Dict[str, object]:
    """Hourly job: force-refresh every brand's token, except one that already changed in the last
    `skip_if_younger_than_s` seconds (for example refreshed by the brand's own run), so a token is not rotated twice
    in a row. Never raises; one brand's failure does not stop the others."""
    refreshed: List[int] = []
    skipped: List[int] = []
    failed: Dict[int, str] = {}
    for idx in brand_indices:
        shop = os.environ.get(f"SHOP_NAME_{idx}", "")
        loaded = os.environ.get(f"ACCESS_TOKEN_{idx}", "")
        if not shop:
            continue
        changed_at = _refreshed_at.get(_shop(shop))
        if changed_at is not None and time.monotonic() - changed_at < skip_if_younger_than_s:
            skipped.append(idx)
            continue
        try:
            token = renew(shop, loaded)
            if token and token != loaded:
                os.environ[f"ACCESS_TOKEN_{idx}"] = token
            refreshed.append(idx)
        except Exception as error:
            failed[idx] = str(error)[:200]
            logger.warning(f"Shopify token renew failed for brand {idx}: {str(error)[:200]} (the 401 path remains as fallback)")
    return {"refreshed": refreshed, "skipped": skipped, "failed": failed}


def send(shop_or_url: str, access_token: str, request: Callable[[str], object]):
    """request(token) -> response. On 401, renew the token and send exactly once more."""
    token = current_token(shop_or_url, access_token)
    response = request(token)
    if getattr(response, "status_code", None) != 401:
        return response
    response = request(refresh(shop_or_url, token))
    if response.status_code == 401:
        raise ShopifyAuthError(f"Shopify rejected the renewed token for {_shop(shop_or_url)} (HTTP 401)")
    return response
