"""
Sharded Anti-Ban Queue Dispatcher (`src/runner.py`) for FlightPulse Matrix v5.0.

Architecture (Strict 3-Phase RAM-Buffered Execution):
  - Phase 1 (Single Read & Disconnect — ~1s):
      Captures `batch_started_at`, runs `init_db()` (protected by PostgreSQL advisory lock),
      calls `fetch_shard_due_work_package(...)` to deterministically partition active
      destinations into `total_shards` disjoint buckets via `assign_destinations_to_shard`,
      and immediately calls `close_db_connection()` (`[NEON_SLEEP]`) so Neon compute can sleep.
  - Phase 2 (100% In-RAM Multi-GL Scraping — 0 DB calls):
      Competes each due slot across `gl_pool` (e.g. MX, IT, DE) via `scrape_date_slot_multi_gl`,
      reusing a single `PooledPatchrightSession` and prioritizing Nivel 1 (WARP) -> Nivel 2
      (Direct) -> Nivel 3 (Interleaved Proxy Pool). Accumulates winners in `ram_results`.
      Registers SIGTERM/SIGINT handlers + `try ... finally` so partial RAM buffers always flush.
  - Phase 3 (Atomic Batch Flush + Consolidated Alerts + Close — ~2s):
      Reconnects once to Neon, flushes `price_snapshots` and `date_slots` (`last_checked_at =
      batch_started_at`, `winning_gl`, `last_winning_gl`, `all_time_low_gl`) via
      `flush_shard_results_batch`, evaluates triggers against Phase 1 baselines, sends
      consolidated Telegram digests, batch-inserts `alert_logs`, and closes the DB connection.
"""

from __future__ import annotations

import argparse
import collections
import datetime
import json
import logging
import math
import os
from pathlib import Path
import random
import signal
import sys
import threading
import time
from typing import Any, Callable, Optional, Sequence

from src.alerts import (
    _is_slot_future_release,
    evaluate_slot_alert_triggers,
    format_consolidated_destination_digest,
    send_telegram_message,
)
import src.config as config_mod
from src.config import (
    DEFAULT_GL,
    DEFAULT_GL_POOL,
    DUE_GRACE_MINUTES,
    MAX_SLOTS_PER_RUN,
    get_proxy_account,
    get_proxy_pool,
    get_proxy_tier,
    parse_gl_pool,
    redact_account_for_log,
    redact_proxy_for_log,
    sanitize_log_text,
)
from src.db import (
    assign_destinations_to_shard,
    close_db_connection,
    estimate_destination_shard_weight,
    fetch_missing_slots_since,
    fetch_shard_due_work_package,
    flush_shard_results_batch,
    init_db,
    record_alerts_batch,
)
from src.scraper import (
    PooledPatchrightSession,
    SlotScrapeResult,
    _effective_result_price,
    _is_proxy_or_tunnel_error,
    _is_quota_or_auth_error,
    scrape_date_slot_multi_gl,
)
from src.tfs_builder import resolve_slot_google_flights_url

logger = logging.getLogger("flightpulse.runner")

MAX_CONSECUTIVE_DEST_FAILURES = 3
DEFAULT_SOFT_BUDGET_SECONDS = 2100

_DIAG_INFO_TAGS: tuple[str, ...] = (
    "[CIRCUIT_BREAKER]",
    "[WARM_RECOVERY]",
    "[GRACEFUL_STOP]",
    "[WARP_REFRESH]",
    "[WARP_BOUNCE_BACK]",
    "[WARP_CLI]",
    "[WARP_FAIL_DIAG]",
    "[NEON_RETRY]",
)

_HARD_BLOCK_MARKERS: tuple[str, ...] = (
    "hard_block",
    "captcha_sorry",
    "consent_wall",
    "http_429",
    "http_403",
    "rpc_429",
    "rpc_403",
)


class _DiagnosticLogCollector(logging.Handler):
    def __init__(self, max_events: int = 120) -> None:
        super().__init__(level=logging.INFO)
        self.max_events = max(0, int(max_events))
        self.events: list[dict[str, str]] = []
        self.truncated_events = 0
        self.tag_counts: dict[str, int] = {
            "warp_cli": 0,
            "warp_fail_diag": 0,
            "warp_refresh": 0,
            "warp_bounce_back": 0,
            "hard_block": 0,
            "empty_shell": 0,
            "currency_mismatch": 0,
            "circuit_breaker": 0,
            "warm_recovery": 0,
            "all_3_layers_failed": 0,
            "neon_retry": 0,
            "warnings": 0,
            "errors": 0,
        }

    def emit(self, record: logging.LogRecord) -> None:
        try:
            raw_msg = record.getMessage()
            msg = sanitize_log_text(raw_msg)
        except Exception:
            return

        is_warning_or_above = record.levelno >= logging.WARNING
        is_tagged_info = record.levelno == logging.INFO and any(tag in msg for tag in _DIAG_INFO_TAGS)
        if not (is_warning_or_above or is_tagged_info):
            return

        if "[WARP_CLI]" in msg:
            self.tag_counts["warp_cli"] += 1
        if "[WARP_FAIL_DIAG]" in msg:
            self.tag_counts["warp_fail_diag"] += 1
        if "[WARP_REFRESH]" in msg:
            self.tag_counts["warp_refresh"] += 1
        if "[WARP_BOUNCE_BACK]" in msg:
            self.tag_counts["warp_bounce_back"] += 1
        if "[CIRCUIT_BREAKER]" in msg:
            self.tag_counts["circuit_breaker"] += 1
        if "[WARM_RECOVERY]" in msg:
            self.tag_counts["warm_recovery"] += 1
        if "[NEON_RETRY]" in msg:
            self.tag_counts["neon_retry"] += 1

        lowered = msg.lower()
        if any(marker in lowered for marker in _HARD_BLOCK_MARKERS):
            self.tag_counts["hard_block"] += 1
        if "empty_shell" in lowered or "empty_dom" in lowered:
            self.tag_counts["empty_shell"] += 1
        if "currency_mismatch" in lowered:
            self.tag_counts["currency_mismatch"] += 1
        if "all 3 extraction layers failed" in lowered:
            self.tag_counts["all_3_layers_failed"] += 1

        if record.levelno >= logging.ERROR:
            self.tag_counts["errors"] += 1
        elif record.levelno == logging.WARNING:
            self.tag_counts["warnings"] += 1

        if len(self.events) < self.max_events:
            self.events.append(
                {
                    "ts": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                    "level": record.levelname,
                    "logger": record.name,
                    "message": msg,
                }
            )
        else:
            self.truncated_events += 1

    def to_dict(self) -> dict[str, Any]:
        return {
            "tag_counts": dict(self.tag_counts),
            "truncated_events": self.truncated_events,
            "events": list(self.events),
        }


def _format_failure_reason(exc_text: Optional[str], session: Any) -> str:
    if exc_text:
        return sanitize_log_text(exc_text)[:240]
    last_diag = getattr(session, "_last_diag", None)
    if isinstance(last_diag, dict):
        priority_keys = ("reason", "via", "gl", "http", "rpc", "title")
        parts: list[str] = []
        seen: set[str] = set()
        for key in priority_keys:
            if key in last_diag:
                val = last_diag.get(key)
                if val is not None and str(val).strip() != "":
                    parts.append(f"{key}={val}")
                    seen.add(key)
        for key, val in last_diag.items():
            key_str = str(key)
            if key_str in seen or key_str == "final_url":
                continue
            if val is not None and str(val).strip() != "":
                val_text = str(val)
                if len(val_text) <= 80:
                    parts.append(f"{key_str}={val_text}")
                    seen.add(key_str)
        if "final_url" in last_diag:
            final_url = last_diag.get("final_url")
            if final_url is not None and str(final_url).strip() != "":
                parts.append(f"final_url={str(final_url)[:80]}")
        if parts:
            rendered = " ".join(parts)
        else:
            try:
                rendered = json.dumps(last_diag, ensure_ascii=False, separators=(",", ":"), default=str)
            except Exception:
                rendered = str(last_diag)
        return sanitize_log_text(rendered)[:240]
    if isinstance(last_diag, str) and last_diag.strip():
        return sanitize_log_text(last_diag.strip())[:240]
    return "unknown"


def _write_diagnostics_report(path: str, payload: dict[str, Any]) -> None:
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(json.dumps(payload, indent=2, ensure_ascii=False), encoding="utf-8")

__all__ = [
    "ProxyCircuitBreaker",
    "assign_destinations_to_shard",
    "build_rescue_plan",
    "compute_dynamic_shard_plan",
    "write_shard_plan_github_output",
    "audit_missing_slots",
    "run_sharded_dispatcher",
    "parse_args",
    "main",
]


def _effective_route_key(proxy_url: Optional[str]) -> tuple[str, str]:
    """Return the canonical (tier_name, proxy_label) tuple for a channel."""
    return (get_proxy_tier(proxy_url), redact_proxy_for_log(proxy_url))


def _select_next_escalation_channel(
    channel_chain: Sequence[Optional[str]],
    current_pos: int,
    breaker: ProxyCircuitBreaker,
    failed_route: Optional[tuple[str, str]] = None,
) -> tuple[int, Optional[str], bool]:
    """Select the next available escalation channel whose effective route differs from `failed_route`."""
    for next_idx in range(current_pos + 1, len(channel_chain)):
        cand = channel_chain[next_idx]
        if not breaker.is_available(cand):
            continue
        if failed_route is not None and _effective_route_key(cand) == failed_route:
            continue
        return next_idx, cand, True
    return current_pos, None, False


class _GracefulShutdown(BaseException):
    """Internal control-flow signal raised on SIGTERM/SIGINT to flush RAM buffer immediately."""


class ProxyCircuitBreaker:
    """
    Tracks per-account proxy failures and trips an account-wide circuit breaker on
    HTTP 402, HTTP 407, auth/quota errors, or 3 consecutive tunnel failures.
    """

    def __init__(self, max_consecutive_failures: int = 3) -> None:
        self.max_consecutive_failures = max_consecutive_failures
        self.exhausted_accounts: set[str] = set()
        self.consecutive_tunnel_failures: dict[str, int] = {}

    def is_available(self, proxy_url: Optional[str]) -> bool:
        """Return True if the channel/account has not been tripped as exhausted."""
        if proxy_url is None:
            return True
        account = get_proxy_account(proxy_url)
        return account not in self.exhausted_accounts

    def record_success(self, proxy_url: Optional[str]) -> None:
        """Reset consecutive tunnel failure counter on a successful scrape."""
        if proxy_url is None:
            return
        account = get_proxy_account(proxy_url)
        self.consecutive_tunnel_failures[account] = 0

    def record_failure(self, proxy_url: Optional[str], reason: Any = "") -> bool:
        """
        Record a proxy failure and trip the account circuit breaker if needed.
        Returns True if the account was newly marked in `exhausted_accounts`.
        """
        if proxy_url is None:
            return False

        account = get_proxy_account(proxy_url)
        if account in self.exhausted_accounts:
            return False

        reason_str = sanitize_log_text(reason or "")
        safe_account = redact_account_for_log(account)
        if _is_quota_or_auth_error(reason_str):
            self.exhausted_accounts.add(account)
            logger.warning("[PROXY_EXHAUSTED] account=%s reason=%s", safe_account, reason_str[:120])
            return True

        is_tunnel = _is_proxy_or_tunnel_error(Exception(reason_str)) or any(
            tok in reason_str.lower() for tok in ("tunnel", "timeout", "connect", "unreachable", "refused")
        )
        if is_tunnel:
            count = self.consecutive_tunnel_failures.get(account, 0) + 1
            self.consecutive_tunnel_failures[account] = count
            if count >= self.max_consecutive_failures:
                self.exhausted_accounts.add(account)
                logger.warning(
                    "[PROXY_EXHAUSTED] account=%s reason=consecutive_tunnel_failures(%d)",
                    safe_account,
                    count,
                )
                return True

        return False

    def filter_available(self, proxies: list[Optional[str]]) -> list[Optional[str]]:
        """Return proxies excluding any belonging to exhausted accounts."""
        return [p for p in proxies if self.is_available(p)]


def run_sharded_dispatcher(
    max_slots: int = MAX_SLOTS_PER_RUN,
    force_all: bool = False,
    destination_id: Optional[int] = None,
    slot_id: Optional[int] = None,
    slot_ids: Optional[Sequence[int]] = None,
    shard_index: int = 0,
    total_shards: int = 1,
    dry_run: bool = False,
    progress_callback: Optional[Callable[[int, int, str, Optional[dict[str, Any]]], None]] = None,
    soft_budget_seconds: int = DEFAULT_SOFT_BUDGET_SECONDS,
    max_consecutive_dest_failures: int = MAX_CONSECUTIVE_DEST_FAILURES,
    batch_started_at_override: Optional[datetime.datetime] = None,
) -> dict[str, Any]:
    """
    Execute a 3-phase RAM-buffered Multi-GL scraping batch across due `date_slots`
    for `shard_index` / `total_shards`.
    """
    start_time = time.perf_counter()

    # ==========================================================================
    # PHASE 1: SINGLE READ & IMMEDIATE DISCONNECT (~1s)
    # ==========================================================================
    if batch_started_at_override is not None:
        if batch_started_at_override.tzinfo is None:
            batch_started_at = batch_started_at_override.replace(tzinfo=datetime.timezone.utc)
        else:
            batch_started_at = batch_started_at_override.astimezone(datetime.timezone.utc)
    else:
        batch_started_at = datetime.datetime.now(datetime.timezone.utc)
    init_db()
    work_pkg = fetch_shard_due_work_package(
        shard_index=shard_index,
        total_shards=total_shards,
        force_all=force_all,
        max_slots=max_slots,
        due_grace_minutes=DUE_GRACE_MINUTES,
        destination_id=destination_id,
        slot_id=slot_id,
        slot_ids=slot_ids,
    )
    close_db_connection()

    due_slots: list[dict[str, Any]] = work_pkg["due_slots"]
    assigned_dests: list[dict[str, Any]] = work_pkg.get("assigned_destinations") or []
    assigned_weight = round(sum(estimate_destination_shard_weight(d) for d in assigned_dests), 2)
    total_due = len(due_slots)
    logger.info(
        "[NEON_SLEEP] Disconnected DB before scraping phase (%d due slots, %d dests, weight=%.2f in RAM | shard=%d/%d).",
        total_due,
        len(assigned_dests),
        assigned_weight,
        shard_index,
        total_shards,
    )

    if total_due == 0:
        logger.info("No date_slots are currently due for checking in shard %d/%d.", shard_index, total_shards)
        return {
            "shard_index": shard_index,
            "total_shards": total_shards,
            "total_due": 0,
            "scraped_ok": 0,
            "failed": 0,
            "alerts_sent": 0,
            "interrupted": False,
            "deferred": 0,
            "circuit_skipped": 0,
            "elapsed_seconds": round(time.perf_counter() - start_time, 2),
            "tier_telemetry": {},
            "exhausted_accounts": [],
            "stop_reason": None,
            "results": [],
        }

    # Group selected slots by destination_id while preserving due priority order
    slots_by_dest: dict[int, list[dict[str, Any]]] = collections.OrderedDict()
    dest_meta_map: dict[int, dict[str, Any]] = {}
    slot_meta_by_id: dict[int, dict[str, Any]] = {}

    for slot in due_slots:
        s_id = int(slot["id"])
        d_id = int(slot["destination_id"])
        slot_meta_by_id[s_id] = slot
        if d_id not in slots_by_dest:
            slots_by_dest[d_id] = []
            pool_list = parse_gl_pool(slot.get("gl_pool") or slot.get("gl"), fallback=DEFAULT_GL_POOL)
            dest_meta_map[d_id] = {
                "id": d_id,
                "name": slot.get("destination_name"),
                "origin": slot.get("origin"),
                "destination": slot.get("destination_code"),
                "currency": slot.get("currency"),
                "gl": str(slot.get("gl") or pool_list[0]).strip().upper(),
                "gl_pool": pool_list,
                "target_price": slot.get("target_price"),
                "filter_config": slot.get("filter_config") or {},
            }
        slots_by_dest[d_id].append(slot)

    # Strict zero-cost priority: [WARP?, Direct (None), ...interleaved Tier-3 proxies...]
    channel_chain = get_proxy_pool(verify_tunnel=True, random_offset=True)
    configured_warp_url = config_mod._get_setting("SOCKS5_PROXY", config_mod.SOCKS5_PROXY)
    if not configured_warp_url or redact_proxy_for_log(configured_warp_url) != "warp":
        configured_warp_url = None
    breaker = ProxyCircuitBreaker(max_consecutive_failures=3)
    tier_telemetry: collections.Counter[tuple[str, str]] = collections.Counter()

    active_idx = 0
    current_channel: Optional[str] = channel_chain[active_idx]

    logger.info(
        "Shard %d/%d dispatching %d due date_slots across %d destination(s) | primary=(%s, %s) | pool_len=%d.",
        shard_index,
        total_shards,
        total_due,
        len(slots_by_dest),
        get_proxy_tier(current_channel),
        redact_proxy_for_log(current_channel),
        len(channel_chain),
    )

    scraped_ok = 0
    failed = 0
    alerts_sent = 0
    processed_count = 0
    detailed_results: list[dict[str, Any]] = []
    detailed_by_slot_id: dict[int, dict[str, Any]] = {}
    ram_results: list[dict[str, Any]] = []
    ram_failed_slot_ids: list[int] = []
    failed_for_recovery: list[dict[str, Any]] = []
    cb_recovery_candidates: list[dict[str, Any]] = []
    warp_recovered_after_cb: bool = False

    def _append_ram_success(
        s_id: int,
        d_id: int,
        s_label: str,
        slot: dict[str, Any],
        dest_meta: dict[str, Any],
        scrape_res: SlotScrapeResult,
        eff_price: float,
        tier_key: tuple[str, str],
    ) -> dict[str, Any]:
        winning_gl = str(
            scrape_res.winning_gl or scrape_res.gl or dest_meta["gl"] or DEFAULT_GL
        ).strip().upper()
        scraped_at_ts = datetime.datetime.now(datetime.timezone.utc)

        res_dict = scrape_res.to_dict()
        res_dict["winning_gl"] = winning_gl

        ram_results.append(
            {
                "date_slot_id": s_id,
                "destination_id": d_id,
                "scraped_at": scraped_at_ts,
                "cheapest_tab_price": float(eff_price),
                "best_tab_price": scrape_res.best_tab_price,
                "cheapest_airline": scrape_res.cheapest_airline,
                "cheapest_stops": scrape_res.cheapest_stops,
                "cheapest_duration": scrape_res.cheapest_duration,
                "cheapest_dep_arr": scrape_res.cheapest_dep_arr,
                "origin_airport": scrape_res.origin_airport,
                "destination_airport": scrape_res.destination_airport,
                "best_airline": scrape_res.best_airline,
                "best_stops": scrape_res.best_stops,
                "best_duration": scrape_res.best_duration,
                "best_origin_airport": scrape_res.best_origin_airport,
                "best_destination_airport": scrape_res.best_destination_airport,
                "is_self_transfer": scrape_res.is_self_transfer,
                "winning_gl": winning_gl,
                "extraction_source": scrape_res.extraction_source,
                "raw_top_offers": list(scrape_res.raw_top_offers) if config_mod.STORE_RAW_TOP_OFFERS else [],
                "scrape_dict": res_dict,
            }
        )

        winning_route = (
            f"{scrape_res.origin_airport}->{scrape_res.destination_airport}"
            if scrape_res.origin_airport and scrape_res.destination_airport
            else f"{dest_meta.get('origin')}->{dest_meta.get('destination')}"
        )
        item_summary = {
            "slot_id": s_id,
            "destination_id": d_id,
            "destination_name": dest_meta.get("name"),
            "label": s_label,
            "outbound_date": slot.get("outbound_date"),
            "return_date": slot.get("return_date"),
            "status": "OK",
            "winning_gl": winning_gl,
            "winning_route": winning_route,
            "origin_airport": scrape_res.origin_airport,
            "destination_airport": scrape_res.destination_airport,
            "cheapest_tab_price": float(eff_price),
            "best_tab_price": scrape_res.best_tab_price,
            "cheapest_airline": scrape_res.cheapest_airline,
            "cheapest_stops": scrape_res.cheapest_stops,
            "cheapest_duration": scrape_res.cheapest_duration,
            "is_self_transfer": scrape_res.is_self_transfer,
            "extraction_source": scrape_res.extraction_source,
            "cheapest_tab_status": scrape_res.cheapest_tab_status,
            "network_tier": tier_key[0],
            "network_channel": tier_key[1],
            "triggered_alert": False,
        }
        detailed_by_slot_id[s_id] = item_summary
        return item_summary

    def _advance_channel(
        current_pos: int,
        failed_route: Optional[tuple[str, str]] = None,
    ) -> tuple[int, Optional[str], bool]:
        return _select_next_escalation_channel(
            channel_chain=channel_chain,
            current_pos=current_pos,
            breaker=breaker,
            failed_route=failed_route,
        )

    # ==========================================================================
    # PHASE 2: 100% IN-RAM MULTI-GL SCRAPING (ZERO DB CALLS)
    # ==========================================================================
    run_start = time.monotonic()
    is_main_thread = threading.current_thread() is threading.main_thread()
    prev_sigterm: Any = None
    prev_sigint: Any = None
    interrupted = False
    captured_stop_reason: Optional[str] = None
    deferred_count = 0
    circuit_skipped = 0
    consecutive_direct_slot_failures = 0
    shutdown_state: dict[str, Optional[str]] = {"signal": None}

    def stop_reason() -> Optional[str]:
        if shutdown_state["signal"] is not None:
            return f"signal:{shutdown_state['signal']}"
        if soft_budget_seconds > 0 and (time.monotonic() - run_start) >= soft_budget_seconds:
            return "soft_budget"
        return None

    def _signal_handler(signum: int, frame: Any) -> None:
        try:
            sig_name = signal.Signals(signum).name
        except Exception:
            sig_name = str(signum)
        shutdown_state["signal"] = sig_name

    if is_main_thread:
        prev_sigterm = signal.getsignal(signal.SIGTERM)
        prev_sigint = signal.getsignal(signal.SIGINT)
        signal.signal(signal.SIGTERM, _signal_handler)
        signal.signal(signal.SIGINT, _signal_handler)

    session: Optional[PooledPatchrightSession] = None
    try:
        while active_idx < len(channel_chain):
            cand_channel = channel_chain[active_idx]
            if not breaker.is_available(cand_channel):
                nxt_idx, nxt_ch, ok_adv = _advance_channel(active_idx)
                if not ok_adv:
                    break
                active_idx, current_channel = nxt_idx, nxt_ch
                continue
            try:
                session = (
                    PooledPatchrightSession(
                        proxy_url=cand_channel,
                        warp_proxy_url=configured_warp_url,
                    ).start()
                    if configured_warp_url
                    else PooledPatchrightSession(proxy_url=cand_channel).start()
                )
                current_channel = session.proxy_url
                break
            except Exception as browser_init_exc:
                logger.warning(
                    "Could not start Patchright browser on (%s, %s): %s",
                    get_proxy_tier(cand_channel),
                    redact_proxy_for_log(cand_channel),
                    sanitize_log_text(browser_init_exc),
                )
                breaker.record_failure(cand_channel, browser_init_exc)
                nxt_idx, nxt_ch, ok_adv = _advance_channel(active_idx)
                if not ok_adv:
                    current_channel = None
                    session = None
                    break
                active_idx, current_channel = nxt_idx, nxt_ch

        for dest_idx, (d_id, dest_slots) in enumerate(slots_by_dest.items()):
            reason = stop_reason()
            if reason is not None:
                deferred_count = max(0, total_due - processed_count - circuit_skipped)
                logger.warning(
                    "[GRACEFUL_STOP] Stopping scraping early (reason=%s, completed=%d, deferred=%d) to flush partial results",
                    reason,
                    processed_count,
                    deferred_count,
                )
                interrupted = True
                captured_stop_reason = reason
                break

            if session is not None and dest_idx > 0:
                session.reset_for_new_destination()

            dest_meta = dest_meta_map[d_id]
            dest_gl_pool: list[str] = dest_meta["gl_pool"]
            consecutive_dest_failures = 0
            stop_requested = False

            logger.info(
                "Scraping destination [%d] %s (%s -> %s, gl_pool=%s): %d due slot(s) via (%s, %s)",
                d_id,
                dest_meta.get("name"),
                dest_meta.get("origin"),
                dest_meta.get("destination"),
                ",".join(dest_gl_pool),
                len(dest_slots),
                get_proxy_tier(current_channel),
                redact_proxy_for_log(current_channel),
            )

            for slot_idx, slot in enumerate(dest_slots):
                reason = stop_reason()
                if reason is not None:
                    deferred_count = max(0, total_due - processed_count - circuit_skipped)
                    logger.warning(
                        "[GRACEFUL_STOP] Stopping scraping early (reason=%s, completed=%d, deferred=%d) to flush partial results",
                        reason,
                        processed_count,
                        deferred_count,
                    )
                    interrupted = True
                    captured_stop_reason = reason
                    stop_requested = True
                    break

                s_id = int(slot["id"])
                s_label = slot.get("label") or f"{slot.get('outbound_date')} -> {slot.get('return_date')}"
                url = resolve_slot_google_flights_url(slot, dest_meta)
                date_range_label = f"{slot.get('outbound_date')} -> {slot.get('return_date') or 'OW'}"

                if progress_callback:
                    progress_callback(
                        processed_count,
                        total_due,
                        f"Escaneando {dest_meta.get('origin')}->{dest_meta.get('destination')} ({s_label})...",
                        None,
                    )

                scrape_res: Optional[SlotScrapeResult] = None
                used_channel: Optional[str] = current_channel
                slot_failure_exc: Optional[str] = None

                try:
                    scrape_res = scrape_date_slot_multi_gl(
                        url=url,
                        gl_pool=dest_gl_pool,
                        pooled_session=session,
                        proxy_url=current_channel,
                        date_range_label=date_range_label,
                        should_stop=lambda: stop_reason() is not None,
                    )
                    if session is not None and session.proxy_url != current_channel:
                        breaker.record_failure(current_channel, "proxy_switched_to_direct")
                        current_channel = session.proxy_url
                        used_channel = current_channel
                except (_GracefulShutdown, KeyboardInterrupt):
                    raise
                except Exception as slot_exc:
                    slot_failure_exc = sanitize_log_text(f"{type(slot_exc).__name__}: {slot_exc}")
                    if session is not None and session.proxy_url != current_channel:
                        breaker.record_failure(current_channel, "proxy_switched_to_direct")
                        current_channel = session.proxy_url
                        used_channel = current_channel
                    logger.warning(
                        "[%s] Slot id=%d Multi-GL scrape failed on (%s, %s): %s",
                        date_range_label,
                        s_id,
                        get_proxy_tier(current_channel),
                        redact_proxy_for_log(current_channel),
                        sanitize_log_text(slot_exc),
                    )
                    breaker.record_failure(current_channel, slot_exc)

                eff_price = _effective_result_price(scrape_res)

                if (scrape_res is None or eff_price is None or eff_price <= 0) and len(channel_chain) > 1 and stop_reason() is None:
                    failed_route = _effective_route_key(used_channel)
                    nxt_idx, nxt_ch, ok_adv = _advance_channel(active_idx, failed_route=failed_route)
                    if ok_adv:
                        logger.info(
                            "[%s] Escalating slot id=%d from (%s, %s) to (%s, %s).",
                            date_range_label,
                            s_id,
                            get_proxy_tier(current_channel),
                            redact_proxy_for_log(current_channel),
                            get_proxy_tier(nxt_ch),
                            redact_proxy_for_log(nxt_ch),
                        )
                        if session is not None:
                            session.close()
                            session = None
                        active_idx = nxt_idx
                        current_channel = nxt_ch
                        try:
                            session = (
                                PooledPatchrightSession(
                                    proxy_url=current_channel,
                                    warp_proxy_url=configured_warp_url,
                                ).start()
                                if configured_warp_url
                                else PooledPatchrightSession(proxy_url=current_channel).start()
                            )
                            scrape_res = scrape_date_slot_multi_gl(
                                url=url,
                                gl_pool=dest_gl_pool,
                                pooled_session=session,
                                proxy_url=current_channel,
                                date_range_label=date_range_label,
                                should_stop=lambda: stop_reason() is not None,
                            )
                            used_channel = session.proxy_url if session is not None else current_channel
                            eff_price = _effective_result_price(scrape_res)
                        except (_GracefulShutdown, KeyboardInterrupt):
                            raise
                        except Exception as esc_exc:
                            slot_failure_exc = sanitize_log_text(f"{type(esc_exc).__name__}: {esc_exc}")
                            breaker.record_failure(current_channel, esc_exc)
                            logger.warning(
                                "[%s] Escalated Multi-GL scrape failed for slot id=%d: %s",
                                date_range_label,
                                s_id,
                                sanitize_log_text(esc_exc),
                            )

                processed_count += 1

                if scrape_res is not None and eff_price is not None and eff_price > 0:
                    consecutive_dest_failures = 0
                    consecutive_direct_slot_failures = 0
                    scraped_ok += 1
                    breaker.record_success(used_channel)
                    tier_key = (get_proxy_tier(used_channel), redact_account_for_log(get_proxy_account(used_channel)))
                    tier_telemetry[tier_key] += 1

                    item_summary = _append_ram_success(
                        s_id=s_id,
                        d_id=d_id,
                        s_label=s_label,
                        slot=slot,
                        dest_meta=dest_meta,
                        scrape_res=scrape_res,
                        eff_price=eff_price,
                        tier_key=tier_key,
                    )
                    detailed_results.append(item_summary)

                    if progress_callback:
                        progress_callback(
                            processed_count,
                            total_due,
                            f"Completado {s_label} ({item_summary['winning_gl']}): Más Barato ${eff_price:,.0f} | Mejor ${(scrape_res.best_tab_price or eff_price):,.0f}",
                            item_summary,
                        )
                else:
                    failed += 1
                    tier_key = (get_proxy_tier(used_channel), f"{redact_account_for_log(get_proxy_account(used_channel))}_failed")
                    tier_telemetry[tier_key] += 1
                    ram_failed_slot_ids.append(s_id)
                    if len(failed_for_recovery) < 3:
                        failed_for_recovery.append(
                            {
                                "slot": slot,
                                "dest_meta": dest_meta,
                                "dest_gl_pool": dest_gl_pool,
                                "url": url,
                                "date_range_label": date_range_label,
                                "s_id": s_id,
                                "d_id": d_id,
                                "s_label": s_label,
                            }
                        )
                    fail_summary = {
                        "slot_id": s_id,
                        "destination_id": d_id,
                        "destination_name": dest_meta.get("name"),
                        "label": s_label,
                        "outbound_date": slot.get("outbound_date"),
                        "return_date": slot.get("return_date"),
                        "status": "FAILED",
                        "winning_gl": None,
                        "cheapest_tab_price": None,
                        "best_tab_price": None,
                        "extraction_source": "failed",
                        "network_tier": tier_key[0],
                        "network_channel": tier_key[1],
                        "failure_reason": _format_failure_reason(slot_failure_exc, session),
                        "triggered_alert": False,
                    }
                    detailed_results.append(fail_summary)

                    if progress_callback:
                        progress_callback(
                            processed_count,
                            total_due,
                            f"Sin resultados en {s_label}",
                            fail_summary,
                        )

                    if current_channel is None:
                        consecutive_direct_slot_failures += 1
                    else:
                        consecutive_direct_slot_failures = 0

                    _, _, has_more_escalation = _advance_channel(
                        active_idx,
                        failed_route=_effective_route_key(used_channel),
                    )
                    if not has_more_escalation:
                        consecutive_dest_failures += 1
                        remaining_dest_slots = len(dest_slots) - 1 - slot_idx
                        if (
                            max_consecutive_dest_failures > 0
                            and consecutive_dest_failures >= max_consecutive_dest_failures
                            and remaining_dest_slots > 0
                        ):
                            logger.warning(
                                "[CIRCUIT_BREAKER] Destination [%d] %s hit %d consecutive full failures on final route; skipping remaining %d slot(s) for this run",
                                d_id,
                                dest_meta.get("name"),
                                consecutive_dest_failures,
                                remaining_dest_slots,
                            )
                            circuit_skipped += remaining_dest_slots
                            recovered_warp_here: bool = False
                            if (
                                session is not None
                                and current_channel is None
                                and hasattr(session, "can_recover_warp_from_direct")
                                and session.can_recover_warp_from_direct()
                                and session.try_recover_warp_from_direct()
                            ):
                                recovered_warp_here = True
                                current_channel = session.proxy_url
                                consecutive_direct_slot_failures = 0
                                consecutive_dest_failures = 0
                                warp_recovered_after_cb = True
                            if soft_budget_seconds > 0 and (scraped_ok == 0 or recovered_warp_here):
                                for past_slot in dest_slots[: slot_idx + 1]:
                                    ps_id = int(past_slot["id"])
                                    if ps_id in ram_failed_slot_ids:
                                        ps_label = f"{dest_meta['name']} ({past_slot['outbound_date']}..{past_slot.get('return_date') or 'OW'})"
                                        ps_range = f"{past_slot['outbound_date']} -> {past_slot.get('return_date') or 'OW'}"
                                        cb_recovery_candidates.append(
                                            {
                                                "slot": past_slot,
                                                "dest_meta": dest_meta,
                                                "dest_gl_pool": dest_gl_pool,
                                                "url": resolve_slot_google_flights_url(past_slot, dest_meta),
                                                "date_range_label": ps_range,
                                                "s_id": ps_id,
                                                "d_id": d_id,
                                                "s_label": ps_label,
                                                "was_circuit_skipped": False,
                                            }
                                        )
                                for rem_slot in dest_slots[slot_idx + 1 :]:
                                    rs_id = int(rem_slot["id"])
                                    rs_label = f"{dest_meta['name']} ({rem_slot['outbound_date']}..{rem_slot.get('return_date') or 'OW'})"
                                    rs_range = f"{rem_slot['outbound_date']} -> {rem_slot.get('return_date') or 'OW'}"
                                    cb_recovery_candidates.append(
                                        {
                                            "slot": rem_slot,
                                            "dest_meta": dest_meta,
                                            "dest_gl_pool": dest_gl_pool,
                                            "url": resolve_slot_google_flights_url(rem_slot, dest_meta),
                                            "date_range_label": rs_range,
                                            "s_id": rs_id,
                                            "d_id": d_id,
                                            "s_label": rs_label,
                                            "was_circuit_skipped": True,
                                        }
                                    )
                            failed_for_recovery = [r for r in failed_for_recovery if r["d_id"] != d_id]
                            break

                    if (
                        consecutive_direct_slot_failures >= 3
                        and session is not None
                        and current_channel is None
                        and hasattr(session, "can_recover_warp_from_direct")
                        and session.can_recover_warp_from_direct()
                        and session.try_recover_warp_from_direct()
                    ):
                        current_channel = session.proxy_url
                        consecutive_direct_slot_failures = 0
                        consecutive_dest_failures = 0

                # Anti-ban jitter between date slots
                if slot_idx < len(dest_slots) - 1 and stop_reason() is None:
                    time.sleep(random.uniform(2.5, 4.5))
            if stop_requested:
                break

        # Final warm-session recovery pass for up to 3 failed slots when budget allows
        remaining_budget = (
            (soft_budget_seconds - (time.monotonic() - run_start))
            if soft_budget_seconds > 0
            else float("inf")
        )
        if (
            failed_for_recovery
            and len(failed_for_recovery) <= 3
            and scraped_ok > 0
            and not interrupted
            and remaining_budget >= 180.0
            and session is not None
            and stop_reason() is None
        ):
            for rec in failed_for_recovery:
                if stop_reason() is not None:
                    break
                rec_s_id = int(rec["s_id"])
                rec_d_id = int(rec["d_id"])
                rec_dest_meta = rec["dest_meta"]
                rec_slot = rec["slot"]
                rec_label = rec["s_label"]
                rec_range_label = rec["date_range_label"]
                rec_res: Optional[SlotScrapeResult] = None
                rec_channel: Optional[str] = current_channel
                try:
                    rec_res = scrape_date_slot_multi_gl(
                        url=rec["url"],
                        gl_pool=rec["dest_gl_pool"],
                        pooled_session=session,
                        proxy_url=current_channel,
                        date_range_label=rec_range_label,
                        should_stop=lambda: stop_reason() is not None,
                    )
                    if session is not None and session.proxy_url != current_channel:
                        current_channel = session.proxy_url
                        rec_channel = current_channel
                except (_GracefulShutdown, KeyboardInterrupt):
                    raise
                except Exception as rec_exc:
                    logger.warning(
                        "[WARM_RECOVERY] Retry failed for slot id=%d (%s): %s",
                        rec_s_id,
                        rec_range_label,
                        sanitize_log_text(rec_exc),
                    )
                rec_eff_price = _effective_result_price(rec_res)
                if rec_res is not None and rec_eff_price is not None and rec_eff_price > 0:
                    scraped_ok += 1
                    failed = max(0, failed - 1)
                    ram_failed_slot_ids = [x for x in ram_failed_slot_ids if x != rec_s_id]
                    breaker.record_success(rec_channel)
                    rec_tier_key = (
                        get_proxy_tier(rec_channel),
                        redact_account_for_log(get_proxy_account(rec_channel)),
                    )
                    tier_telemetry[rec_tier_key] += 1
                    rec_item_summary = _append_ram_success(
                        s_id=rec_s_id,
                        d_id=rec_d_id,
                        s_label=rec_label,
                        slot=rec_slot,
                        dest_meta=rec_dest_meta,
                        scrape_res=rec_res,
                        eff_price=rec_eff_price,
                        tier_key=rec_tier_key,
                    )
                    for idx_dr, dr in enumerate(detailed_results):
                        if dr.get("slot_id") == rec_s_id and dr.get("status") == "FAILED":
                            detailed_results[idx_dr] = rec_item_summary
                            break
                    logger.info(
                        "[WARM_RECOVERY] Recovered slot id=%d (%s, gl=%s, price=%.0f)",
                        rec_s_id,
                        rec_range_label,
                        rec_item_summary["winning_gl"],
                        float(rec_eff_price),
                    )

        # Post-circuit-breaker warm recovery for destinations skipped before session warmed
        remaining_budget = (
            (soft_budget_seconds - (time.monotonic() - run_start))
            if soft_budget_seconds > 0
            else float("inf")
        )
        if (
            cb_recovery_candidates
            and (scraped_ok > 0 or warp_recovered_after_cb)
            and not interrupted
            and soft_budget_seconds > 0
            and remaining_budget >= 240.0
            and session is not None
            and stop_reason() is None
        ):
            cb_rec_consecutive_failures = 0
            for rec in cb_recovery_candidates:
                if stop_reason() is not None:
                    break
                rec_s_id = int(rec["s_id"])
                rec_d_id = int(rec["d_id"])
                rec_dest_meta = rec["dest_meta"]
                rec_slot = rec["slot"]
                rec_label = rec["s_label"]
                rec_range_label = rec["date_range_label"]
                rec_res: Optional[SlotScrapeResult] = None
                rec_channel: Optional[str] = current_channel
                try:
                    rec_res = scrape_date_slot_multi_gl(
                        url=rec["url"],
                        gl_pool=rec["dest_gl_pool"],
                        pooled_session=session,
                        proxy_url=current_channel,
                        date_range_label=rec_range_label,
                        should_stop=lambda: stop_reason() is not None,
                    )
                    if session is not None and session.proxy_url != current_channel:
                        current_channel = session.proxy_url
                        rec_channel = current_channel
                except (_GracefulShutdown, KeyboardInterrupt):
                    raise
                except Exception as rec_exc:
                    logger.warning(
                        "[WARM_RECOVERY] Retry failed for slot id=%d (%s): %s",
                        rec_s_id,
                        rec_range_label,
                        sanitize_log_text(rec_exc),
                    )
                rec_eff_price = _effective_result_price(rec_res)
                if rec_res is not None and rec_eff_price is not None and rec_eff_price > 0:
                    cb_rec_consecutive_failures = 0
                    scraped_ok += 1
                    if rec.get("was_circuit_skipped"):
                        circuit_skipped = max(0, circuit_skipped - 1)
                    else:
                        failed = max(0, failed - 1)
                        ram_failed_slot_ids = [x for x in ram_failed_slot_ids if x != rec_s_id]
                    breaker.record_success(rec_channel)
                    rec_tier_key = (
                        get_proxy_tier(rec_channel),
                        redact_account_for_log(get_proxy_account(rec_channel)),
                    )
                    tier_telemetry[rec_tier_key] += 1
                    rec_item_summary = _append_ram_success(
                        s_id=rec_s_id,
                        d_id=rec_d_id,
                        s_label=rec_label,
                        slot=rec_slot,
                        dest_meta=rec_dest_meta,
                        scrape_res=rec_res,
                        eff_price=rec_eff_price,
                        tier_key=rec_tier_key,
                    )
                    if rec.get("was_circuit_skipped"):
                        detailed_results.append(rec_item_summary)
                    else:
                        for idx_dr, dr in enumerate(detailed_results):
                            if dr.get("slot_id") == rec_s_id and dr.get("status") == "FAILED":
                                detailed_results[idx_dr] = rec_item_summary
                                break
                    logger.info(
                        "[WARM_RECOVERY] Recovered slot id=%d (%s, gl=%s, price=%.0f)",
                        rec_s_id,
                        rec_range_label,
                        rec_item_summary["winning_gl"],
                        float(rec_eff_price),
                    )
                else:
                    cb_rec_consecutive_failures += 1
                    if scraped_ok == 0 and cb_rec_consecutive_failures >= 2:
                        logger.warning(
                            "[WARM_RECOVERY] Aborting cold recovery pass after 2 consecutive failures"
                        )
                        break
    except (_GracefulShutdown, KeyboardInterrupt) as interrupt_exc:
        interrupted = True
        captured_stop_reason = stop_reason() or type(interrupt_exc).__name__
        logger.warning("Phase 2 interrupted; flushing %d buffered RAM results before exit.", len(ram_results))
    finally:
        if is_main_thread:
            try:
                if prev_sigterm is not None:
                    signal.signal(signal.SIGTERM, prev_sigterm)
                if prev_sigint is not None:
                    signal.signal(signal.SIGINT, prev_sigint)
            except Exception:
                pass
        if session is not None:
            session.close()

        # ======================================================================
        # PHASE 3: ATOMIC BATCH FLUSH + CONSOLIDATED ALERTS + CLOSE (~2s)
        # ======================================================================
        try:
            if not dry_run and (ram_results or ram_failed_slot_ids):
                flush_stats = flush_shard_results_batch(
                    ram_results=ram_results,
                    batch_started_at=batch_started_at,
                    failed_slot_ids=ram_failed_slot_ids,
                )
                skipped_stale = int(flush_stats.get("skipped_stale", 0) or 0)
                stale_slot_ids = {int(sid) for sid in (flush_stats.get("stale_slot_ids") or [])}
                if skipped_stale > 0:
                    logger.info(
                        "[NEON_FLUSH] Batch flushed: snapshots=%d, slots_updated=%d, failed_touched=%d, skipped_stale=%d",
                        flush_stats["snapshots_inserted"],
                        flush_stats["slots_updated"],
                        flush_stats["failed_touched"],
                        skipped_stale,
                    )
                else:
                    logger.info(
                        "[NEON_FLUSH] Batch flushed: snapshots=%d, slots_updated=%d, failed_touched=%d",
                        flush_stats["snapshots_inserted"],
                        flush_stats["slots_updated"],
                        flush_stats["failed_touched"],
                    )

                close_db_connection()

                results_by_dest: dict[int, list[dict[str, Any]]] = collections.OrderedDict()
                for item in ram_results:
                    if int(item["date_slot_id"]) in stale_slot_ids:
                        continue
                    results_by_dest.setdefault(int(item["destination_id"]), []).append(item)

                sent_alert_batches: list[dict[str, Any]] = []
                for d_id, dest_ram_items in results_by_dest.items():
                    dest_meta = dest_meta_map[d_id]
                    triggered_for_dest: list[dict[str, Any]] = []

                    for item in dest_ram_items:
                        s_id = int(item["date_slot_id"])
                        slot_meta = slot_meta_by_id[s_id]
                        baseline_stats = {
                            "historical_min_price": slot_meta.get("historical_min_price"),
                            "last_alerted_at": slot_meta.get("last_alerted_at"),
                            "last_alerted_price": slot_meta.get("last_alerted_price"),
                            "prev_effective_price": slot_meta.get("prev_effective_price"),
                            "last_atl_alerted_price": slot_meta.get("last_atl_alerted_price"),
                        }
                        trig = evaluate_slot_alert_triggers(
                            slot_meta=slot_meta,
                            scrape_result=item["scrape_dict"],
                            snapshot_stats=baseline_stats,
                        )
                        if trig is not None:
                            triggered_for_dest.append(trig)
                            if s_id in detailed_by_slot_id:
                                detailed_by_slot_id[s_id]["triggered_alert"] = True

                    eligible_slots = [s for s in triggered_for_dest if not _is_slot_future_release(s)]
                    if eligible_slots:
                        msg_html = format_consolidated_destination_digest(
                            destination_meta=dest_meta,
                            triggered_slots=eligible_slots,
                            is_test=False,
                        )
                        if msg_html:
                            sent_ok, status_detail = send_telegram_message(msg_html)
                            if sent_ok:
                                alerts_sent += 1
                                sent_alert_batches.append(
                                    {
                                        "destination_id": d_id,
                                        "triggered_slots": eligible_slots,
                                        "message_preview": msg_html,
                                    }
                                )
                            else:
                                logger.error(
                                    "Failed to send Telegram digest for destination_id=%d: %s",
                                    d_id,
                                    status_detail,
                                )

                if sent_alert_batches:
                    record_alerts_batch(sent_alert_batches)
        finally:
            close_db_connection()

    elapsed = round(time.perf_counter() - start_time, 2)
    telemetry_dict = {f"{tier}:{ch}": cnt for (tier, ch), cnt in sorted(tier_telemetry.items())}
    extra_parts: list[str] = []
    if deferred_count > 0:
        extra_parts.append(f"Deferred: {deferred_count}")
    if circuit_skipped > 0:
        extra_parts.append(f"CircuitSkipped: {circuit_skipped}")
    extra_str = (" | " + " | ".join(extra_parts)) if extra_parts else ""
    logger.info(
        "Shard %d/%d finished in %.2fs | Due: %d | OK: %d | Failed: %d | Alerts: %d | Interrupted: %s%s | Telemetry: %s",
        shard_index,
        total_shards,
        elapsed,
        total_due,
        scraped_ok,
        failed,
        alerts_sent,
        interrupted,
        extra_str,
        telemetry_dict,
    )
    return {
        "shard_index": shard_index,
        "total_shards": total_shards,
        "total_due": total_due,
        "scraped_ok": scraped_ok,
        "failed": failed,
        "alerts_sent": alerts_sent,
        "interrupted": interrupted,
        "deferred": deferred_count,
        "circuit_skipped": circuit_skipped,
        "elapsed_seconds": elapsed,
        "tier_telemetry": telemetry_dict,
        "exhausted_accounts": sorted(redact_account_for_log(a) for a in breaker.exhausted_accounts),
        "stop_reason": captured_stop_reason if interrupted else stop_reason(),
        "results": detailed_results,
    }


def compute_dynamic_shard_plan(
    destinations_with_slots: Sequence[Any],
    target_weight: float = 110.0,
    max_shards: int = 12,
    total_shards_override: int = 0,
) -> dict[str, Any]:
    """
    Compute a deterministic shard count and matrix from active destinations with due slots
    using `estimate_destination_shard_weight`.
    """
    active: list[tuple[dict[str, Any], Sequence[Any]]] = []
    for item in destinations_with_slots:
        if isinstance(item, dict):
            dest = item
            slots = item.get("due_slots") if item.get("due_slots") is not None else (item.get("slots") or [])
        else:
            dest, slots = item
        if slots and len(slots) > 0:
            active.append((dest, slots))

    active_dests = len(active)
    total_due_slots = sum(len(slots) for _, slots in active)
    if active_dests == 0 or total_due_slots == 0:
        return {
            "total_shards": 0,
            "matrix": [],
            "total_weight": 0.0,
            "total_due_slots": 0,
            "active_dests": 0,
        }

    weights: list[float] = []
    for dest, slots in active:
        has_slot_count = any(
            dest.get(key) is not None
            for key in ("active_slot_count", "active_in_window_slots", "active_slots", "slot_count")
        )
        dest_for_weight = dest if has_slot_count else {**dest, "active_slot_count": len(slots)}
        weights.append(float(estimate_destination_shard_weight(dest_for_weight)))

    total_weight = round(sum(weights), 2)
    max_shards_int = max(1, int(max_shards))
    override_int = int(total_shards_override)

    if override_int > 0:
        total_shards = max(1, min(override_int, max_shards_int, active_dests))
    else:
        raw = math.ceil(total_weight / max(float(target_weight), 1.0))
        total_shards = max(1, min(max_shards_int, active_dests, raw))

    return {
        "total_shards": total_shards,
        "matrix": list(range(total_shards)),
        "total_weight": total_weight,
        "total_due_slots": total_due_slots,
        "active_dests": active_dests,
    }


def write_shard_plan_github_output(plan: dict[str, Any], output_path: str) -> None:
    """Append shard plan outputs to a GitHub Actions GITHUB_OUTPUT file."""
    if not output_path:
        return
    matrix_json = json.dumps(plan["matrix"], separators=(",", ":"))
    lines = [
        f"total_shards={plan['total_shards']}\n",
        f"matrix={matrix_json}\n",
        f"total_weight={plan['total_weight']}\n",
        f"total_due_slots={plan['total_due_slots']}\n",
        f"active_dests={plan['active_dests']}\n",
    ]
    with open(output_path, "a", encoding="utf-8") as fh:
        fh.writelines(lines)


def build_rescue_plan(
    missing_slot_ids: Sequence[int],
    max_slots_per_shard: int = 10,
    max_rescue_shards: int = 4,
    slot_destination_map: dict[int, int] | None = None,
) -> dict[str, Any]:
    """
    Partition `missing_slot_ids` into balanced rescue shards capped at `max_rescue_shards`.
    When `slot_destination_map` is provided, each destination is kept atomic via LPT bin-packing.
    """
    clean_ids = [int(sid) for sid in missing_slot_ids]
    if not clean_ids:
        return {
            "missing_count": 0,
            "rescue_shards": 0,
            "rescue_matrix": [],
            "shards": {},
        }

    cap_per_shard = max(1, int(max_slots_per_shard))
    cap_shards = max(1, int(max_rescue_shards))

    if slot_destination_map is None:
        n_shards = min(cap_shards, max(1, math.ceil(len(clean_ids) / cap_per_shard)), len(clean_ids))
        base, rem = divmod(len(clean_ids), n_shards)
        shards: dict[str, list[int]] = {}
        offset = 0
        for idx in range(n_shards):
            size = base + (1 if idx < rem else 0)
            shards[str(idx)] = clean_ids[offset : offset + size]
            offset += size
        return {
            "missing_count": len(clean_ids),
            "rescue_shards": n_shards,
            "rescue_matrix": list(range(n_shards)),
            "shards": shards,
        }

    grouped: dict[int, list[int]] = {}
    groups: list[tuple[tuple[int, int], list[int]]] = []
    for pos, sid in enumerate(clean_ids):
        raw_dest = slot_destination_map.get(sid)
        dest_id = int(raw_dest) if raw_dest is not None else 0
        if dest_id > 0:
            if dest_id not in grouped:
                grouped[dest_id] = []
                groups.append(((0, dest_id), grouped[dest_id]))
            grouped[dest_id].append(sid)
        else:
            groups.append(((1, pos), [sid]))

    n_shards = min(cap_shards, len(groups), max(1, math.ceil(len(clean_ids) / cap_per_shard)))
    ordered_groups = sorted(groups, key=lambda item: (-len(item[1]), item[0]))
    buckets: list[list[int]] = [[] for _ in range(n_shards)]
    for _, group_slots in ordered_groups:
        target_idx = min(range(n_shards), key=lambda idx: (len(buckets[idx]), idx))
        buckets[target_idx].extend(group_slots)

    shards = {str(idx): bucket for idx, bucket in enumerate(buckets) if bucket}
    return {
        "missing_count": len(clean_ids),
        "rescue_shards": len(shards),
        "rescue_matrix": list(range(len(shards))),
        "shards": shards,
    }


def plan_dynamic_shards(
    max_slots: int = MAX_SLOTS_PER_RUN,
    force_all: bool = False,
    destination_id: Optional[int] = None,
    slot_id: Optional[int] = None,
    target_weight: float = 110.0,
    max_shards: int = 12,
    total_shards_override: int = 0,
    github_output: str = "",
    plan_manifest_out: str = "",
) -> dict[str, Any]:
    """Read Phase 1 due work from Neon, close DB immediately, and compute the dynamic shard plan."""
    plan_started_at = datetime.datetime.now(datetime.timezone.utc)
    init_db()
    work_pkg = fetch_shard_due_work_package(
        shard_index=0,
        total_shards=1,
        force_all=force_all,
        max_slots=max_slots,
        due_grace_minutes=DUE_GRACE_MINUTES,
        destination_id=destination_id,
        slot_id=slot_id,
    )
    close_db_connection()

    due_slots = work_pkg.get("due_slots") or []
    sorted_due_slots = sorted(
        due_slots,
        key=lambda s: (int(s["destination_id"]), int(s["id"])),
    )
    planned_slot_ids = [int(s["id"]) for s in sorted_due_slots]

    slots_by_dest: dict[int, list[dict[str, Any]]] = collections.defaultdict(list)
    for slot in due_slots:
        slots_by_dest[int(slot["destination_id"])].append(slot)

    destinations_with_slots = [
        (dest, slots_by_dest.get(int(dest["id"]), []))
        for dest in (work_pkg.get("all_active_destinations") or [])
    ]
    plan = compute_dynamic_shard_plan(
        destinations_with_slots,
        target_weight=target_weight,
        max_shards=max_shards,
        total_shards_override=total_shards_override,
    )

    output_path = github_output or os.environ.get("GITHUB_OUTPUT", "")
    if output_path:
        write_shard_plan_github_output(plan, output_path)

    if plan_manifest_out:
        manifest_dir = os.path.dirname(os.path.abspath(plan_manifest_out))
        if manifest_dir:
            os.makedirs(manifest_dir, exist_ok=True)
        manifest_payload = {
            "plan_started_at": plan_started_at.isoformat(),
            "total_due_slots": plan["total_due_slots"],
            "planned_slot_ids": planned_slot_ids,
            "force_all": bool(force_all),
            "max_slots": int(max_slots),
        }
        with open(plan_manifest_out, "w", encoding="utf-8") as fh:
            json.dump(manifest_payload, fh, separators=(",", ":"))

    logger.info(
        "[SHARD_PLAN] total_shards=%d | active_dests=%d | due_slots=%d | total_weight=%.2f",
        plan["total_shards"],
        plan["active_dests"],
        plan["total_due_slots"],
        plan["total_weight"],
    )
    print(json.dumps(plan, separators=(",", ":")))
    return plan


def audit_missing_slots(
    plan_manifest_path: str,
    missing_out: str = "",
    max_slots_per_rescue_shard: int = 10,
    max_rescue_shards: int = 4,
    github_output: str = "",
) -> dict[str, Any]:
    """
    Compare `planned_slot_ids` in `plan_manifest_path` against `price_snapshots`
    since `plan_started_at`, build a rescue shard plan, and emit outputs/JSON.
    """
    with open(plan_manifest_path, "r", encoding="utf-8") as fh:
        manifest = json.load(fh)

    planned_slot_ids = [int(x) for x in (manifest.get("planned_slot_ids") or [])]
    plan_started_at = str(manifest.get("plan_started_at") or "")

    init_db()
    missing_rows = fetch_missing_slots_since(planned_slot_ids, plan_started_at)
    close_db_connection()

    missing_slot_ids = [sid for sid, _ in missing_rows]
    slot_destination_map = {sid: did for sid, did in missing_rows if did > 0}
    rescue_plan = build_rescue_plan(
        missing_slot_ids,
        max_slots_per_shard=max_slots_per_rescue_shard,
        max_rescue_shards=max_rescue_shards,
        slot_destination_map=slot_destination_map,
    )
    result = {
        "plan_started_at": plan_started_at,
        "missing_count": rescue_plan["missing_count"],
        "missing_slot_ids": missing_slot_ids,
        "rescue_shards": rescue_plan["rescue_shards"],
        "rescue_matrix": rescue_plan["rescue_matrix"],
        "shards": rescue_plan["shards"],
    }

    output_path = github_output or os.environ.get("GITHUB_OUTPUT", "")
    if output_path:
        matrix_json = json.dumps(result["rescue_matrix"], separators=(",", ":"))
        with open(output_path, "a", encoding="utf-8") as fh:
            fh.writelines(
                [
                    f"missing_count={result['missing_count']}\n",
                    f"rescue_shards={result['rescue_shards']}\n",
                    f"rescue_matrix={matrix_json}\n",
                ]
            )

    if missing_out:
        out_dir = os.path.dirname(os.path.abspath(missing_out))
        if out_dir:
            os.makedirs(out_dir, exist_ok=True)
        with open(missing_out, "w", encoding="utf-8") as fh:
            json.dump(result, fh, separators=(",", ":"))

    logger.info(
        "[RESCUE_AUDIT] missing_count=%d rescue_shards=%d planned=%d",
        result["missing_count"],
        result["rescue_shards"],
        len(planned_slot_ids),
    )
    print(json.dumps(result, separators=(",", ":")))
    return result


def parse_args(argv: Optional[list[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="FlightPulse Matrix v5.0 — 6-Shard Multi-GL RAM-Buffered Queue Dispatcher"
    )
    parser.add_argument(
        "--max-slots",
        type=int,
        default=MAX_SLOTS_PER_RUN,
        help=f"Maximum number of due date_slots to process in this shard (default: {MAX_SLOTS_PER_RUN})",
    )
    parser.add_argument(
        "--force-all",
        action="store_true",
        help="Ignore check_interval_minutes and force-scrape active slots up to --max-slots",
    )
    parser.add_argument(
        "--destination-id",
        type=int,
        default=None,
        help="Only check date_slots belonging to this destination ID",
    )
    parser.add_argument(
        "--slot-id",
        type=int,
        default=None,
        help="Only check a single specific date_slot ID",
    )
    parser.add_argument(
        "--shard-index",
        type=int,
        default=0,
        help="0-based index of this runner shard (default: 0)",
    )
    parser.add_argument(
        "--total-shards",
        type=int,
        default=1,
        help="Total number of parallel shards (default: 1; GitHub Actions matrix uses 6)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Run scraping without writing to Neon DB or sending Telegram alerts",
    )
    parser.add_argument(
        "--init-db-only",
        action="store_true",
        help="Initialize PostgreSQL tables/indexes and exit without scraping",
    )
    parser.add_argument(
        "--plan-shards",
        action="store_true",
        help="Compute dynamic shard plan from due slots and exit without scraping",
    )
    parser.add_argument(
        "--target-weight",
        type=float,
        default=110.0,
        help="Target shard weight for dynamic planning (default: 110.0)",
    )
    parser.add_argument(
        "--max-shards",
        type=int,
        default=12,
        help="Maximum shard count cap for dynamic planning (default: 12)",
    )
    parser.add_argument(
        "--total-shards-override",
        type=int,
        default=0,
        help="Manual shard count override when > 0 (default: 0 = auto)",
    )
    parser.add_argument(
        "--github-output",
        type=str,
        default="",
        help="Optional output file path (defaults to GITHUB_OUTPUT env var)",
    )
    parser.add_argument(
        "--soft-budget-seconds",
        type=int,
        default=DEFAULT_SOFT_BUDGET_SECONDS,
        help=f"Soft time budget in seconds before graceful flush (0 disables; default: {DEFAULT_SOFT_BUDGET_SECONDS})",
    )
    parser.add_argument(
        "--plan-manifest-out",
        type=str,
        default="",
        help="Optional JSON output path for planned_slot_ids manifest in --plan-shards",
    )
    parser.add_argument(
        "--audit-missing",
        action="store_true",
        help="Audit planned slots against price_snapshots since plan_started_at and emit rescue plan",
    )
    parser.add_argument(
        "--plan-manifest",
        type=str,
        default="",
        help="Path to plan manifest JSON produced by --plan-manifest-out",
    )
    parser.add_argument(
        "--missing-out",
        type=str,
        default="",
        help="Optional JSON output path for missing slots and rescue shard map in --audit-missing",
    )
    parser.add_argument(
        "--max-slots-per-rescue-shard",
        type=int,
        default=10,
        help="Target maximum slots per rescue shard (default: 10)",
    )
    parser.add_argument(
        "--max-rescue-shards",
        type=int,
        default=4,
        help="Maximum rescue shard count (default: 4)",
    )
    parser.add_argument(
        "--fail-if-missing",
        action="store_true",
        help="Exit with code 1 in --audit-missing when missing_count > 0",
    )
    parser.add_argument(
        "--slot-ids-file",
        type=str,
        default="",
        help="Path to missing slots JSON produced by --missing-out to target specific slots",
    )
    parser.add_argument(
        "--rescue-shard-index",
        type=int,
        default=-1,
        help="0-based rescue shard index inside --slot-ids-file (default: -1 = all missing_slot_ids)",
    )
    parser.add_argument(
        "--diagnostics-out",
        type=str,
        default="",
        help="Optional JSON output path for shard diagnostics summary",
    )
    return parser.parse_args(argv)


def main(argv: Optional[list[str]] = None) -> int:
    args = parse_args(argv)
    if args.init_db_only:
        init_db(force=True)
        close_db_connection()
        return 0
    if args.plan_shards:
        plan_dynamic_shards(
            max_slots=args.max_slots,
            force_all=args.force_all,
            destination_id=args.destination_id,
            slot_id=args.slot_id,
            target_weight=args.target_weight,
            max_shards=args.max_shards,
            total_shards_override=args.total_shards_override,
            github_output=args.github_output,
            plan_manifest_out=args.plan_manifest_out,
        )
        return 0
    if args.audit_missing:
        audit_res = audit_missing_slots(
            plan_manifest_path=args.plan_manifest,
            missing_out=args.missing_out,
            max_slots_per_rescue_shard=args.max_slots_per_rescue_shard,
            max_rescue_shards=args.max_rescue_shards,
            github_output=args.github_output,
        )
        if args.fail_if_missing and audit_res["missing_count"] > 0:
            return 1
        return 0

    target_slot_ids: Optional[list[int]] = None
    batch_started_at_override: Optional[datetime.datetime] = None
    if args.slot_ids_file:
        with open(args.slot_ids_file, "r", encoding="utf-8") as fh:
            rescue_data = json.load(fh)
        raw_plan_ts = rescue_data.get("plan_started_at")
        if isinstance(raw_plan_ts, str) and raw_plan_ts.strip():
            try:
                parsed_plan_ts = datetime.datetime.fromisoformat(raw_plan_ts.strip().replace("Z", "+00:00"))
                if parsed_plan_ts.tzinfo is None:
                    batch_started_at_override = parsed_plan_ts.replace(tzinfo=datetime.timezone.utc)
                else:
                    batch_started_at_override = parsed_plan_ts.astimezone(datetime.timezone.utc)
            except (ValueError, TypeError) as ts_exc:
                logger.warning(
                    "[RESCUE_DISPATCH] Invalid plan_started_at '%s' in %s (%s); falling back to current UTC time.",
                    raw_plan_ts,
                    args.slot_ids_file,
                    ts_exc,
                )
        if args.rescue_shard_index >= 0:
            raw_ids = (rescue_data.get("shards") or {}).get(str(args.rescue_shard_index)) or []
        else:
            raw_ids = rescue_data.get("missing_slot_ids") or []
        target_slot_ids = [int(x) for x in raw_ids]
        if not target_slot_ids:
            logger.info(
                "[RESCUE_DISPATCH] No slot IDs assigned in %s (rescue_shard_index=%d); exiting cleanly.",
                args.slot_ids_file,
                args.rescue_shard_index,
            )
            return 0

    diagnostics_out = str(args.diagnostics_out or "").strip()
    collector: Optional[_DiagnosticLogCollector] = None
    root_fp_logger = logging.getLogger("flightpulse")
    summary: Optional[dict[str, Any]] = None
    unhandled_exception: Optional[str] = None
    phase = "rescue" if args.slot_ids_file else "scan"
    report_shard_index = (
        args.rescue_shard_index
        if phase == "rescue" and args.rescue_shard_index >= 0
        else args.shard_index
    )
    dispatch_start = time.perf_counter()

    if diagnostics_out:
        collector = _DiagnosticLogCollector()
        root_fp_logger.addHandler(collector)

    try:
        summary = run_sharded_dispatcher(
            max_slots=args.max_slots,
            force_all=args.force_all,
            destination_id=args.destination_id,
            slot_id=args.slot_id,
            slot_ids=target_slot_ids,
            shard_index=args.shard_index,
            total_shards=args.total_shards,
            dry_run=args.dry_run,
            soft_budget_seconds=args.soft_budget_seconds,
            batch_started_at_override=batch_started_at_override,
        )
    except Exception as exc:
        unhandled_exception = sanitize_log_text(f"{type(exc).__name__}: {exc}")
        raise
    finally:
        if collector is not None:
            root_fp_logger.removeHandler(collector)
            collector_data = collector.to_dict()
            elapsed_seconds = (
                float(summary.get("elapsed_seconds", 0.0))
                if summary is not None
                else round(time.perf_counter() - dispatch_start, 2)
            )
            failed_slots = [
                {
                    "slot_id": item.get("slot_id"),
                    "destination_id": item.get("destination_id"),
                    "destination_name": item.get("destination_name"),
                    "outbound_date": item.get("outbound_date"),
                    "return_date": item.get("return_date"),
                    "network_tier": item.get("network_tier"),
                    "network_channel": item.get("network_channel"),
                    "failure_reason": item.get("failure_reason"),
                }
                for item in ((summary or {}).get("results") or [])
                if item.get("status") == "FAILED"
            ]
            payload: dict[str, Any] = {
                "phase": phase,
                "shard_index": int(report_shard_index),
                "total_shards": int((summary or {}).get("total_shards", args.total_shards)),
                "timestamp_utc": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                "elapsed_seconds": elapsed_seconds,
                "total_due": int((summary or {}).get("total_due", 0)),
                "scraped_ok": int((summary or {}).get("scraped_ok", 0)),
                "failed": int((summary or {}).get("failed", 0)),
                "circuit_skipped": int((summary or {}).get("circuit_skipped", 0)),
                "deferred": int((summary or {}).get("deferred", 0)),
                "alerts_sent": int((summary or {}).get("alerts_sent", 0)),
                "interrupted": bool((summary or {}).get("interrupted", False)),
                "stop_reason": (summary or {}).get("stop_reason"),
                "unhandled_exception": unhandled_exception,
                "tier_telemetry": dict((summary or {}).get("tier_telemetry") or {}),
                "exhausted_accounts": list((summary or {}).get("exhausted_accounts") or []),
                "failed_slots": failed_slots,
                "tag_counts": collector_data["tag_counts"],
                "truncated_events": collector_data["truncated_events"],
                "events": collector_data["events"],
            }
            _write_diagnostics_report(diagnostics_out, payload)

    if summary["total_due"] > 0 and summary["scraped_ok"] == 0 and not summary.get("interrupted"):
        logger.error("All %d attempted date slots failed to return prices.", summary["total_due"])
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
