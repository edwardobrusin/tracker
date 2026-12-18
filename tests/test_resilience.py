"""Unit tests for Phase 1 resilience features (WARP retention/bounce-back, CB warm recovery, rescue plan/audit)."""

from __future__ import annotations

import datetime
import json
import logging
import sys
from pathlib import Path
from typing import Any, Optional
from unittest.mock import MagicMock, patch

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import src.runner as runner_mod
import src.scraper as scraper_mod
from src.runner import build_rescue_plan, main, run_sharded_dispatcher
from src.scraper import PooledPatchrightSession, SlotScrapeResult


def _make_offer(price: float = 12500.0, gl_code: str = "MX") -> SlotScrapeResult:
    return SlotScrapeResult(
        cheapest_tab_price=price,
        cheapest_airline="TestAir",
        cheapest_stops="1 escala",
        cheapest_duration="10 h 00 min",
        cheapest_dep_arr="08:00 - 18:00",
        is_self_transfer=False,
        origin_airport="MEX",
        destination_airport="MAD",
        best_tab_price=price + 300.0,
        gl=gl_code,
        winning_gl=gl_code,
    )


def test_warp_retention_limits_and_cooldown() -> None:
    warp_url = "socks5://127.0.0.1:40000"
    sess = PooledPatchrightSession(proxy_url=warp_url, headless=True)
    assert sess._max_warp_reconnects == 6
    assert sess._warp_reconnect_cooldown_s == 25.0
    assert sess._warp_proxy_url == warp_url
    assert sess._max_warp_bounce_backs == 2

    relaunch_calls = 0

    def _fake_launch() -> None:
        nonlocal relaunch_calls
        relaunch_calls += 1

    sess._close_browser_and_context = MagicMock()  # type: ignore[method-assign]
    sess._launch_browser_and_context = _fake_launch  # type: ignore[method-assign]

    mono = {"t": 100.0}
    with (
        patch.object(scraper_mod, "_refresh_warp_tunnel", return_value=True),
        patch.object(scraper_mod.time, "monotonic", side_effect=lambda: mono["t"]),
    ):
        assert sess._try_refresh_warp_in_place() is True
        assert relaunch_calls == 1
        # Within 25s cooldown -> blocked
        mono["t"] = 110.0
        assert sess._try_refresh_warp_in_place() is False
        # Past 25s cooldown -> allowed
        mono["t"] = 126.0
        assert sess._try_refresh_warp_in_place() is True
        assert relaunch_calls == 2


def test_warp_bounce_back_from_direct_success_failure_and_cap(caplog: Any) -> None:
    warp_url = "socks5://127.0.0.1:40000"
    sess = PooledPatchrightSession(proxy_url=warp_url, headless=True)
    sess._context = MagicMock()
    sess._context.cookies.return_value = []
    sess._browser = MagicMock()
    sess._launch_browser_and_context = MagicMock()  # type: ignore[method-assign]

    sess._switch_to_direct_in_place(preserve_cookies=False)
    assert sess.proxy_url is None
    assert sess._warp_proxy_url == warp_url
    assert sess.can_recover_warp_from_direct() is True

    # Failed refresh keeps proxy_url=None and consumes 1 bounce-back attempt
    with patch.object(scraper_mod, "_refresh_warp_tunnel", return_value=False):
        assert sess.try_recover_warp_from_direct() is False
    assert sess.proxy_url is None
    assert sess._warp_bounce_back_attempts == 1
    assert sess.can_recover_warp_from_direct() is True

    # Successful refresh restores proxy_url and relaunches browser
    with (
        caplog.at_level(logging.WARNING, logger="flightpulse.scraper"),
        patch.object(scraper_mod, "_refresh_warp_tunnel", return_value=True),
    ):
        assert sess.try_recover_warp_from_direct() is True
    assert sess.proxy_url == warp_url
    assert sess._warp_bounce_back_attempts == 2
    assert any("[WARP_BOUNCE_BACK]" in rec.message for rec in caplog.records)

    # Drop to direct again: cap (_max_warp_bounce_backs=2) reached -> cannot recover
    sess._switch_to_direct_in_place(preserve_cookies=False)
    assert sess.proxy_url is None
    assert sess.can_recover_warp_from_direct() is False
    with patch.object(scraper_mod, "_refresh_warp_tunnel") as mock_ref:
        assert sess.try_recover_warp_from_direct() is False
        mock_ref.assert_not_called()


def test_dispatcher_direct_to_warp_bounce_back_and_cb_warm_recovery() -> None:
    warp_url = "socks5://127.0.0.1:40000"

    class _BounceSession:
        def __init__(self, proxy_url: Optional[str] = None) -> None:
            self.proxy_url = proxy_url
            self._warp_proxy_url = warp_url if proxy_url == warp_url else None
            self._bounce_attempts = 0

        def start(self) -> "_BounceSession":
            return self

        def reset_for_new_destination(self) -> None:
            return None

        def close(self) -> None:
            return None

        def can_recover_warp_from_direct(self) -> bool:
            return self.proxy_url is None and self._warp_proxy_url is not None and self._bounce_attempts < 2

        def try_recover_warp_from_direct(self, timeout_s: float = 20.0) -> bool:
            if not self.can_recover_warp_from_direct():
                return False
            self._bounce_attempts += 1
            self.proxy_url = self._warp_proxy_url
            return True

    # Dest 1 (5 slots) fails on direct -> triggers CB after 3 failures (2 skipped) + bounces back to WARP
    # Dest 2 (2 slots) succeeds on restored WARP -> session is now warm -> WARM_RECOVERY retries Dest 1
    # On Dest 1 retry: slot 101..104 succeed, slot 105 (previously circuit_skipped) still fails -> must NOT pollute ram_failed_slot_ids
    dest1_slots = [
        {
            "id": 100 + i,
            "destination_id": 1,
            "destination_name": "Dest1",
            "origin": "MEX",
            "destination": "MAD",
            "gl": "MX",
            "gl_pool": "MX",
            "label": f"D1-{i}",
            "outbound_date": f"2026-10-0{i}",
            "return_date": f"2026-10-1{i}",
            "google_flights_url": f"https://www.google.com/travel/flights?q=d1_{i}",
        }
        for i in range(1, 6)
    ]
    dest2_slots = [
        {
            "id": 200 + i,
            "destination_id": 2,
            "destination_name": "Dest2",
            "origin": "MEX",
            "destination": "BCN",
            "gl": "MX",
            "gl_pool": "MX",
            "label": f"D2-{i}",
            "outbound_date": f"2026-11-0{i}",
            "return_date": f"2026-11-1{i}",
            "google_flights_url": f"https://www.google.com/travel/flights?q=d2_{i}",
        }
        for i in range(1, 3)
    ]
    pkg = {
        "batch_started_at": datetime.datetime(2026, 4, 15, 12, 0, tzinfo=datetime.timezone.utc),
        "total_active_destinations": 2,
        "assigned_destinations": [
            {"id": 1, "name": "Dest1", "origin": "MEX", "destination": "MAD", "gl": "MX", "gl_pool": "MX"},
            {"id": 2, "name": "Dest2", "origin": "MEX", "destination": "BCN", "gl": "MX", "gl_pool": "MX"},
        ],
        "due_slots": dest1_slots + dest2_slots,
    }

    flushed: list[dict[str, Any]] = []
    dest2_channels: list[Optional[str]] = []

    def _fake_scrape(**kwargs: Any) -> Optional[SlotScrapeResult]:
        url = str(kwargs.get("url"))
        sess = kwargs.get("pooled_session")
        proxy = kwargs.get("proxy_url")
        if "q=d1_" in url:
            if proxy is None:
                return None
            if "q=d1_5" in url:
                return None
            return _make_offer(13000.0, "MX")
        if "q=d2_" in url:
            dest2_channels.append(proxy)
            return _make_offer(14000.0, "MX")
        return None

    def _fake_flush(*, ram_results: Any, batch_started_at: Any, failed_slot_ids: Any = None) -> dict[str, Any]:
        flushed.append(
            {
                "ram_ids": sorted(int(r["date_slot_id"]) for r in ram_results),
                "failed_slot_ids": sorted(int(x) for x in (failed_slot_ids or [])),
            }
        )
        return {
            "snapshots_inserted": len(ram_results),
            "slots_updated": len(ram_results),
            "failed_touched": len(failed_slot_ids or []),
            "skipped_stale": 0,
            "stale_slot_ids": [],
        }

    def _start_on_direct(*args: Any, **kwargs: Any) -> _BounceSession:
        # Simulate session starting on WARP then dropping to direct on slot 101
        s = _BounceSession(proxy_url=warp_url)
        s.proxy_url = None
        return s

    with (
        patch.object(runner_mod, "init_db"),
        patch.object(runner_mod, "close_db_connection"),
        patch.object(runner_mod, "fetch_shard_due_work_package", return_value=pkg),
        patch.object(runner_mod, "get_proxy_pool", return_value=[None]),
        patch.object(runner_mod, "PooledPatchrightSession", side_effect=_start_on_direct),
        patch.object(runner_mod, "scrape_date_slot_multi_gl", side_effect=_fake_scrape),
        patch.object(runner_mod, "flush_shard_results_batch", side_effect=_fake_flush),
        patch.object(runner_mod, "evaluate_slot_alert_triggers", return_value=None),
        patch.object(runner_mod.time, "sleep"),
    ):
        summary = run_sharded_dispatcher(
            max_slots=10,
            force_all=True,
            soft_budget_seconds=600,
            max_consecutive_dest_failures=3,
        )

    assert dest2_channels == [warp_url, warp_url]
    assert summary["scraped_ok"] == 6  # D2 (2) + D1 (101..104)
    assert summary["failed"] == 0
    assert summary["circuit_skipped"] == 1  # slot 105 remained skipped/unrecovered
    assert len(flushed) == 1
    assert flushed[0]["ram_ids"] == [101, 102, 103, 104, 201, 202]
    assert flushed[0]["failed_slot_ids"] == []  # 105 was circuit_skipped, not polluted into failed_slot_ids


def test_build_rescue_plan_shapes() -> None:
    empty = build_rescue_plan([])
    assert empty == {"missing_count": 0, "rescue_shards": 0, "rescue_matrix": [], "shards": {}}

    six = build_rescue_plan([11, 12, 13, 14, 15, 16], max_slots_per_shard=10, max_rescue_shards=4)
    assert six == {
        "missing_count": 6,
        "rescue_shards": 1,
        "rescue_matrix": [0],
        "shards": {"0": [11, 12, 13, 14, 15, 16]},
    }

    twenty_five = build_rescue_plan(list(range(1, 26)), max_slots_per_shard=10, max_rescue_shards=4)
    assert twenty_five["missing_count"] == 25
    assert twenty_five["rescue_shards"] == 3
    assert twenty_five["rescue_matrix"] == [0, 1, 2]
    assert [len(twenty_five["shards"][str(i)]) for i in range(3)] == [9, 8, 8]
    assert twenty_five["shards"]["0"] == list(range(1, 10))
    assert twenty_five["shards"]["1"] == list(range(10, 18))
    assert twenty_five["shards"]["2"] == list(range(18, 26))

    capped = build_rescue_plan(list(range(1, 61)), max_slots_per_shard=10, max_rescue_shards=4)
    assert capped["rescue_shards"] == 4
    assert capped["rescue_matrix"] == [0, 1, 2, 3]
    assert [len(capped["shards"][str(i)]) for i in range(4)] == [15, 15, 15, 15]


def test_audit_missing_exit_codes_and_slot_ids_file_dispatch(tmp_path: Path) -> None:
    manifest_path = tmp_path / "plan_manifest.json"
    missing_out_path = tmp_path / "missing_slots.json"
    gh_out_path = tmp_path / "github_output.txt"

    manifest_path.write_text(
        json.dumps(
            {
                "plan_started_at": "2026-04-15T12:00:00+00:00",
                "total_due_slots": 4,
                "planned_slot_ids": [10, 11, 12, 13],
                "force_all": True,
                "max_slots": 500,
            }
        ),
        encoding="utf-8",
    )

    # 1. missing_count=0 -> exit 0 even with --fail-if-missing
    with (
        patch.object(runner_mod, "init_db"),
        patch.object(runner_mod, "close_db_connection"),
        patch.object(runner_mod, "fetch_missing_slot_ids_since", return_value=[]),
    ):
        rc_ok = main(
            [
                "--audit-missing",
                "--plan-manifest",
                str(manifest_path),
                "--missing-out",
                str(missing_out_path),
                "--github-output",
                str(gh_out_path),
                "--fail-if-missing",
            ]
        )
    assert rc_ok == 0
    assert json.loads(missing_out_path.read_text(encoding="utf-8"))["missing_count"] == 0

    # 2. missing_count > 0 without --fail-if-missing -> exit 0 + outputs written
    gh_out_path.write_text("", encoding="utf-8")
    with (
        patch.object(runner_mod, "init_db"),
        patch.object(runner_mod, "close_db_connection"),
        patch.object(runner_mod, "fetch_missing_slot_ids_since", return_value=[10, 11, 13]),
    ):
        rc_warn = main(
            [
                "--audit-missing",
                "--plan-manifest",
                str(manifest_path),
                "--missing-out",
                str(missing_out_path),
                "--github-output",
                str(gh_out_path),
                "--max-slots-per-rescue-shard",
                "2",
                "--max-rescue-shards",
                "4",
            ]
        )
    assert rc_warn == 0
    gh_lines = dict(line.split("=", 1) for line in gh_out_path.read_text(encoding="utf-8").strip().splitlines())
    assert gh_lines["missing_count"] == "3"
    assert gh_lines["rescue_shards"] == "2"
    assert gh_lines["rescue_matrix"] == "[0,1]"
    missing_payload = json.loads(missing_out_path.read_text(encoding="utf-8"))
    assert missing_payload["shards"] == {"0": [10, 11], "1": [13]}

    # 3. missing_count > 0 with --fail-if-missing -> exit 1
    with (
        patch.object(runner_mod, "init_db"),
        patch.object(runner_mod, "close_db_connection"),
        patch.object(runner_mod, "fetch_missing_slot_ids_since", return_value=[10]),
    ):
        rc_fail = main(
            [
                "--audit-missing",
                "--plan-manifest",
                str(manifest_path),
                "--fail-if-missing",
            ]
        )
    assert rc_fail == 1

    # 4. --slot-ids-file + --rescue-shard-index passes exact shard slot_ids
    with patch.object(
        runner_mod,
        "run_sharded_dispatcher",
        return_value={"total_due": 1, "scraped_ok": 1, "interrupted": False},
    ) as mock_disp:
        rc_rescue = main(
            [
                "--slot-ids-file",
                str(missing_out_path),
                "--rescue-shard-index",
                "1",
                "--force-all",
            ]
        )
    assert rc_rescue == 0
    mock_disp.assert_called_once()
    assert mock_disp.call_args.kwargs["slot_ids"] == [13]

    # 5. Empty rescue shard exits cleanly with 0 without calling dispatcher
    with patch.object(runner_mod, "run_sharded_dispatcher") as mock_disp_empty:
        rc_empty = main(
            [
                "--slot-ids-file",
                str(missing_out_path),
                "--rescue-shard-index",
                "9",
            ]
        )
    assert rc_empty == 0
    mock_disp_empty.assert_not_called()


def test_flight_tracker_workflow_rescue_pipeline() -> None:
    wf_path = ROOT_DIR / ".github" / "workflows" / "flight_tracker.yml"
    raw_text = wf_path.read_text(encoding="utf-8")

    try:
        import yaml  # type: ignore[import-untyped]
    except ImportError:
        yaml = None

    if yaml is not None:
        wf = yaml.safe_load(raw_text)
        jobs = wf["jobs"]
        assert list(jobs.keys()) == [
            "plan-shards",
            "scan-flight-matrix",
            "audit-missing",
            "rescue-missing",
            "verify-complete",
        ]
        assert jobs["scan-flight-matrix"].get("continue-on-error") is True
        assert jobs["rescue-missing"].get("continue-on-error") is True
        assert jobs["verify-complete"].get("continue-on-error") is not True
        assert "rescue-missing" in (jobs["verify-complete"].get("needs") or [])

        plan_runs = "\n".join(str(s.get("run", "")) for s in jobs["plan-shards"]["steps"])
        assert "--plan-manifest-out plan_manifest.json" in plan_runs

        rescue_runs = "\n".join(str(s.get("run", "")) for s in jobs["rescue-missing"]["steps"])
        assert "--slot-ids-file missing_slots.json" in rescue_runs
        assert "--force-all" in rescue_runs

        verify_runs = "\n".join(str(s.get("run", "")) for s in jobs["verify-complete"]["steps"])
        assert "--fail-if-missing" in verify_runs
    else:
        for job_name in (
            "plan-shards:",
            "scan-flight-matrix:",
            "audit-missing:",
            "rescue-missing:",
            "verify-complete:",
        ):
            assert job_name in raw_text
        assert "--plan-manifest-out plan_manifest.json" in raw_text
        assert "--slot-ids-file missing_slots.json" in raw_text
        assert "--force-all" in raw_text
        assert "--fail-if-missing" in raw_text

