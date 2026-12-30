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
        patch.object(runner_mod, "fetch_missing_slots_since", return_value=[]),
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
        patch.object(runner_mod, "fetch_missing_slots_since", return_value=[(10, 1), (11, 1), (13, 2)]),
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
        patch.object(runner_mod, "fetch_missing_slots_since", return_value=[(10, 1)]),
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


def test_rescue_slot_ids_file_propagates_plan_started_at_override(tmp_path: Path) -> None:
    missing_out_path = tmp_path / "missing_slots.json"
    plan_ts_str = "2026-12-21T12:00:00+00:00"
    expected_plan_dt = datetime.datetime(2026, 12, 21, 12, 0, 0, tzinfo=datetime.timezone.utc)
    missing_out_path.write_text(
        json.dumps(
            {
                "plan_started_at": plan_ts_str,
                "missing_count": 1,
                "missing_slot_ids": [101],
                "rescue_shards": 1,
                "rescue_matrix": [0],
                "shards": {"0": [101]},
            }
        ),
        encoding="utf-8",
    )

    # 1. main() parses plan_started_at and passes batch_started_at_override
    with patch.object(
        runner_mod,
        "run_sharded_dispatcher",
        return_value={"total_due": 1, "scraped_ok": 1, "interrupted": False},
    ) as mock_disp:
        rc = main(
            [
                "--slot-ids-file",
                str(missing_out_path),
                "--rescue-shard-index",
                "0",
                "--force-all",
            ]
        )
    assert rc == 0
    mock_disp.assert_called_once()
    assert mock_disp.call_args.kwargs["batch_started_at_override"] == expected_plan_dt

    # 2. run_sharded_dispatcher() uses override for batch_started_at while keeping real scraped_at
    pkg = {
        "shard_index": 0,
        "total_shards": 1,
        "all_active_destinations": [
            {"id": 1, "name": "Dest1", "origin": "MEX", "destination": "MAD", "gl": "MX", "gl_pool": "MX"}
        ],
        "assigned_destinations": [
            {"id": 1, "name": "Dest1", "origin": "MEX", "destination": "MAD", "gl": "MX", "gl_pool": "MX"}
        ],
        "due_slots": [
            {
                "id": 101,
                "destination_id": 1,
                "destination_name": "Dest1",
                "origin": "MEX",
                "destination": "MAD",
                "gl": "MX",
                "gl_pool": "MX",
                "label": "D1-1",
                "outbound_date": "2027-06-01",
                "return_date": "2027-06-15",
                "google_flights_url": "https://www.google.com/travel/flights?q=d1_1",
            }
        ],
    }
    captured_flush: dict[str, Any] = {}

    def _fake_flush(*, ram_results: Any, batch_started_at: Any, failed_slot_ids: Any = None) -> dict[str, Any]:
        captured_flush["batch_started_at"] = batch_started_at
        captured_flush["ram_results"] = list(ram_results)
        return {
            "snapshots_inserted": len(ram_results),
            "slots_updated": len(ram_results),
            "failed_touched": 0,
            "skipped_stale": 0,
            "stale_slot_ids": [],
        }

    fake_sess = MagicMock()
    fake_sess.proxy_url = None
    fake_sess.start.return_value = fake_sess

    with (
        patch.object(runner_mod, "init_db"),
        patch.object(runner_mod, "close_db_connection"),
        patch.object(runner_mod, "fetch_shard_due_work_package", return_value=pkg),
        patch.object(runner_mod, "get_proxy_pool", return_value=[None]),
        patch.object(runner_mod, "PooledPatchrightSession", return_value=fake_sess),
        patch.object(runner_mod, "scrape_date_slot_multi_gl", return_value=_make_offer(13000.0, "MX")),
        patch.object(runner_mod, "flush_shard_results_batch", side_effect=_fake_flush),
        patch.object(runner_mod, "evaluate_slot_alert_triggers", return_value=None),
    ):
        summary = run_sharded_dispatcher(
            max_slots=1,
            force_all=True,
            slot_ids=[101],
            batch_started_at_override=expected_plan_dt,
        )

    assert summary["scraped_ok"] == 1
    assert captured_flush["batch_started_at"] == expected_plan_dt
    assert captured_flush["ram_results"][0]["scraped_at"] != expected_plan_dt


def test_refresh_warp_tunnel_sudo_fallback_and_connect_failure(caplog: Any) -> None:
    # Case A: warp-cli returns rc=1, sudo -n warp-cli returns rc=0 -> succeeds
    def _subproc_sudo_ok(cmd: list[str], **kwargs: Any) -> MagicMock:
        if cmd[0] == "warp-cli":
            return MagicMock(returncode=1, stdout="", stderr="Permission denied")
        if cmd[:2] == ["sudo", "-n"]:
            return MagicMock(returncode=0, stdout="", stderr="")
        return MagicMock(returncode=0, stdout="", stderr="")

    trace_seq = iter([(True, "104.28.1.1"), (True, "104.28.2.2")])
    with (
        patch.object(scraper_mod.shutil, "which", side_effect=lambda name: f"/usr/bin/{name}"),
        patch.object(scraper_mod, "_probe_warp_trace", side_effect=lambda timeout_s=4.0: next(trace_seq)),
        patch.object(scraper_mod.subprocess, "run", side_effect=_subproc_sudo_ok) as mock_run_a,
        patch.object(scraper_mod.time, "sleep"),
    ):
        ok_a = scraper_mod._refresh_warp_tunnel(timeout_s=15.0)

    assert ok_a is True
    called_cmds = [call.args[0] for call in mock_run_a.call_args_list]
    assert ["sudo", "-n", "warp-cli", "--accept-tos", "disconnect"] in called_cmds
    assert ["sudo", "-n", "warp-cli", "--accept-tos", "connect"] in called_cmds

    # Case B: both warp-cli connect and sudo -n warp-cli connect return rc=1 -> logs WARNING & returns False
    def _subproc_connect_fail(cmd: list[str], **kwargs: Any) -> MagicMock:
        if "connect" in cmd:
            return MagicMock(returncode=1, stdout="", stderr="daemon unreachable")
        return MagicMock(returncode=0, stdout="", stderr="")

    caplog.clear()
    with (
        caplog.at_level(logging.WARNING, logger="flightpulse.scraper"),
        patch.object(scraper_mod.shutil, "which", side_effect=lambda name: f"/usr/bin/{name}"),
        patch.object(scraper_mod, "_probe_warp_trace", return_value=(True, "104.28.1.1")),
        patch.object(scraper_mod.subprocess, "run", side_effect=_subproc_connect_fail),
        patch.object(scraper_mod.time, "sleep"),
    ):
        ok_b = scraper_mod._refresh_warp_tunnel(timeout_s=15.0)

    assert ok_b is False
    assert any(
        "[WARP_CLI]" in rec.message and "daemon unreachable" in rec.message
        for rec in caplog.records
    )


def test_warp_bounce_back_resets_reconnect_attempts_and_handles_relaunch_failure() -> None:
    warp_url = "socks5://127.0.0.1:40000"
    sess = PooledPatchrightSession(proxy_url=warp_url, headless=True)
    sess._context = MagicMock()
    sess._context.cookies.return_value = []
    sess._browser = MagicMock()
    sess._warp_reconnect_attempts = 6
    sess._launch_browser_and_context = MagicMock()  # type: ignore[method-assign]

    # Case A: successful bounce-back resets _warp_reconnect_attempts to 0 and restores proxy_url
    sess._switch_to_direct_in_place(preserve_cookies=False)
    assert sess.proxy_url is None
    with patch.object(scraper_mod, "_refresh_warp_tunnel", return_value=True):
        assert sess.try_recover_warp_from_direct() is True
    assert sess.proxy_url == warp_url
    assert sess._warp_reconnect_attempts == 0

    # Case B: relaunch failure restores proxy_url=None and does NOT reset _warp_reconnect_attempts
    sess._switch_to_direct_in_place(preserve_cookies=False)
    sess._warp_reconnect_attempts = 4
    sess._launch_browser_and_context = MagicMock(side_effect=RuntimeError("chrome crash"))  # type: ignore[method-assign]
    with patch.object(scraper_mod, "_refresh_warp_tunnel", return_value=True):
        assert sess.try_recover_warp_from_direct() is False
    assert sess.proxy_url is None
    assert sess._warp_reconnect_attempts == 4


def test_fetch_missing_slot_ids_since_applies_clock_skew_margin() -> None:
    import src.db as db_mod

    captured: dict[str, Any] = {}

    class _FakeCursor:
        def execute(self, query: Any, params: Any = None) -> None:
            captured["query"] = str(query)
            captured["params"] = params

        def fetchall(self) -> list[dict[str, int]]:
            return [{"id": 10}]

        def __enter__(self) -> "_FakeCursor":
            return self

        def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
            return None

    class _FakeConn:
        def cursor(self, *args: Any, **kwargs: Any) -> _FakeCursor:
            return _FakeCursor()

        def __enter__(self) -> "_FakeConn":
            return self

        def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
            return None

    with patch.object(db_mod, "get_connection", return_value=_FakeConn()):
        missing = db_mod.fetch_missing_slot_ids_since([10, 11], "2026-12-21T12:00:00+00:00")

    assert missing == [10]
    assert captured["params"][0] == [10, 11]
    assert captured["params"][1] == datetime.datetime(2026, 12, 21, 11, 59, 0, tzinfo=datetime.timezone.utc)


def test_build_rescue_plan_respects_destination_boundaries() -> None:
    slot_map_20 = {
        **{sid: 1 for sid in range(101, 107)},
        **{sid: 2 for sid in range(201, 207)},
        **{sid: 3 for sid in range(301, 305)},
        **{sid: 4 for sid in range(401, 405)},
    }
    ids_20 = list(slot_map_20.keys())
    plan_20 = build_rescue_plan(
        ids_20,
        max_slots_per_shard=10,
        max_rescue_shards=4,
        slot_destination_map=slot_map_20,
    )
    assert plan_20["missing_count"] == 20
    assert plan_20["rescue_shards"] == 2
    assert plan_20["rescue_matrix"] == [0, 1]
    assert [len(plan_20["shards"][str(i)]) for i in range(2)] == [10, 10]
    flattened_20 = [sid for i in range(2) for sid in plan_20["shards"][str(i)]]
    assert sorted(flattened_20) == sorted(ids_20)
    assert len(flattened_20) == len(set(flattened_20))
    for dest_id in (1, 2, 3, 4):
        dest_shards = [
            shard_key
            for shard_key, shard_slots in plan_20["shards"].items()
            if any(slot_map_20[sid] == dest_id for sid in shard_slots)
        ]
        assert len(dest_shards) == 1

    slot_map_35 = {
        dest_id * 100 + offset: dest_id
        for dest_id in range(1, 6)
        for offset in range(1, 8)
    }
    ids_35 = list(slot_map_35.keys())
    plan_35 = build_rescue_plan(
        ids_35,
        max_slots_per_shard=10,
        max_rescue_shards=4,
        slot_destination_map=slot_map_35,
    )
    assert plan_35["missing_count"] == 35
    assert plan_35["rescue_shards"] <= min(4, 5)
    assert plan_35["rescue_shards"] == 4
    assert sorted(len(plan_35["shards"][str(i)]) for i in range(4)) == [7, 7, 7, 14]
    flattened_35 = [sid for i in range(4) for sid in plan_35["shards"][str(i)]]
    assert sorted(flattened_35) == sorted(ids_35)
    assert len(flattened_35) == len(set(flattened_35))
    for dest_id in range(1, 6):
        dest_shards = [
            shard_key
            for shard_key, shard_slots in plan_35["shards"].items()
            if any(slot_map_35[sid] == dest_id for sid in shard_slots)
        ]
        assert len(dest_shards) == 1


def test_audit_missing_passes_destination_boundaries_to_rescue_plan(tmp_path: Path) -> None:
    manifest_path = tmp_path / "plan_manifest.json"
    missing_out_path = tmp_path / "missing_slots.json"
    gh_out_path = tmp_path / "github_output.txt"

    missing_rows = [
        (101, 1),
        (102, 1),
        (103, 1),
        (104, 1),
        (201, 2),
        (202, 2),
        (203, 2),
        (204, 2),
        (301, 3),
        (302, 3),
        (303, 3),
        (304, 3),
    ]
    planned_ids = [sid for sid, _ in missing_rows]
    slot_to_dest = dict(missing_rows)
    manifest_path.write_text(
        json.dumps(
            {
                "plan_started_at": "2026-12-23T12:00:00+00:00",
                "total_due_slots": len(planned_ids),
                "planned_slot_ids": planned_ids,
                "force_all": True,
                "max_slots": 500,
            }
        ),
        encoding="utf-8",
    )

    with (
        patch.object(runner_mod, "init_db"),
        patch.object(runner_mod, "close_db_connection"),
        patch.object(runner_mod, "fetch_missing_slots_since", return_value=missing_rows),
    ):
        rc = main(
            [
                "--audit-missing",
                "--plan-manifest",
                str(manifest_path),
                "--missing-out",
                str(missing_out_path),
                "--github-output",
                str(gh_out_path),
                "--max-slots-per-rescue-shard",
                "6",
                "--max-rescue-shards",
                "4",
            ]
        )

    assert rc == 0
    payload = json.loads(missing_out_path.read_text(encoding="utf-8"))
    assert list(payload.keys()) == [
        "plan_started_at",
        "missing_count",
        "missing_slot_ids",
        "rescue_shards",
        "rescue_matrix",
        "shards",
    ]
    assert payload["plan_started_at"] == "2026-12-23T12:00:00+00:00"
    assert payload["missing_count"] == 12
    assert payload["missing_slot_ids"] == planned_ids
    assert payload["rescue_shards"] == 2
    assert payload["rescue_matrix"] == [0, 1]
    assert sorted(sid for s in payload["shards"].values() for sid in s) == sorted(planned_ids)
    for dest_id in (1, 2, 3):
        dest_shards = [
            shard_key
            for shard_key, shard_slots in payload["shards"].items()
            if any(slot_to_dest[sid] == dest_id for sid in shard_slots)
        ]
        assert len(dest_shards) == 1


def test_diagnostic_log_collector_sanitizes_counts_and_truncates() -> None:
    collector = runner_mod._DiagnosticLogCollector(max_events=3)
    test_logger = logging.getLogger("flightpulse.diag_test")
    test_logger.setLevel(logging.INFO)
    test_logger.propagate = False
    test_logger.addHandler(collector)
    try:
        test_logger.info("routine info message ignored")
        test_logger.warning("proxy failed via http://user:secret@1.2.3.4:8080 hard_block")
        test_logger.warning("empty_shell detected on page")
        test_logger.error("[WARP_CLI] warp restart failed")
        test_logger.info("[CIRCUIT_BREAKER] tripped after 3 failures")
    finally:
        test_logger.removeHandler(collector)

    data = collector.to_dict()
    assert len(data["events"]) == 3
    assert data["truncated_events"] == 1
    assert all("secret" not in evt["message"] for evt in data["events"])
    assert all("user:secret" not in evt["message"] for evt in data["events"])
    assert data["tag_counts"]["hard_block"] == 1
    assert data["tag_counts"]["empty_shell"] == 1
    assert data["tag_counts"]["warp_cli"] == 1
    assert data["tag_counts"]["circuit_breaker"] == 1
    assert data["tag_counts"]["warnings"] == 2
    assert data["tag_counts"]["errors"] == 1


def test_runner_writes_diagnostics_json_with_failure_reason(tmp_path: Path) -> None:
    fake_sess = MagicMock()
    fake_sess._last_diag = {"reason": "hard_block", "proxy": "http://user:secret@1.2.3.4:8080"}
    assert "secret" not in runner_mod._format_failure_reason(None, fake_sess)
    assert "hard_block" in runner_mod._format_failure_reason(None, fake_sess)
    assert "secret" not in runner_mod._format_failure_reason(
        "RuntimeError: http://user:secret@1.2.3.4:8080",
        fake_sess,
    )

    direct_path = tmp_path / "direct_diag.json"
    runner_mod._write_diagnostics_report(str(direct_path), {"phase": "scan", "ok": True})
    assert json.loads(direct_path.read_text(encoding="utf-8")) == {"phase": "scan", "ok": True}

    diag_ok_path = tmp_path / "diag_scan_2.json"
    fake_summary = {
        "total_shards": 4,
        "elapsed_seconds": 12.5,
        "total_due": 2,
        "scraped_ok": 1,
        "failed": 1,
        "circuit_skipped": 0,
        "deferred": 0,
        "alerts_sent": 0,
        "interrupted": False,
        "stop_reason": None,
        "tier_telemetry": {"warp": 1},
        "exhausted_accounts": ["acct-1"],
        "results": [
            {
                "slot_id": 101,
                "destination_id": 1,
                "destination_name": "Dest1",
                "status": "OK",
            },
            {
                "slot_id": 102,
                "destination_id": 1,
                "destination_name": "Dest1",
                "outbound_date": "2027-06-01",
                "return_date": "2027-06-15",
                "network_tier": "direct",
                "network_channel": "direct_failed",
                "failure_reason": runner_mod._format_failure_reason(None, fake_sess),
                "status": "FAILED",
            },
        ],
    }

    def _dispatch_with_log(**kwargs: Any) -> dict[str, Any]:
        logging.getLogger("flightpulse.runner").warning(
            "slot 102 failed via http://user:secret@1.2.3.4:8080 empty_shell"
        )
        return fake_summary

    with patch.object(runner_mod, "run_sharded_dispatcher", side_effect=_dispatch_with_log):
        rc = main(
            [
                "--shard-index",
                "2",
                "--total-shards",
                "4",
                "--diagnostics-out",
                str(diag_ok_path),
            ]
        )

    assert rc == 0
    payload = json.loads(diag_ok_path.read_text(encoding="utf-8"))
    assert payload["phase"] == "scan"
    assert payload["shard_index"] == 2
    assert payload["exhausted_accounts"] == ["acct-1"]
    assert payload["tag_counts"]["empty_shell"] == 1
    assert len(payload["failed_slots"]) == 1
    assert "hard_block" in payload["failed_slots"][0]["failure_reason"]
    assert "secret" not in diag_ok_path.read_text(encoding="utf-8")

    diag_err_path = tmp_path / "diag_scan_3.json"
    raised = False
    with patch.object(
        runner_mod,
        "run_sharded_dispatcher",
        side_effect=RuntimeError("boom http://user:secret@1.2.3.4:8080"),
    ):
        try:
            main(
                [
                    "--shard-index",
                    "3",
                    "--total-shards",
                    "4",
                    "--diagnostics-out",
                    str(diag_err_path),
                ]
            )
        except RuntimeError:
            raised = True

    assert raised is True
    err_raw = diag_err_path.read_text(encoding="utf-8")
    assert "secret" not in err_raw
    err_payload = json.loads(err_raw)
    assert err_payload["unhandled_exception"] is not None
    assert "RuntimeError: boom" in err_payload["unhandled_exception"]


def test_consolidate_diagnostics_statuses_and_missing_shards(tmp_path: Path) -> None:
    from scripts.consolidate_diagnostics import consolidate_diagnostics, write_diagnostics_markdown

    manifest_path = tmp_path / "plan_manifest.json"
    manifest_path.write_text(
        json.dumps(
            {
                "plan_started_at": "2026-12-23T12:00:00+00:00",
                "planned_slot_ids": [1, 2],
            }
        ),
        encoding="utf-8",
    )

    def _base_report(phase: str, shard_index: int, **overrides: Any) -> dict[str, Any]:
        report: dict[str, Any] = {
            "phase": phase,
            "shard_index": shard_index,
            "elapsed_seconds": 10.0,
            "total_due": 1,
            "scraped_ok": 1,
            "failed": 0,
            "circuit_skipped": 0,
            "deferred": 0,
            "interrupted": False,
            "stop_reason": None,
            "unhandled_exception": None,
            "tier_telemetry": {"warp": 1},
            "failed_slots": [],
            "tag_counts": {"warnings": 0, "errors": 0},
            "events": [],
        }
        report.update(overrides)
        return report

    clean_dir = tmp_path / "clean"
    clean_dir.mkdir()
    (clean_dir / "diag_scan_0.json").write_text(json.dumps(_base_report("scan", 0)), encoding="utf-8")
    res_clean = consolidate_diagnostics(
        diagnostics_dir=str(clean_dir),
        plan_manifest=str(manifest_path),
        expected_scan_shards=1,
        expected_rescue_shards=0,
    )
    assert res_clean["status"] == "GREEN_CLEAN"
    assert res_clean["missing_shards"] == []
    assert res_clean["corrupt_files"] == []

    warn_dir = tmp_path / "warn"
    warn_dir.mkdir()
    dup_event = {"level": "WARNING", "message": "repeated timeout"}
    (warn_dir / "diag_scan_0.json").write_text(
        json.dumps(
            _base_report(
                "scan",
                0,
                tag_counts={"warnings": 2, "errors": 0},
                events=[dup_event, dup_event],
            )
        ),
        encoding="utf-8",
    )
    (warn_dir / "diag_scan_2.json").write_text("{not-json", encoding="utf-8")
    res_warn = consolidate_diagnostics(
        diagnostics_dir=str(warn_dir),
        plan_manifest=str(manifest_path),
        expected_scan_shards=2,
        expected_rescue_shards=0,
    )
    assert res_warn["status"] == "GREEN_WITH_WARNINGS"
    assert res_warn["missing_shards"] == ["scan:1"]
    assert len(res_warn["corrupt_files"]) == 1
    assert "(x2, S0)" in res_warn["markdown"]

    rescue_dir = tmp_path / "rescue"
    rescue_dir.mkdir()
    (rescue_dir / "diag_scan_0.json").write_text(json.dumps(_base_report("scan", 0)), encoding="utf-8")
    (rescue_dir / "diag_rescue_0.json").write_text(json.dumps(_base_report("rescue", 0)), encoding="utf-8")
    missing_scan_path = tmp_path / "missing_scan.json"
    missing_scan_path.write_text(json.dumps({"missing_slot_ids": [2]}), encoding="utf-8")
    missing_rescue_empty_path = tmp_path / "missing_rescue_empty.json"
    missing_rescue_empty_path.write_text(json.dumps({"missing_slot_ids": []}), encoding="utf-8")
    res_rescue = consolidate_diagnostics(
        diagnostics_dir=str(rescue_dir),
        plan_manifest=str(manifest_path),
        missing_after_scan=str(missing_scan_path),
        missing_after_rescue=str(missing_rescue_empty_path),
        expected_scan_shards=1,
        expected_rescue_shards=1,
    )
    assert res_rescue["status"] == "GREEN_WITH_RESCUE"
    assert res_rescue["final_missing_count"] == 0

    missing_rescue_red_path = tmp_path / "missing_rescue_red.json"
    missing_rescue_red_path.write_text(json.dumps({"missing_slot_ids": [2]}), encoding="utf-8")
    res_red = consolidate_diagnostics(
        diagnostics_dir=str(rescue_dir),
        plan_manifest=str(manifest_path),
        missing_after_scan=str(missing_scan_path),
        missing_after_rescue=str(missing_rescue_red_path),
        expected_scan_shards=1,
        expected_rescue_shards=1,
    )
    assert res_red["status"] == "RED_INCOMPLETE"
    assert res_red["final_missing_count"] == 1

    out_md = tmp_path / "out.md"
    summary_file = tmp_path / "summary.md"
    write_diagnostics_markdown(res_red["markdown"], output_md=str(out_md), step_summary=str(summary_file))
    assert out_md.read_text(encoding="utf-8") == res_red["markdown"]
    assert "RED_INCOMPLETE" in summary_file.read_text(encoding="utf-8")


def test_workflow_diagnostics_artifact_contract() -> None:
    wf_path = ROOT_DIR / ".github" / "workflows" / "flight_tracker.yml"
    raw_text = wf_path.read_text(encoding="utf-8")

    try:
        import yaml
    except ImportError:
        yaml = None

    assert "--diagnostics-out" in raw_text
    assert "diag-scan-" in raw_text
    assert "diag-rescue-" in raw_text
    assert "pattern: diag-scan-*" in raw_text
    assert "pattern: diag-*" in raw_text
    assert "--missing-out final_missing.json" in raw_text
    assert "--fail-if-missing" in raw_text
    assert "$GITHUB_STEP_SUMMARY" in raw_text

    if yaml is not None:
        wf = yaml.safe_load(raw_text)
        jobs = wf["jobs"]
        scan_steps = jobs["scan-flight-matrix"]["steps"]
        rescue_steps = jobs["rescue-missing"]["steps"]
        audit_steps = jobs["audit-missing"]["steps"]
        verify_steps = jobs["verify-complete"]["steps"]

        assert any(
            "--diagnostics-out" in str(s.get("run", "")) and "matrix.shard" in str(s.get("run", ""))
            for s in scan_steps
        )
        assert any(
            s.get("uses") == "actions/upload-artifact@v4"
            and "diag-scan-${{ matrix.shard }}" == (s.get("with") or {}).get("name")
            for s in scan_steps
        )

        assert any(
            "--diagnostics-out" in str(s.get("run", "")) and "matrix.rescue_shard" in str(s.get("run", ""))
            for s in rescue_steps
        )
        assert any(
            s.get("uses") == "actions/upload-artifact@v4"
            and "diag-rescue-${{ matrix.rescue_shard }}" == (s.get("with") or {}).get("name")
            for s in rescue_steps
        )

        audit_uploads = [
            s for s in audit_steps if (s.get("with") or {}).get("name") == "run-diagnostics"
        ]
        assert len(audit_uploads) == 1
        assert "steps.audit.outputs.missing_count == '0'" in str(audit_uploads[0].get("if", ""))

        audit_nonzero_summary = [
            s
            for s in audit_steps
            if "missing_count != '0'" in str(s.get("if", ""))
            and "$GITHUB_STEP_SUMMARY" in str(s.get("run", ""))
        ]
        assert len(audit_nonzero_summary) == 1

        assert jobs["verify-complete"]["needs"] == ["plan-shards", "audit-missing", "rescue-missing"]
        verify_uploads = [
            s for s in verify_steps if (s.get("with") or {}).get("name") == "run-diagnostics"
        ]
        assert len(verify_uploads) == 1
        assert "always() && !cancelled()" in str(verify_uploads[0].get("if", ""))
        assert any(
            "--missing-out final_missing.json" in str(s.get("run", ""))
            and "--fail-if-missing" in str(s.get("run", ""))
            for s in verify_steps
        )


def test_workflow_lightweight_jobs_use_requirements_lite() -> None:
    req_lite_path = ROOT_DIR / "requirements-lite.txt"
    assert req_lite_path.is_file()
    req_lite_text = req_lite_path.read_text(encoding="utf-8")
    assert "psycopg[binary]" in req_lite_text
    for forbidden in (
        "patchright",
        "streamlit",
        "plotly",
        "pandas",
        "curl_cffi",
        "fast-flights",
        "pydantic",
    ):
        assert forbidden not in req_lite_text

    wf_path = ROOT_DIR / ".github" / "workflows" / "flight_tracker.yml"
    raw_text = wf_path.read_text(encoding="utf-8")
    lite_jobs = ("plan-shards", "audit-missing", "verify-complete")
    heavy_jobs = ("scan-flight-matrix", "rescue-missing")

    try:
        import yaml
    except ImportError:
        yaml = None

    if yaml is not None:
        wf = yaml.safe_load(raw_text)
        jobs = wf["jobs"]
        for job_name in lite_jobs:
            steps = jobs[job_name]["steps"]
            setup_steps = [
                s for s in steps if s.get("uses") == "actions/setup-python@v5"
            ]
            assert len(setup_steps) == 1
            assert (setup_steps[0].get("with") or {}).get("cache-dependency-path") == "requirements-lite.txt"
            install_runs = [
                str(s.get("run", "")) for s in steps if "pip install" in str(s.get("run", ""))
            ]
            assert len(install_runs) == 1
            assert "requirements-lite.txt" in install_runs[0]
            assert "requirements.txt" not in install_runs[0]
            assert "--upgrade pip" not in install_runs[0]
            job_blob = yaml.safe_dump(jobs[job_name])
            assert "requirements.txt" not in job_blob
            assert "--upgrade pip" not in job_blob

        for job_name in heavy_jobs:
            steps = jobs[job_name]["steps"]
            install_runs = [
                str(s.get("run", "")) for s in steps if "pip install" in str(s.get("run", ""))
            ]
            assert len(install_runs) == 1
            assert "requirements.txt" in install_runs[0]
            assert "requirements-lite.txt" not in install_runs[0]
    else:
        lines = raw_text.splitlines()
        job_blocks: dict[str, str] = {}
        current_job: Optional[str] = None
        buffer: list[str] = []
        in_jobs = False
        for line in lines:
            if line == "jobs:":
                in_jobs = True
                continue
            if not in_jobs:
                continue
            if line.startswith("  ") and not line.startswith("   ") and line.rstrip().endswith(":"):
                if current_job is not None:
                    job_blocks[current_job] = "\n".join(buffer)
                current_job = line.strip()[:-1]
                buffer = []
            elif current_job is not None:
                buffer.append(line)
        if current_job is not None:
            job_blocks[current_job] = "\n".join(buffer)

        for job_name in lite_jobs:
            block = job_blocks[job_name]
            assert "cache-dependency-path: requirements-lite.txt" in block
            assert "pip install" in block and "requirements-lite.txt" in block
            assert "requirements.txt" not in block
            assert "--upgrade pip" not in block

        for job_name in heavy_jobs:
            block = job_blocks[job_name]
            assert "requirements.txt" in block
            assert "requirements-lite.txt" not in block


def test_raw_top_offers_persistence_flag_default_disabled(monkeypatch: Any) -> None:
    import importlib
    import src.config as config_mod

    monkeypatch.delenv("STORE_RAW_TOP_OFFERS", raising=False)
    reloaded = importlib.reload(config_mod)
    assert reloaded.STORE_RAW_TOP_OFFERS is False

    sample_offers = [{"price": 9999}]
    pkg = {
        "batch_started_at": datetime.datetime(2026, 4, 15, 12, 0, tzinfo=datetime.timezone.utc),
        "total_active_destinations": 1,
        "assigned_destinations": [
            {"id": 1, "name": "Dest1", "origin": "MEX", "destination": "MAD", "gl": "MX", "gl_pool": "MX"}
        ],
        "due_slots": [
            {
                "id": 301,
                "destination_id": 1,
                "destination_name": "Dest1",
                "origin": "MEX",
                "destination": "MAD",
                "gl": "MX",
                "gl_pool": "MX",
                "label": "D1-1",
                "outbound_date": "2026-10-01",
                "return_date": "2026-10-10",
                "google_flights_url": "https://www.google.com/travel/flights?q=d1_1",
            }
        ],
    }

    class _DummySession:
        def __init__(
            self,
            proxy_url: Optional[str] = None,
            warp_proxy_url: Optional[str] = None,
        ) -> None:
            self.proxy_url = proxy_url
            self._warp_proxy_url = warp_proxy_url

        def start(self) -> "_DummySession":
            return self

        def reset_for_new_destination(self) -> None:
            return None

        def close(self) -> None:
            return None

    def _run_with_flag(flag_value: bool) -> list[dict[str, Any]]:
        captured: list[dict[str, Any]] = []
        offer = _make_offer(9999.0, "MX")
        offer.raw_top_offers = list(sample_offers)

        def _fake_flush(*, ram_results: Any, batch_started_at: Any, failed_slot_ids: Any = None) -> dict[str, Any]:
            captured.extend(ram_results)
            return {
                "snapshots_inserted": len(ram_results),
                "slots_updated": len(ram_results),
                "failed_touched": len(failed_slot_ids or []),
                "skipped_stale": 0,
                "stale_slot_ids": [],
            }

        with (
            patch.object(config_mod, "STORE_RAW_TOP_OFFERS", flag_value),
            patch.object(runner_mod, "init_db"),
            patch.object(runner_mod, "close_db_connection"),
            patch.object(runner_mod, "fetch_shard_due_work_package", return_value=pkg),
            patch.object(runner_mod, "get_proxy_pool", return_value=[None]),
            patch.object(runner_mod, "PooledPatchrightSession", _DummySession),
            patch.object(runner_mod, "scrape_date_slot_multi_gl", return_value=offer),
            patch.object(runner_mod, "flush_shard_results_batch", side_effect=_fake_flush),
            patch.object(runner_mod, "evaluate_slot_alert_triggers", return_value=None),
            patch.object(runner_mod.time, "sleep"),
        ):
            run_sharded_dispatcher(max_slots=10, force_all=True, soft_budget_seconds=600)
        return captured

    res_disabled = _run_with_flag(False)
    assert len(res_disabled) == 1
    assert res_disabled[0]["raw_top_offers"] == []

    res_enabled = _run_with_flag(True)
    assert len(res_enabled) == 1
    assert res_enabled[0]["raw_top_offers"] == [{"price": 9999}]


def test_warp_bounce_back_enabled_when_starting_direct_with_configured_warp_url() -> None:
    warp_url = "socks5://127.0.0.1:40000"
    isolated = PooledPatchrightSession(proxy_url=None)
    assert isolated.can_recover_warp_from_direct() is False

    sess = PooledPatchrightSession(proxy_url=None, warp_proxy_url=warp_url)
    assert sess.can_recover_warp_from_direct() is True
    sess._warp_reconnect_attempts = 5
    sess._close_browser_and_context = MagicMock()
    sess._launch_browser_and_context = MagicMock()

    with patch.object(scraper_mod, "_refresh_warp_tunnel", return_value=True):
        assert sess.try_recover_warp_from_direct() is True
    assert sess.proxy_url == warp_url
    assert sess._warp_reconnect_attempts == 0


def test_diagnostic_collector_counts_empty_dom_and_empty_shell() -> None:
    collector = runner_mod._DiagnosticLogCollector(max_events=10)
    test_logger = logging.getLogger("flightpulse.diag_empty_dom_test")
    test_logger.setLevel(logging.INFO)
    test_logger.propagate = False
    test_logger.addHandler(collector)
    try:
        test_logger.warning("slot failed with empty_shell")
        test_logger.warning("slot failed with reason=empty_dom")
    finally:
        test_logger.removeHandler(collector)

    data = collector.to_dict()
    assert data["tag_counts"]["empty_shell"] == 2


def test_advance_window_default_is_329_and_db_has_no_hardcoded_330(monkeypatch: Any) -> None:
    import importlib
    import src.config as config_mod

    monkeypatch.delenv("GOOGLE_FLIGHTS_MAX_ADVANCE_DAYS", raising=False)
    reloaded = importlib.reload(config_mod)
    assert reloaded.GOOGLE_FLIGHTS_MAX_ADVANCE_DAYS == 329

    today = datetime.date.today()
    d_329 = (today + datetime.timedelta(days=329)).strftime("%Y-%m-%d")
    d_330 = (today + datetime.timedelta(days=330)).strftime("%Y-%m-%d")
    assert reloaded.get_flight_window_status(d_329)["status"] == "ACTIVE_WINDOW"
    assert reloaded.get_flight_window_status(d_330)["status"] == "FUTURE_RELEASE"

    db_text = (ROOT_DIR / "src" / "db.py").read_text(encoding="utf-8")
    assert "330 days" not in db_text
    assert "(%s * INTERVAL '1 day')" in db_text


def test_warp_refresh_retries_twice_on_persistent_same_bucket(caplog: Any) -> None:
    trace_seq = iter(
        [
            (True, "2a09:bac1:7680::1"),
            (True, "2a09:bac1:76a0::2"),
            (True, "2a09:bac1:76c0::3"),
            (True, "2a09:bac5:1234::9"),
        ]
    )
    mono = {"t": 0.0}

    def _fake_mono() -> float:
        mono["t"] += 0.5
        return mono["t"]

    caplog.clear()
    with (
        caplog.at_level(logging.INFO, logger="flightpulse.scraper"),
        patch.object(scraper_mod.shutil, "which", side_effect=lambda name: f"/usr/bin/{name}"),
        patch.object(scraper_mod, "_probe_warp_trace", side_effect=lambda timeout_s=4.0: next(trace_seq)),
        patch.object(scraper_mod.subprocess, "run", return_value=MagicMock(returncode=0)) as mock_subproc,
        patch.object(scraper_mod.time, "sleep"),
        patch.object(scraper_mod.time, "monotonic", side_effect=_fake_mono),
    ):
        ok = scraper_mod._refresh_warp_tunnel(timeout_s=25.0)

    assert ok is True
    assert mock_subproc.call_count == 6
    assert any(
        "[WARP_REFRESH]" in rec.message
        and "rotated=True" in rec.message
        and "bucket_changed=True" in rec.message
        for rec in caplog.records
    )


def test_try_refresh_warp_in_place_preserves_google_cookies_unless_disabled() -> None:
    warp_url = "socks5://127.0.0.1:40000"
    google_cookie = {"name": "NID", "value": "warm123", "domain": ".google.com", "path": "/"}
    bare_google_cookie = {"name": "AEC", "value": "aec456", "domain": "google.com", "path": "/"}
    other_cookie = {"name": "OTHER", "value": "xyz", "domain": ".example.com", "path": "/"}

    sess_keep = PooledPatchrightSession(proxy_url=warp_url, headless=True)
    old_ctx_keep = MagicMock()
    old_ctx_keep.cookies.return_value = [google_cookie, bare_google_cookie, other_cookie]
    new_ctx_keep = MagicMock()
    sess_keep._context = old_ctx_keep
    sess_keep._browser = MagicMock()

    def _launch_keep() -> None:
        sess_keep._context = new_ctx_keep

    setattr(sess_keep, "_launch_browser_and_context", _launch_keep)

    with patch.object(scraper_mod, "_refresh_warp_tunnel", return_value=True):
        assert sess_keep._try_refresh_warp_in_place(preserve_cookies=True) is True

    assert new_ctx_keep.add_cookies.call_args_list[0].args[0] == [google_cookie, bare_google_cookie]
    assert new_ctx_keep.add_cookies.call_args_list[1].args[0] == scraper_mod.GOOGLE_CONSENT_COOKIES

    sess_drop = PooledPatchrightSession(proxy_url=warp_url, headless=True)
    old_ctx_drop = MagicMock()
    old_ctx_drop.cookies.return_value = [google_cookie]
    new_ctx_drop = MagicMock()
    sess_drop._context = old_ctx_drop
    sess_drop._browser = MagicMock()

    def _launch_drop() -> None:
        sess_drop._context = new_ctx_drop

    setattr(sess_drop, "_launch_browser_and_context", _launch_drop)

    with patch.object(scraper_mod, "_refresh_warp_tunnel", return_value=True):
        assert sess_drop._try_refresh_warp_in_place(preserve_cookies=False) is True

    old_ctx_drop.cookies.assert_not_called()
    new_ctx_drop.add_cookies.assert_not_called()


def test_single_dest_rescue_recovers_after_cb_warp_bounce_back_from_zero_ok(caplog: Any) -> None:
    warp_url = "socks5://127.0.0.1:40000"

    class _RescueBounceSession:
        def __init__(self, proxy_url: Optional[str] = None, warp_proxy_url: Optional[str] = None) -> None:
            self.proxy_url = None
            self._warp_proxy_url = warp_proxy_url or warp_url
            self._bounce_attempts = 0

        def start(self) -> "_RescueBounceSession":
            return self

        def reset_for_new_destination(self) -> None:
            return None

        def close(self) -> None:
            return None

        def can_recover_warp_from_direct(self) -> bool:
            return self.proxy_url is None and self._warp_proxy_url is not None and self._bounce_attempts < 2

        def try_recover_warp_from_direct(self, timeout_s: float = 15.0, preserve_cookies: bool = True) -> bool:
            if not self.can_recover_warp_from_direct():
                return False
            self._bounce_attempts += 1
            self.proxy_url = self._warp_proxy_url
            return True

    dest_slots = [
        {
            "id": 100 + i,
            "destination_id": 1,
            "destination_name": "RescueDest",
            "origin": "MEX",
            "destination": "MAD",
            "gl": "MX",
            "gl_pool": "MX",
            "label": f"R1-{i}",
            "outbound_date": f"2026-10-0{i}",
            "return_date": f"2026-10-1{i}",
            "google_flights_url": f"https://www.google.com/travel/flights?q=r1_{i}",
        }
        for i in range(1, 6)
    ]
    pkg = {
        "batch_started_at": datetime.datetime(2026, 4, 15, 12, 0, tzinfo=datetime.timezone.utc),
        "total_active_destinations": 1,
        "assigned_destinations": [
            {"id": 1, "name": "RescueDest", "origin": "MEX", "destination": "MAD", "gl": "MX", "gl_pool": "MX"}
        ],
        "due_slots": dest_slots,
    }

    flushed: list[dict[str, Any]] = []

    def _fake_scrape_ok_on_warp(**kwargs: Any) -> Optional[SlotScrapeResult]:
        if kwargs.get("proxy_url") == warp_url:
            return _make_offer(12800.0, "MX")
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

    with (
        patch.object(runner_mod, "init_db"),
        patch.object(runner_mod, "close_db_connection"),
        patch.object(runner_mod, "fetch_shard_due_work_package", return_value=pkg),
        patch.object(runner_mod, "get_proxy_pool", return_value=[None]),
        patch.object(runner_mod, "PooledPatchrightSession", _RescueBounceSession),
        patch.object(runner_mod, "scrape_date_slot_multi_gl", side_effect=_fake_scrape_ok_on_warp),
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

    assert summary["scraped_ok"] == 5
    assert summary["failed"] == 0
    assert summary["circuit_skipped"] == 0
    assert len(flushed) == 1
    assert flushed[0]["ram_ids"] == [101, 102, 103, 104, 105]
    assert flushed[0]["failed_slot_ids"] == []

    dead_calls: list[str] = []
    caplog.clear()
    with (
        caplog.at_level(logging.WARNING, logger="flightpulse.runner"),
        patch.object(runner_mod, "init_db"),
        patch.object(runner_mod, "close_db_connection"),
        patch.object(runner_mod, "fetch_shard_due_work_package", return_value=pkg),
        patch.object(runner_mod, "get_proxy_pool", return_value=[None]),
        patch.object(runner_mod, "PooledPatchrightSession", _RescueBounceSession),
        patch.object(
            runner_mod,
            "scrape_date_slot_multi_gl",
            side_effect=lambda **kw: dead_calls.append(str(kw.get("url"))) and None,
        ),
        patch.object(runner_mod, "flush_shard_results_batch", side_effect=_fake_flush),
        patch.object(runner_mod, "evaluate_slot_alert_triggers", return_value=None),
        patch.object(runner_mod.time, "sleep"),
    ):
        dead_summary = run_sharded_dispatcher(
            max_slots=10,
            force_all=True,
            soft_budget_seconds=600,
            max_consecutive_dest_failures=3,
        )

    assert dead_summary["scraped_ok"] == 0
    assert dead_summary["failed"] == 3
    assert dead_summary["circuit_skipped"] == 2
    assert len(dead_calls) == 5
    assert any(
        "[WARM_RECOVERY] Aborting cold recovery pass after 2 consecutive failures" in rec.message
        for rec in caplog.records
    )


def test_multi_dest_last_dest_recovers_after_cb_warp_bounce_back_with_warm_session() -> None:
    warp_url = "socks5://127.0.0.1:40000"

    class _ScanBounceSession:
        def __init__(self, proxy_url: Optional[str] = None, warp_proxy_url: Optional[str] = None) -> None:
            self.proxy_url = proxy_url
            self._warp_proxy_url = warp_url
            self.bounce_attempts = 0

        def start(self) -> "_ScanBounceSession":
            return self

        def reset_for_new_destination(self) -> None:
            return None

        def close(self) -> None:
            return None

        def can_recover_warp_from_direct(self) -> bool:
            return self.proxy_url is None and self._warp_proxy_url is not None and self.bounce_attempts < 2

        def try_recover_warp_from_direct(self, timeout_s: float = 15.0, preserve_cookies: bool = True) -> bool:
            if not self.can_recover_warp_from_direct():
                return False
            self.bounce_attempts += 1
            self.proxy_url = self._warp_proxy_url
            return True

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
        for i in range(1, 3)
    ]
    dest2_slots = [
        {
            "id": 200 + i,
            "destination_id": 2,
            "destination_name": "Dest2",
            "origin": "MEX",
            "destination": "NRT",
            "gl": "MX",
            "gl_pool": "MX",
            "label": f"D2-{i}",
            "outbound_date": f"2026-11-0{i}",
            "return_date": f"2026-11-1{i}",
            "google_flights_url": f"https://www.google.com/travel/flights?q=d2_{i}",
        }
        for i in range(1, 6)
    ]
    pkg = {
        "batch_started_at": datetime.datetime(2026, 4, 15, 12, 0, tzinfo=datetime.timezone.utc),
        "total_active_destinations": 2,
        "assigned_destinations": [
            {"id": 1, "name": "Dest1", "origin": "MEX", "destination": "MAD", "gl": "MX", "gl_pool": "MX"},
            {"id": 2, "name": "Dest2", "origin": "MEX", "destination": "NRT", "gl": "MX", "gl_pool": "MX"},
        ],
        "due_slots": dest1_slots + dest2_slots,
    }

    flushed: list[dict[str, Any]] = []

    def _fake_scrape(**kwargs: Any) -> Optional[SlotScrapeResult]:
        url = str(kwargs.get("url"))
        sess = kwargs.get("pooled_session")
        proxy = kwargs.get("proxy_url")
        if "q=d1_" in url:
            return _make_offer(12000.0, "MX")
        if "q=d2_" in url:
            if sess is not None and sess.bounce_attempts == 0:
                sess.proxy_url = None
                return None
            if proxy == warp_url:
                return _make_offer(15000.0, "MX")
            return None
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

    with (
        patch.object(runner_mod, "init_db"),
        patch.object(runner_mod, "close_db_connection"),
        patch.object(runner_mod, "fetch_shard_due_work_package", return_value=pkg),
        patch.object(runner_mod, "get_proxy_pool", return_value=[warp_url, None]),
        patch.object(runner_mod, "PooledPatchrightSession", _ScanBounceSession),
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

    assert summary["scraped_ok"] == 7
    assert summary["failed"] == 0
    assert summary["circuit_skipped"] == 0
    assert len(flushed) == 1
    assert flushed[0]["ram_ids"] == [101, 102, 201, 202, 203, 204, 205]
    assert flushed[0]["failed_slot_ids"] == []


def test_format_failure_reason_prioritizes_diagnostic_fields_before_url() -> None:
    dummy = MagicMock()
    dummy._last_diag = {
        "final_url": "https://www.google.com/travel/flights/search?tfs=" + "A" * 160,
        "reason": "empty_dom",
        "via": "direct",
        "gl": "MX",
        "http": 200,
        "rpc": "none",
    }
    rendered = runner_mod._format_failure_reason(None, dummy)
    prefix = rendered[:100]
    for token in ("reason=empty_dom", "via=direct", "gl=MX", "http=200", "rpc=none"):
        assert token in prefix
    assert len(rendered) <= 240


def test_consolidate_diagnostics_preserves_control_events_under_error_flood(tmp_path: Path) -> None:
    from scripts.consolidate_diagnostics import consolidate_diagnostics

    events: list[dict[str, str]] = [
        {"level": "ERROR", "message": f"All 3 extraction layers failed for slot {idx}"}
        for idx in range(80)
    ]
    events.extend(
        [
            {"level": "INFO", "message": "[WARP_REFRESH] rotated=True bucket_changed=True"},
            {"level": "WARNING", "message": "[WARP_BOUNCE_BACK] restored WARP proxy"},
            {"level": "INFO", "message": "[CIRCUIT_BREAKER] tripped after 3 failures"},
        ]
    )
    diag_dir = tmp_path / "diag"
    diag_dir.mkdir()
    (diag_dir / "diag_scan_0.json").write_text(
        json.dumps(
            {
                "phase": "scan",
                "shard_index": 0,
                "elapsed_seconds": 5.0,
                "total_due": 1,
                "scraped_ok": 1,
                "failed": 0,
                "circuit_skipped": 0,
                "deferred": 0,
                "interrupted": False,
                "stop_reason": None,
                "unhandled_exception": None,
                "tier_telemetry": {"warp": 1},
                "failed_slots": [],
                "tag_counts": {"warnings": 1, "errors": 80},
                "events": events,
            }
        ),
        encoding="utf-8",
    )

    result = consolidate_diagnostics(
        diagnostics_dir=str(diag_dir),
        expected_scan_shards=1,
        expected_rescue_shards=0,
    )
    markdown = result["markdown"]
    assert "#### Eventos de control y red" in markdown
    assert "#### Errores de extraccion y otros" in markdown
    control_section = markdown.split("#### Eventos de control y red", 1)[1].split(
        "#### Errores de extraccion y otros", 1
    )[0]
    assert "[WARP_REFRESH]" in control_section
    assert "[WARP_BOUNCE_BACK]" in control_section
    assert "[CIRCUIT_BREAKER]" in control_section


def test_init_db_fast_path_skips_ddl_and_advisory_lock_when_version_matches() -> None:
    import src.db as db_mod

    executed: list[tuple[str, Any]] = []

    class _FakeCursor:
        def __enter__(self) -> "_FakeCursor":
            return self

        def __exit__(self, *_args: Any) -> bool:
            return False

        def execute(self, sql: str, params: Any = None) -> None:
            executed.append((str(sql), params))

        def fetchone(self) -> dict[str, str]:
            return {"value": db_mod.SCHEMA_VERSION}

    class _FakeConn:
        def __init__(self) -> None:
            self.committed = False
            self.rolled_back = False

        def __enter__(self) -> "_FakeConn":
            return self

        def __exit__(self, *_args: Any) -> bool:
            return False

        def cursor(self) -> _FakeCursor:
            return _FakeCursor()

        def commit(self) -> None:
            self.committed = True

        def rollback(self) -> None:
            self.rolled_back = True

    fake_conn = _FakeConn()
    prev_initialized = db_mod._db_initialized
    db_mod._db_initialized = False
    try:
        with patch.object(db_mod, "get_connection", return_value=fake_conn):
            db_mod.init_db()
        assert db_mod._db_initialized is True
    finally:
        db_mod._db_initialized = prev_initialized

    assert len(executed) == 1
    assert "schema_meta" in executed[0][0]
    assert "pg_advisory_xact_lock" not in executed[0][0]
    assert fake_conn.committed is False
    assert fake_conn.rolled_back is False


def test_init_db_runs_full_migration_when_meta_missing_or_forced() -> None:
    import src.db as db_mod

    def _run_case(*, fail_select: bool, force: bool, start_initialized: bool) -> tuple[list[tuple[str, Any]], int, int]:
        executed: list[tuple[str, Any]] = []
        state = {"commits": 0, "rollbacks": 0}

        class _FakeCursor:
            def __enter__(self) -> "_FakeCursor":
                return self

            def __exit__(self, *_args: Any) -> bool:
                return False

            def execute(self, sql: str, params: Any = None) -> None:
                text = str(sql)
                if fail_select and "SELECT value FROM schema_meta" in text:
                    raise RuntimeError('relation "schema_meta" does not exist')
                executed.append((text, params))

            def fetchone(self) -> dict[str, str]:
                return {"value": db_mod.SCHEMA_VERSION}

        class _FakeConn:
            def __enter__(self) -> "_FakeConn":
                return self

            def __exit__(self, *_args: Any) -> bool:
                return False

            def cursor(self) -> _FakeCursor:
                return _FakeCursor()

            def commit(self) -> None:
                state["commits"] += 1

            def rollback(self) -> None:
                state["rollbacks"] += 1

        prev_initialized = db_mod._db_initialized
        db_mod._db_initialized = start_initialized
        try:
            with patch.object(db_mod, "get_connection", return_value=_FakeConn()):
                db_mod.init_db(force=force)
            assert db_mod._db_initialized is True
        finally:
            db_mod._db_initialized = prev_initialized

        return executed, state["commits"], state["rollbacks"]

    executed_missing, commits_missing, rollbacks_missing = _run_case(
        fail_select=True,
        force=False,
        start_initialized=False,
    )
    sql_missing = "\n".join(s for s, _ in executed_missing)
    assert rollbacks_missing == 1
    assert commits_missing == 1
    assert "pg_advisory_xact_lock" in sql_missing
    assert db_mod.SCHEMA_SQL in sql_missing
    assert db_mod.MIGRATION_SQL in sql_missing
    upsert_params_missing = [p for s, p in executed_missing if "INSERT INTO schema_meta" in s]
    assert upsert_params_missing == [(db_mod.SCHEMA_VERSION,)]

    executed_forced, commits_forced, rollbacks_forced = _run_case(
        fail_select=False,
        force=True,
        start_initialized=True,
    )
    sql_forced = "\n".join(s for s, _ in executed_forced)
    assert rollbacks_forced == 0
    assert commits_forced == 1
    assert "SELECT value FROM schema_meta" not in sql_forced
    assert "pg_advisory_xact_lock" in sql_forced
    assert db_mod.SCHEMA_SQL in sql_forced
    assert db_mod.MIGRATION_SQL in sql_forced
    upsert_params_forced = [p for s, p in executed_forced if "INSERT INTO schema_meta" in s]
    assert upsert_params_forced == [(db_mod.SCHEMA_VERSION,)]


def test_runner_phase3_closes_db_before_telegram_dispatch() -> None:
    events: list[str] = []
    dest = {
        "id": 1,
        "name": "Madrid",
        "origin": "MEX",
        "destination": "MAD",
        "trip_type": "round-trip",
        "currency": "MXN",
        "gl": "MX",
        "gl_pool": "MX",
        "hl": "es",
        "target_price": 20000.0,
        "check_interval_minutes": 60,
        "filter_config": {},
        "is_active": True,
    }
    slot = {
        "id": 101,
        "destination_id": 1,
        "destination_name": "Madrid",
        "label": "S1",
        "outbound_date": "2026-07-01",
        "return_date": "2026-07-10",
        "google_flights_url": "https://www.google.com/travel/flights?test=1",
        "target_price": 20000.0,
        "currency": "MXN",
        "gl": "MX",
        "gl_pool": "MX",
        "hl": "es",
        "filter_config": {},
        "is_active": True,
        "window_info": {"days_until_outbound": 60, "window_status": "open"},
    }
    pkg = {
        "shard_index": 0,
        "total_shards": 1,
        "all_active_destinations": [dest],
        "assigned_destinations": [dest],
        "due_slots": [slot],
    }

    class _DummySession:
        def __init__(self, **_kwargs: Any) -> None:
            self._last_diag = {}

        def start(self) -> None:
            return None

        def close(self) -> None:
            return None

    def _fake_flush(*, ram_results: Any, batch_started_at: Any, failed_slot_ids: Any = None) -> dict[str, Any]:
        events.append("flush")
        return {
            "snapshots_inserted": len(ram_results),
            "slots_updated": len(ram_results),
            "failed_touched": len(failed_slot_ids or []),
            "skipped_stale": 0,
            "stale_slot_ids": [],
        }

    def _fake_close_db() -> None:
        events.append("close_db")

    def _fake_telegram(_msg: str) -> tuple[bool, str]:
        events.append("telegram")
        return True, "ok"

    def _fake_record_alerts(_batches: Any) -> None:
        events.append("record_alerts")

    with (
        patch.object(runner_mod, "init_db"),
        patch.object(runner_mod, "close_db_connection", side_effect=_fake_close_db),
        patch.object(runner_mod, "fetch_shard_due_work_package", return_value=pkg),
        patch.object(runner_mod, "get_proxy_pool", return_value=[None]),
        patch.object(runner_mod, "PooledPatchrightSession", _DummySession),
        patch.object(runner_mod, "scrape_date_slot_multi_gl", return_value=_make_offer(15000.0, "MX")),
        patch.object(runner_mod, "flush_shard_results_batch", side_effect=_fake_flush),
        patch.object(
            runner_mod,
            "evaluate_slot_alert_triggers",
            return_value={
                "date_slot_id": 101,
                "destination_id": 1,
                "label": "S1",
                "trigger_type": "TARGET_PRICE",
                "cheapest_price": 15000.0,
            },
        ),
        patch.object(runner_mod, "format_consolidated_destination_digest", return_value="<b>Alert</b>"),
        patch.object(runner_mod, "send_telegram_message", side_effect=_fake_telegram),
        patch.object(runner_mod, "record_alerts_batch", side_effect=_fake_record_alerts),
        patch.object(runner_mod, "_is_slot_future_release", return_value=False),
        patch.object(runner_mod.time, "sleep"),
    ):
        summary = run_sharded_dispatcher(max_slots=5, force_all=True, soft_budget_seconds=120)

    assert summary["scraped_ok"] == 1
    assert summary["alerts_sent"] == 1
    assert "flush" in events
    assert "close_db" in events
    assert "telegram" in events
    assert "record_alerts" in events
    flush_idx = events.index("flush")
    close_after_flush_idx = events.index("close_db", flush_idx + 1)
    telegram_idx = events.index("telegram")
    record_idx = events.index("record_alerts")
    assert flush_idx < close_after_flush_idx < telegram_idx < record_idx
    assert events[-1] == "close_db"


def test_zero_db_worker_mode_never_touches_neon_and_writes_results_json(tmp_path: Path) -> None:
    results_file = tmp_path / "results_scan_0.json"
    batch_dt = datetime.datetime(2026, 12, 30, 10, 0, 0, tzinfo=datetime.timezone.utc)
    dest = {
        "id": 1,
        "name": "Madrid",
        "origin": "MEX",
        "destination": "MAD",
        "trip_type": "round-trip",
        "currency": "MXN",
        "gl": "MX",
        "gl_pool": "MX",
        "hl": "es",
        "target_price": 18000.0,
        "check_interval_minutes": 60,
        "filter_config": {},
        "is_active": True,
    }
    slots = [
        {
            "id": 101,
            "destination_id": 1,
            "destination_name": "Madrid",
            "origin": "MEX",
            "destination_code": "MAD",
            "label": "Slot-OK",
            "outbound_date": "2027-05-01",
            "return_date": "2027-05-12",
            "google_flights_url": "https://www.google.com/travel/flights?q=ok",
            "target_price": 18000.0,
            "currency": "MXN",
            "gl": "MX",
            "gl_pool": "MX",
            "hl": "es",
            "filter_config": {},
            "historical_min_price": 17500.0,
            "last_alerted_at": datetime.datetime(2026, 12, 20, 8, 0, 0, tzinfo=datetime.timezone.utc),
            "last_alerted_price": 17500.0,
            "prev_effective_price": 17900.0,
            "last_atl_alerted_price": None,
        },
        {
            "id": 102,
            "destination_id": 1,
            "destination_name": "Madrid",
            "origin": "MEX",
            "destination_code": "MAD",
            "label": "Slot-Fail",
            "outbound_date": "2027-05-15",
            "return_date": "2027-05-25",
            "google_flights_url": "https://www.google.com/travel/flights?q=fail",
            "target_price": 18000.0,
            "currency": "MXN",
            "gl": "MX",
            "gl_pool": "MX",
            "hl": "es",
            "filter_config": {},
        },
    ]
    pkg = {
        "shard_index": 0,
        "total_shards": 2,
        "all_active_destinations": [dest],
        "assigned_destinations": [dest],
        "due_slots": slots,
    }

    class _ZeroDbSession:
        def __init__(self, **_kwargs: Any) -> None:
            self.proxy_url = None
            self._last_diag = {}

        def start(self) -> "_ZeroDbSession":
            return self

        def reset_for_new_destination(self) -> None:
            return None

        def close(self) -> None:
            return None

    def _forbidden(*_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError("Neon DB and Telegram calls are forbidden in Zero-DB worker mode")

    def _fake_scrape(**kwargs: Any) -> Optional[SlotScrapeResult]:
        if "q=ok" in str(kwargs.get("url")):
            return _make_offer(14200.0, "MX")
        return None

    with (
        patch.object(runner_mod, "init_db", side_effect=_forbidden),
        patch.object(runner_mod, "fetch_shard_due_work_package", side_effect=_forbidden),
        patch.object(runner_mod, "flush_shard_results_batch", side_effect=_forbidden),
        patch.object(runner_mod, "record_alerts_batch", side_effect=_forbidden),
        patch.object(runner_mod, "close_db_connection", side_effect=_forbidden),
        patch.object(runner_mod, "send_telegram_message", side_effect=_forbidden),
        patch.object(runner_mod, "get_proxy_pool", return_value=[None]),
        patch.object(runner_mod, "PooledPatchrightSession", _ZeroDbSession),
        patch.object(runner_mod, "scrape_date_slot_multi_gl", side_effect=_fake_scrape),
        patch.object(runner_mod.time, "sleep"),
    ):
        summary = run_sharded_dispatcher(
            max_slots=10,
            force_all=True,
            shard_index=0,
            total_shards=2,
            soft_budget_seconds=120,
            batch_started_at_override=batch_dt,
            work_package_override=pkg,
            results_out_path=str(results_file),
        )

    assert summary["scraped_ok"] == 1
    assert summary["failed"] == 1
    assert summary["alerts_sent"] == 0
    assert results_file.is_file()

    written = json.loads(results_file.read_text(encoding="utf-8"))
    assert written["schema_version"] == 1
    assert written["shard_index"] == 0
    assert written["batch_started_at"] == batch_dt.isoformat()
    assert len(written["ram_results"]) == 1
    assert written["ram_results"][0]["date_slot_id"] == 101
    assert written["ram_results"][0]["cheapest_tab_price"] == 14200.0
    assert written["ram_failed_slot_ids"] == [102]
    assert list(written["dest_meta_map"].keys()) == ["1"]
    assert list(written["slot_meta_by_id"].keys()) == ["101"]


def test_centralized_audit_flushes_results_audits_missing_closes_db_before_telegram(tmp_path: Path) -> None:
    plan_ts = "2026-12-30T12:00:00+00:00"
    expected_plan_dt = datetime.datetime(2026, 12, 30, 12, 0, 0, tzinfo=datetime.timezone.utc)
    manifest_path = tmp_path / "plan_manifest.json"
    missing_out_path = tmp_path / "missing_slots.json"
    results_dir = tmp_path / "results_scan"
    results_dir.mkdir()

    manifest_path.write_text(
        json.dumps(
            {
                "plan_started_at": plan_ts,
                "total_shards": 2,
                "total_due_slots": 3,
                "planned_slot_ids": [101, 201, 301],
                "force_all": True,
                "max_slots": 500,
            }
        ),
        encoding="utf-8",
    )

    offer_breach = _make_offer(13900.0, "MX").to_dict()
    offer_breach["winning_gl"] = "MX"
    offer_high = _make_offer(24500.0, "MX").to_dict()
    offer_high["winning_gl"] = "MX"

    (results_dir / "results_scan_0.json").write_text(
        json.dumps(
            {
                "schema_version": 1,
                "shard_index": 0,
                "batch_started_at": plan_ts,
                "ram_results": [
                    {
                        "date_slot_id": 101,
                        "destination_id": 1,
                        "scraped_at": "2026-12-30T12:03:00+00:00",
                        "cheapest_tab_price": 13900.0,
                        "best_tab_price": 14200.0,
                        "cheapest_airline": "TestAir",
                        "cheapest_stops": "1 escala",
                        "cheapest_duration": "10 h 00 min",
                        "cheapest_dep_arr": "08:00 - 18:00",
                        "origin_airport": "MEX",
                        "destination_airport": "MAD",
                        "best_airline": None,
                        "best_stops": None,
                        "best_duration": None,
                        "best_origin_airport": None,
                        "best_destination_airport": None,
                        "is_self_transfer": False,
                        "winning_gl": "MX",
                        "extraction_source": "patchright_dom",
                        "raw_top_offers": [],
                        "scrape_dict": offer_breach,
                    }
                ],
                "ram_failed_slot_ids": [],
                "dest_meta_map": {
                    "1": {
                        "id": 1,
                        "name": "Madrid",
                        "origin": "MEX",
                        "destination": "MAD",
                        "currency": "MXN",
                        "gl": "MX",
                        "gl_pool": ["MX"],
                        "target_price": 16000.0,
                        "filter_config": {},
                    }
                },
                "slot_meta_by_id": {
                    "101": {
                        "id": 101,
                        "destination_id": 1,
                        "destination_name": "Madrid",
                        "origin": "MEX",
                        "destination_code": "MAD",
                        "label": "Ago 01 - Ago 15",
                        "outbound_date": "2027-08-01",
                        "return_date": "2027-08-15",
                        "google_flights_url": "https://www.google.com/travel/flights?curr=MXN&gl=MX&hl=es",
                        "currency": "MXN",
                        "gl": "MX",
                        "target_price": 16000.0,
                        "historical_min_price": 17500.0,
                        "last_alerted_at": None,
                        "last_alerted_price": None,
                        "prev_effective_price": 17800.0,
                        "last_atl_alerted_price": None,
                    }
                },
            }
        ),
        encoding="utf-8",
    )

    (results_dir / "results_scan_1.json").write_text(
        json.dumps(
            {
                "schema_version": 1,
                "shard_index": 1,
                "batch_started_at": plan_ts,
                "ram_results": [
                    {
                        "date_slot_id": 201,
                        "destination_id": 2,
                        "scraped_at": "2026-12-30T12:04:00+00:00",
                        "cheapest_tab_price": 24500.0,
                        "best_tab_price": 24800.0,
                        "cheapest_airline": "TestAir",
                        "cheapest_stops": "1 escala",
                        "cheapest_duration": "14 h 00 min",
                        "cheapest_dep_arr": "09:00 - 23:00",
                        "origin_airport": "MEX",
                        "destination_airport": "NRT",
                        "best_airline": None,
                        "best_stops": None,
                        "best_duration": None,
                        "best_origin_airport": None,
                        "best_destination_airport": None,
                        "is_self_transfer": False,
                        "winning_gl": "MX",
                        "extraction_source": "patchright_dom",
                        "raw_top_offers": [],
                        "scrape_dict": offer_high,
                    }
                ],
                "ram_failed_slot_ids": [101, 301, 301],
                "dest_meta_map": {
                    "2": {
                        "id": 2,
                        "name": "Tokio",
                        "origin": "MEX",
                        "destination": "NRT",
                        "currency": "MXN",
                        "gl": "MX",
                        "gl_pool": ["MX"],
                        "target_price": 19000.0,
                        "filter_config": {},
                    }
                },
                "slot_meta_by_id": {
                    "201": {
                        "id": 201,
                        "destination_id": 2,
                        "destination_name": "Tokio",
                        "origin": "MEX",
                        "destination_code": "NRT",
                        "label": "Sep 01 - Sep 15",
                        "outbound_date": "2027-09-01",
                        "return_date": "2027-09-15",
                        "google_flights_url": "https://www.google.com/travel/flights?curr=MXN&gl=MX&hl=es",
                        "currency": "MXN",
                        "gl": "MX",
                        "target_price": 19000.0,
                        "historical_min_price": 23000.0,
                        "last_alerted_at": None,
                        "last_alerted_price": None,
                        "prev_effective_price": 24000.0,
                        "last_atl_alerted_price": None,
                    }
                },
            }
        ),
        encoding="utf-8",
    )

    events: list[str] = []
    flush_calls: list[dict[str, Any]] = []
    recorded_batches: list[Any] = []

    def _fake_init_db(*_args: Any, **_kwargs: Any) -> None:
        events.append("init_db")

    def _fake_flush(*, ram_results: Any, batch_started_at: Any, failed_slot_ids: Any = None) -> dict[str, Any]:
        events.append("flush")
        flush_calls.append(
            {
                "slot_ids": [int(r["date_slot_id"]) for r in ram_results],
                "batch_started_at": batch_started_at,
                "failed_slot_ids": list(failed_slot_ids or []),
            }
        )
        return {
            "snapshots_inserted": len(ram_results),
            "slots_updated": len(ram_results),
            "failed_touched": len(failed_slot_ids or []),
            "skipped_stale": 0,
            "stale_slot_ids": [],
        }

    def _fake_fetch_missing(planned_ids: Any, since_ts: Any) -> list[tuple[int, int]]:
        events.append("fetch_missing")
        assert list(planned_ids) == [101, 201, 301]
        assert since_ts == plan_ts
        return [(301, 2)]

    def _fake_fetch_rescue_pkg(**kwargs: Any) -> dict[str, Any]:
        events.append("fetch_rescue_pkg")
        assert kwargs.get("slot_ids") == [301]
        return {
            "shard_index": 0,
            "total_shards": 1,
            "all_active_destinations": [{"id": 2, "name": "Tokio", "origin": "MEX", "destination": "NRT"}],
            "assigned_destinations": [{"id": 2, "name": "Tokio", "origin": "MEX", "destination": "NRT"}],
            "due_slots": [
                {
                    "id": 301,
                    "destination_id": 2,
                    "destination_name": "Tokio",
                    "outbound_date": "2027-09-20",
                    "return_date": "2027-09-30",
                    "last_checked_at": datetime.datetime(2026, 12, 29, 10, 0, tzinfo=datetime.timezone.utc),
                }
            ],
        }

    def _fake_close_db() -> None:
        if "close_db" not in events:
            assert missing_out_path.is_file()
            saved_rescue = json.loads(missing_out_path.read_text(encoding="utf-8"))
            assert "rescue_work_packages" in saved_rescue
            events.append("rescue_packaged")
        events.append("close_db")

    def _fake_telegram(msg_html: str) -> tuple[bool, str]:
        events.append("telegram")
        assert "Madrid" in msg_html
        return True, "OK"

    def _fake_record_alerts(batches: Any) -> None:
        events.append("record_alerts")
        recorded_batches.extend(batches)

    with (
        patch.object(runner_mod, "init_db", side_effect=_fake_init_db),
        patch.object(runner_mod, "flush_shard_results_batch", side_effect=_fake_flush),
        patch.object(runner_mod, "fetch_missing_slots_since", side_effect=_fake_fetch_missing),
        patch.object(runner_mod, "fetch_shard_due_work_package", side_effect=_fake_fetch_rescue_pkg),
        patch.object(runner_mod, "close_db_connection", side_effect=_fake_close_db),
        patch.object(runner_mod, "send_telegram_message", side_effect=_fake_telegram),
        patch.object(runner_mod, "record_alerts_batch", side_effect=_fake_record_alerts),
        patch.object(runner_mod, "_is_slot_future_release", return_value=False),
    ):
        audit_res = runner_mod.audit_missing_slots(
            plan_manifest_path=str(manifest_path),
            missing_out=str(missing_out_path),
            results_dir=str(results_dir),
        )

    assert len(flush_calls) == 1
    assert flush_calls[0]["slot_ids"] == [101, 201]
    assert flush_calls[0]["failed_slot_ids"] == [301]
    assert flush_calls[0]["batch_started_at"] == expected_plan_dt

    assert audit_res["missing_count"] == 1
    assert audit_res["shards"] == {"0": [301]}
    missing_json = json.loads(missing_out_path.read_text(encoding="utf-8"))
    assert list(missing_json["rescue_work_packages"].keys()) == list(missing_json["shards"].keys())
    assert missing_json["rescue_work_packages"]["0"]["due_slots"][0]["id"] == 301

    assert len(recorded_batches) == 1
    assert recorded_batches[0]["destination_id"] == 1
    assert any("TARGET_BREACH" in s["trigger_type"] for s in recorded_batches[0]["triggered_slots"])

    first_close_idx = events.index("close_db")
    assert events.index("flush") < first_close_idx
    assert events.index("fetch_missing") < first_close_idx
    assert events.index("fetch_rescue_pkg") < first_close_idx
    assert events.index("rescue_packaged") < first_close_idx
    assert first_close_idx < events.index("telegram") < events.index("record_alerts")
    assert events[-1] == "close_db"


def test_plan_manifest_roundtrip_preserves_datetime_and_decimal_types(tmp_path: Path) -> None:
    from decimal import Decimal as Dec

    manifest_out = tmp_path / "plan_manifest.json"
    ts_checked = datetime.datetime(2026, 12, 29, 18, 30, 0, tzinfo=datetime.timezone.utc)
    ts_alerted = datetime.datetime(2026, 12, 25, 9, 15, 0, tzinfo=datetime.timezone.utc)
    ts_created = datetime.datetime(2026, 11, 1, 0, 0, 0, tzinfo=datetime.timezone.utc)
    ts_updated = datetime.datetime(2026, 12, 28, 6, 45, 0, tzinfo=datetime.timezone.utc)

    raw_pkg = {
        "shard_index": 0,
        "total_shards": 1,
        "all_active_destinations": [
            {
                "id": 1,
                "name": "Roma",
                "origin": "MEX",
                "destination": "FCO",
                "gl": "MX",
                "gl_pool": "MX,IT",
                "target_price": Dec("16500.75"),
                "active_slot_count": 1,
                "filter_config": {"max_stops": 1, "bags": [1]},
                "created_at": ts_created,
                "updated_at": ts_updated,
            }
        ],
        "assigned_destinations": [],
        "due_slots": [
            {
                "id": 501,
                "destination_id": 1,
                "destination_name": "Roma",
                "origin": "MEX",
                "destination_code": "FCO",
                "outbound_date": datetime.date(2027, 5, 10),
                "return_date": datetime.date(2027, 5, 24),
                "target_price": Dec("16500.75"),
                "historical_min_price": Dec("15999.25"),
                "filter_config": {"max_stops": 1, "bags": [1]},
                "last_checked_at": ts_checked,
                "last_alerted_at": ts_alerted,
                "created_at": ts_created,
                "updated_at": ts_updated,
            }
        ],
    }

    with (
        patch.object(runner_mod, "init_db"),
        patch.object(runner_mod, "close_db_connection"),
        patch.object(runner_mod, "fetch_shard_due_work_package", return_value=raw_pkg),
    ):
        plan = runner_mod.plan_dynamic_shards(
            max_slots=100,
            force_all=True,
            plan_manifest_out=str(manifest_out),
        )

    assert plan["total_shards"] == 1
    saved_manifest = json.loads(manifest_out.read_text(encoding="utf-8"))
    assert "0" in saved_manifest["shard_work_packages"]

    rehydrated = runner_mod._deserialize_work_package(saved_manifest["shard_work_packages"]["0"])
    dest_rehydrated = rehydrated["assigned_destinations"][0]
    slot_rehydrated = rehydrated["due_slots"][0]

    assert isinstance(dest_rehydrated["target_price"], float)
    assert dest_rehydrated["target_price"] == 16500.75
    assert dest_rehydrated["created_at"] == ts_created
    assert dest_rehydrated["updated_at"] == ts_updated
    assert dest_rehydrated["filter_config"] == {"max_stops": 1, "bags": [1]}

    assert slot_rehydrated["outbound_date"] == "2027-05-10"
    assert slot_rehydrated["return_date"] == "2027-05-24"
    assert isinstance(slot_rehydrated["historical_min_price"], float)
    assert slot_rehydrated["historical_min_price"] == 15999.25
    assert slot_rehydrated["last_checked_at"] == ts_checked
    assert slot_rehydrated["last_checked_at"].tzinfo == datetime.timezone.utc
    assert slot_rehydrated["last_alerted_at"] == ts_alerted
    assert slot_rehydrated["created_at"] == ts_created
    assert slot_rehydrated["updated_at"] == ts_updated


def test_send_telegram_message_urllib_fallback_when_requests_missing(monkeypatch: Any) -> None:
    import io
    import urllib.error
    import urllib.request
    import src.alerts as alerts_mod

    monkeypatch.setattr(alerts_mod, "requests", None)
    monkeypatch.setattr(alerts_mod, "TELEGRAM_BOT_TOKEN", "test-token")
    monkeypatch.setattr(alerts_mod, "TELEGRAM_CHAT_ID", "123456")

    captured_payloads: list[dict[str, Any]] = []

    class _FakeHttpResp:
        status = 200

        def getcode(self) -> int:
            return 200

        def read(self) -> bytes:
            return b'{"ok":true}'

        def close(self) -> None:
            return None

    def _urlopen_ok(req: Any, timeout: int = 15) -> _FakeHttpResp:
        assert timeout == 15
        captured_payloads.append(json.loads(req.data.decode("utf-8")))
        return _FakeHttpResp()

    with patch.object(urllib.request, "urlopen", side_effect=_urlopen_ok):
        ok, detail = alerts_mod.send_telegram_message("<b>Oferta Madrid</b>")

    assert ok is True
    assert detail == "OK"
    assert len(captured_payloads) == 1
    assert captured_payloads[0]["parse_mode"] == "HTML"
    assert captured_payloads[0]["text"] == "<b>Oferta Madrid</b>"

    captured_payloads.clear()
    call_idx = {"n": 0}

    def _urlopen_html_400_then_ok(req: Any, timeout: int = 15) -> _FakeHttpResp:
        assert timeout == 15
        captured_payloads.append(json.loads(req.data.decode("utf-8")))
        call_idx["n"] += 1
        if call_idx["n"] == 1:
            raise urllib.error.HTTPError(
                req.full_url,
                400,
                "Bad Request",
                None,
                io.BytesIO(b'{"ok":false,"description":"Bad Request: cant parse entities"}'),
            )
        return _FakeHttpResp()

    with patch.object(urllib.request, "urlopen", side_effect=_urlopen_html_400_then_ok):
        ok_fb, detail_fb = alerts_mod.send_telegram_message("<b>Oferta &amp; Meta</b>")

    assert ok_fb is True
    assert detail_fb == "OK (Plain-text fallback)"
    assert len(captured_payloads) == 2
    assert captured_payloads[0].get("parse_mode") == "HTML"
    assert "parse_mode" not in captured_payloads[1]
    assert captured_payloads[1]["text"] == "Oferta & Meta"


def test_workflow_zero_db_worker_shards_contract() -> None:
    wf_path = ROOT_DIR / ".github" / "workflows" / "flight_tracker.yml"
    raw_text = wf_path.read_text(encoding="utf-8")

    try:
        import yaml
    except ImportError:
        yaml = None

    assert "--work-package-file plan_manifest.json" in raw_text
    assert "--work-package-file missing_slots.json" in raw_text
    assert "--results-out" in raw_text
    assert "--results-dir results_scan" in raw_text
    assert "--results-dir results_rescue" in raw_text
    assert "results-scan-" in raw_text
    assert "results-rescue-" in raw_text

    if yaml is not None:
        wf = yaml.safe_load(raw_text)
        jobs = wf["jobs"]

        scan_steps = jobs["scan-flight-matrix"]["steps"]
        scan_runner_steps = [s for s in scan_steps if "python -m src.runner" in str(s.get("run", ""))]
        assert len(scan_runner_steps) == 1
        scan_env = scan_runner_steps[0].get("env") or {}
        assert "DATABASE_URL" not in scan_env
        assert "TELEGRAM_BOT_TOKEN" not in scan_env
        assert "TELEGRAM_CHAT_ID" not in scan_env
        assert "--work-package-file plan_manifest.json" in str(scan_runner_steps[0].get("run", ""))
        assert "--results-out" in str(scan_runner_steps[0].get("run", ""))
        assert any(
            s.get("uses") == "actions/upload-artifact@v4"
            and (s.get("with") or {}).get("name") == "results-scan-${{ matrix.shard }}"
            and str(s.get("if", "")).strip() == "always()"
            for s in scan_steps
        )

        rescue_steps = jobs["rescue-missing"]["steps"]
        rescue_runner_steps = [s for s in rescue_steps if "python -m src.runner" in str(s.get("run", ""))]
        assert len(rescue_runner_steps) == 1
        rescue_env = rescue_runner_steps[0].get("env") or {}
        assert "DATABASE_URL" not in rescue_env
        assert "TELEGRAM_BOT_TOKEN" not in rescue_env
        assert "TELEGRAM_CHAT_ID" not in rescue_env
        assert "--work-package-file missing_slots.json" in str(rescue_runner_steps[0].get("run", ""))
        assert "--results-out" in str(rescue_runner_steps[0].get("run", ""))
        assert any(
            s.get("uses") == "actions/upload-artifact@v4"
            and (s.get("with") or {}).get("name") == "results-rescue-${{ matrix.rescue_shard }}"
            and str(s.get("if", "")).strip() == "always()"
            for s in rescue_steps
        )

        audit_steps = jobs["audit-missing"]["steps"]
        assert any(
            s.get("uses") == "actions/download-artifact@v4"
            and (s.get("with") or {}).get("pattern") == "results-scan-*"
            for s in audit_steps
        )
        audit_runner_steps = [s for s in audit_steps if "--audit-missing" in str(s.get("run", ""))]
        assert len(audit_runner_steps) == 1
        audit_env = audit_runner_steps[0].get("env") or {}
        assert "DATABASE_URL" in audit_env
        assert "TELEGRAM_BOT_TOKEN" in audit_env
        assert "TELEGRAM_CHAT_ID" in audit_env
        assert "--results-dir results_scan" in str(audit_runner_steps[0].get("run", ""))

        verify_steps = jobs["verify-complete"]["steps"]
        assert any(
            s.get("uses") == "actions/download-artifact@v4"
            and (s.get("with") or {}).get("pattern") == "results-rescue-*"
            for s in verify_steps
        )
        verify_runner_steps = [s for s in verify_steps if "--audit-missing" in str(s.get("run", ""))]
        assert len(verify_runner_steps) == 1
        verify_env = verify_runner_steps[0].get("env") or {}
        assert "DATABASE_URL" in verify_env
        assert "TELEGRAM_BOT_TOKEN" in verify_env
        assert "TELEGRAM_CHAT_ID" in verify_env
        assert "--results-dir results_rescue" in str(verify_runner_steps[0].get("run", ""))








