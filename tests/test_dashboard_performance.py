"""
Comprehensive Functional, Regression, and Millisecond Performance Benchmark Suite
for FlightPulse Matrix v4.0 (`tests/test_dashboard_performance.py`).

Measures `elapsed_ms`, `sql_queries`, and `db_connects` across every action
available in the Streamlit dashboard and validates the scraper/parser fixes
and 20-proxy pool configuration.
"""

from __future__ import annotations

import base64
import datetime
import json
import os
import sys
import tempfile
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Optional

# Ensure project root is on sys.path when executed directly via `python tests/...`
ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from streamlit.testing.v1 import AppTest

from src.alerts import (
    evaluate_slot_alert_triggers,
    format_consolidated_destination_digest,
)
from src.config import (
    DEFAULT_CHECK_INTERVAL_MINUTES,
    DEFAULT_GL_POOL,
    DUE_GRACE_MINUTES,
    MAX_DESTINATIONS,
    MAX_SLOTS_PER_RUN,
    MAX_TOTAL_SLOTS,
    get_flight_window_status,
    get_proxy_account,
    get_proxy_pool,
    get_proxy_tier,
    interleave_proxies_by_account,
    parse_gl_pool,
    redact_account_for_log,
    redact_proxy_for_log,
    sanitize_log_text,
)
from src.ds1_parser import FlightOffer
from src.runner import (
    ProxyCircuitBreaker,
    assign_destinations_to_shard,
    compute_dynamic_shard_plan,
    run_sharded_dispatcher,
    write_shard_plan_github_output,
)
from src.scraper import (
    PooledPatchrightSession,
    SlotScrapeResult,
    consolidate_slot_offers,
    scrape_date_slot_multi_gl,
)
from src.db import (
    bulk_create_date_slots,
    clear_db_cache,
    close_db_connection,
    connection_stats,
    create_destination,
    delete_destination,
    estimate_destination_shard_weight,
    flush_shard_results_batch,
    get_connection,
    get_dashboard_summary,
    get_date_slot,
    get_recent_alert_logs,
    get_snapshots_for_destination,
    init_db,
    is_db_connected,
    list_date_slots,
    list_destinations,
    partition_destinations_into_shards,
    reset_connection_stats,
    set_destination_active,
    update_destination,
)
from src.ds1_parser import (
    _extract_token_currency,
    _parse_single_itinerary_entry,
    parse_flight_card_text,
    parse_price_number,
)
from src.tfs_builder import (
    FilterProfile,
    _parse_protobuf_fields,
    build_google_flights_url,
    decode_tfs_parameter,
    encode_tfs_protobuf,
    format_date_slot_label,
    generate_date_matrix,
    parse_bulk_date_lines,
    parse_pasted_urls,
)


@dataclass
class BenchmarkRow:
    """Single measured dashboard action benchmark result."""

    action: str
    elapsed_ms: float
    sql_queries: int
    db_connects: int
    status: str
    detail: str


RESULTS: list[BenchmarkRow] = []


def measure(action: str, fn: Callable[[], str]) -> Any:
    """Execute `fn`, capturing wall-clock milliseconds, SQL queries, and TCP connects."""
    before = connection_stats()
    t0 = time.perf_counter()
    detail = fn()
    elapsed_ms = (time.perf_counter() - t0) * 1000.0
    after = connection_stats()
    sql_queries = after["total_queries"] - before["total_queries"]
    db_connects = after["total_connects"] - before["total_connects"]
    RESULTS.append(
        BenchmarkRow(
            action=action,
            elapsed_ms=elapsed_ms,
            sql_queries=sql_queries,
            db_connects=db_connects,
            status="PASS",
            detail=detail,
        )
    )
    return detail


def bench_1_db_connection_reuse() -> None:
    """Verify persistent thread-local connection reuse vs. cold TCP+TLS connect."""
    reset_connection_stats()

    def _cold_ping() -> str:
        with get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT 1;")
                cur.fetchone()
        return "Cold TCP+TLS handshake + SELECT 1"

    def _warm_ping() -> str:
        with get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT 1;")
                cur.fetchone()
        return "Warm pooled socket SELECT 1"

    measure("01a. db_connection_reuse (cold)", _cold_ping)
    measure("01b. db_connection_reuse (warm)", _warm_ping)
    warm_row = RESULTS[-1]
    assert warm_row.db_connects == 0, f"Expected 0 new connects on warm query, got {warm_row.db_connects}"


def bench_2_dashboard_summary_kpi() -> None:
    """Verify single-CTE cold summary (1 query) and cached summary (0 queries)."""
    init_db()
    clear_db_cache()

    def _cold_summary() -> str:
        summary = get_dashboard_summary()
        return f"dests={summary['active_destinations']}, slots={summary['active_date_slots']}"

    def _cached_summary() -> str:
        summary = get_dashboard_summary()
        return f"cached dests={summary['active_destinations']}, best_deal={bool(summary['best_deal'])}"

    measure("02a. dashboard_summary_kpi (cold CTE)", _cold_summary)
    cold_row = RESULTS[-1]
    assert cold_row.sql_queries == 1, f"Expected 1 CTE query on cold summary, got {cold_row.sql_queries}"

    measure("02b. dashboard_summary_kpi (cached)", _cached_summary)
    cached_row = RESULTS[-1]
    assert cached_row.sql_queries == 0, f"Expected 0 SQL queries on cached summary, got {cached_row.sql_queries}"


def bench_3_tab1_switch_destination() -> None:
    """Verify switching destinations in Tab 1 executes 0 extra SQL queries after initial load."""
    clear_db_cache()

    def _initial_load() -> str:
        dests = list_destinations(active_only=False)
        slots = list_date_slots(destination_id=None, active_only=False)
        return f"loaded {len(dests)} dests, {len(slots)} slots"

    def _switch_destinations() -> str:
        dests = list_destinations(active_only=False)
        total_rows = 0
        for d in dests:
            s_list = list_date_slots(destination_id=int(d["id"]), active_only=False)
            total_rows += len(s_list)
        all_slots = list_date_slots(destination_id=None, active_only=False)
        return f"switched {len(dests)} dests + global ({len(all_slots)} slots, {total_rows} filtered)"

    measure("03a. tab1_initial_load (cold)", _initial_load)
    measure("03b. tab1_switch_destination (all)", _switch_destinations)
    switch_row = RESULTS[-1]
    assert switch_row.sql_queries == 0, f"Expected 0 SQL queries switching destinations, got {switch_row.sql_queries}"


def bench_4_tab1_chart_modes_and_lookback() -> None:
    """Verify Tab 1 evolution snapshot queries across lookback windows and chart modes."""
    dests = list_destinations(active_only=False)
    target_id = int(dests[0]["id"]) if dests else 1

    def _cold_charts() -> str:
        snaps_30 = get_snapshots_for_destination(target_id, days=30)
        snaps_90 = get_snapshots_for_destination(target_id, days=90)
        return f"30d={len(snaps_30)} snaps, 90d={len(snaps_90)} snaps"

    def _cached_charts() -> str:
        snaps_30 = get_snapshots_for_destination(target_id, days=30)
        snaps_90 = get_snapshots_for_destination(target_id, days=90)
        return f"cached 30d={len(snaps_30)}, 90d={len(snaps_90)}"

    measure("04a. tab1_chart_lookback (cold)", _cold_charts)
    measure("04b. tab1_chart_lookback (cached)", _cached_charts)
    assert RESULTS[-1].sql_queries == 0, "Expected 0 SQL queries on cached chart lookback"


def bench_5_tab2_crud_duplicate_and_delete() -> None:
    """Exercise full destination CRUD: create, duplicate block, bulk slots, update+URL sync, toggle, delete."""
    unique_name = f"__PerfTest_Dest_{int(time.time() * 1000)}"
    created_id: Optional[int] = None

    try:
        def _crud_lifecycle() -> str:
            nonlocal created_id
            created_id = create_destination(
                name=unique_name,
                origin="MEX, NLU",
                destination="MAD, BCN",
                target_price=15000.0,
                trip_type="round-trip",
                currency="MXN",
                filter_config=FilterProfile(max_stops=1).to_dict(),
                is_active=False,
            )

            # Verify duplicate name blocking (case-insensitive + whitespace)
            dup_blocked = False
            try:
                create_destination(
                    name=f"  {unique_name.lower()}  ",
                    origin="MEX",
                    destination="MAD",
                    target_price=14000.0,
                    is_active=False,
                )
            except ValueError:
                dup_blocked = True
            assert dup_blocked, "Duplicate destination creation must raise ValueError"

            # Bulk-insert 4 date slots + verify duplicate slot skipping
            today = datetime.date.today()
            sample_slots = []
            for wk in range(4):
                out_d = (today + datetime.timedelta(days=30 + wk * 7)).strftime("%Y-%m-%d")
                ret_d = (today + datetime.timedelta(days=40 + wk * 7)).strftime("%Y-%m-%d")
                sample_slots.append(
                    {
                        "label": format_date_slot_label(out_d, ret_d),
                        "outbound_date": out_d,
                        "return_date": ret_d,
                        "google_flights_url": build_google_flights_url("MEX,NLU", "MAD,BCN", out_d, ret_d),
                    }
                )
            inserted = bulk_create_date_slots(created_id, sample_slots, replace_existing=False)
            assert len(inserted) == 4, f"Expected 4 inserted slots, got {len(inserted)}"

            dup_inserted = bulk_create_date_slots(created_id, sample_slots[:2], replace_existing=False)
            assert len(dup_inserted) == 0, f"Expected 0 duplicate slots inserted, got {len(dup_inserted)}"

            # Update destination & batch-regenerate child slot URLs
            update_destination(
                destination_id=created_id,
                name=f"{unique_name}_Updated",
                origin="MEX,NLU",
                destination="MAD",
                target_price=14500.0,
                trip_type="round-trip",
                currency="MXN",
                filter_config=FilterProfile(max_stops=0).to_dict(),
                is_active=False,
            )
            updated_slots = list_date_slots(destination_id=created_id, active_only=False)
            assert all("tfs=CBwQAh" in str(s["google_flights_url"]) for s in updated_slots)

            set_destination_active(created_id, False)
            delete_destination(created_id)
            created_id = None
            return "create+dup_block+4_slots_batch+update_batch+delete OK"

        measure("05. tab2_crud_dup_batch_delete", _crud_lifecycle)
    finally:
        if created_id is not None:
            delete_destination(created_id)


def bench_6_tab2_calendar_staging_and_shift() -> None:
    """Benchmark Tab 2 calendar staging, +7 días stepping, +4 semanas, and duplicate prevention."""
    def _calendar_staging() -> str:
        today = datetime.date.today()
        base_out = today + datetime.timedelta(days=21)
        base_ret = base_out + datetime.timedelta(days=9)
        profile = FilterProfile()
        staged: list[dict[str, Any]] = []
        seen_pairs: set[tuple[str, Optional[str]]] = set()

        def _stage(o_dt: datetime.date, r_dt: Optional[datetime.date]) -> bool:
            o_str = o_dt.strftime("%Y-%m-%d")
            r_str = r_dt.strftime("%Y-%m-%d") if r_dt else None
            if (o_str, r_str) in seen_pairs:
                return False
            seen_pairs.add((o_str, r_str))
            staged.append(
                {
                    "label": format_date_slot_label(o_str, r_str),
                    "outbound_date": o_str,
                    "return_date": r_str,
                    "google_flights_url": build_google_flights_url("MEX,NLU", "KEF,RKV", o_str, r_str, "round-trip", profile),
                    "window_info": get_flight_window_status(o_str, r_str),
                }
            )
            return True

        assert _stage(base_out, base_ret)
        assert not _stage(base_out, base_ret), "Duplicate staging must be blocked"

        # Simulate +7 días from last staged
        last_out = datetime.date.fromisoformat(staged[-1]["outbound_date"])
        last_ret = datetime.date.fromisoformat(staged[-1]["return_date"])
        assert _stage(last_out + datetime.timedelta(days=7), last_ret + datetime.timedelta(days=7))

        # Simulate +4 semanas
        cursor_out = datetime.date.fromisoformat(staged[-1]["outbound_date"]) + datetime.timedelta(days=7)
        cursor_ret = datetime.date.fromisoformat(staged[-1]["return_date"]) + datetime.timedelta(days=7)
        for _ in range(4):
            assert _stage(cursor_out, cursor_ret)
            cursor_out += datetime.timedelta(days=7)
            cursor_ret += datetime.timedelta(days=7)

        assert len(staged) == 6
        return f"staged {len(staged)} unique weekly slots"

    measure("06. tab2_calendar_staging_+7d_+4w", _calendar_staging)


def bench_7_tab2_auto_matrix_generator() -> None:
    """Benchmark Tab 2 Option A automatic 10-date matrix generator."""
    def _auto_gen() -> str:
        today = datetime.date.today()
        slots = generate_date_matrix(
            start_date=today + datetime.timedelta(days=14),
            end_date=today + datetime.timedelta(days=74),
            stay_days_list=[7, 8, 9, 10],
            weekdays_only=[3, 4, 5],
            max_slots=10,
            origin="MEX,NLU",
            destination="KEF,RKV,AEY,EGS",
            trip_type="round-trip",
        )
        assert len(slots) == 10, f"Expected 10 generated slots, got {len(slots)}"
        assert all("tfs=CBwQAh" in s["google_flights_url"] for s in slots)
        return f"generated {len(slots)} N:M slots"

    measure("07. tab2_auto_matrix_generator", _auto_gen)


def bench_8_tab2_paste_urls_decoder() -> None:
    """Benchmark Tab 2 Option C N:M URL paste parser & Protobuf decoder."""
    def _paste_decode() -> str:
        urls = "\n".join(
            [
                build_google_flights_url("MEX,NLU", "KEF,RKV", "2027-07-23", "2027-08-08"),
                f"[Flight 2]({build_google_flights_url('MEX,NLU', 'LIM,CUZ', '2027-08-06', '2027-08-22')})",
            ]
        )
        parsed = parse_pasted_urls(urls, max_slots=10)
        assert len(parsed) == 2
        assert parsed[0]["outbound_date"] == "2027-07-23" and parsed[0]["return_date"] == "2027-08-08"
        assert parsed[1]["outbound_date"] == "2027-08-06" and parsed[1]["return_date"] == "2027-08-22"
        return f"decoded {len(parsed)} URLs cleanly"

    measure("08. tab2_paste_urls_decoder", _paste_decode)


def bench_9_tab3_scanner_scopes_and_logs() -> None:
    """Benchmark Tab 3 data dependencies: slot picker list, alert_logs, and isolated proxy pool checks."""
    clear_db_cache()

    def _tab3_load() -> str:
        import src.config as _cfg

        slots = list_date_slots(active_only=False)
        logs = get_recent_alert_logs(limit=40)

        saved_env = os.environ.get("PROXY_LIST")
        saved_raw = _cfg.RAW_PROXY_LIST
        try:
            os.environ["PROXY_LIST"] = ""
            _cfg.RAW_PROXY_LIST = ""
            ci_pool = get_proxy_pool(verify_tunnel=False)
            assert None in ci_pool, "Direct channel (None) must be present with empty PROXY_LIST"
            ci_tier3 = [p for p in ci_pool if get_proxy_tier(p) == "tier3_proxy"]
            assert ci_tier3 == [], f"Expected no Tier 3 HTTP proxies with empty PROXY_LIST, got {ci_tier3}"

            synthetic = [
                "http://acctA:secretA@10.0.0.1:8001",
                "http://acctA:secretA@10.0.0.2:8002",
                "http://acctB:secretB@10.0.1.1:8001",
                "http://acctB:secretB@10.0.1.2:8002",
            ]
            os.environ["PROXY_LIST"] = ",".join(synthetic)
            _cfg.RAW_PROXY_LIST = ""
            syn_pool = get_proxy_pool(verify_tunnel=False, random_offset=False)
            tier3 = [p for p in syn_pool if get_proxy_tier(p) == "tier3_proxy"]
            assert len(tier3) == 4, f"Expected 4 synthetic Tier 3 proxies, got {len(tier3)}"
            assert [get_proxy_account(p) for p in tier3] in (
                ["acctA", "acctB", "acctA", "acctB"],
                ["acctB", "acctA", "acctB", "acctA"],
            )
            for p in tier3:
                redacted = redact_proxy_for_log(p)
                assert "secretA" not in redacted and "secretB" not in redacted
                assert "acctA" not in redacted and "acctB" not in redacted
                assert "10.0." not in redacted
        finally:
            if saved_env is None:
                os.environ.pop("PROXY_LIST", None)
            else:
                os.environ["PROXY_LIST"] = saved_env
            _cfg.RAW_PROXY_LIST = saved_raw

        return f"slots={len(slots)}, logs={len(logs)}, ci_tier3=0, synthetic_tier3=4"

    measure("09. tab3_scopes_logs_isolated_proxies", _tab3_load)


def bench_10_scraper_parser_and_db_integrity() -> None:
    """Verify Protobuf Field 2/19 fix, promo/year/metadata rejection, and 0 corrupted DB rows."""
    def _regressions() -> str:
        # 1. Verify Field 2 = 2 and Field 19 = trip_enum on both RT & OW
        tfs_rt = encode_tfs_protobuf("MEX,NLU", "KEF,RKV", "2027-07-23", "2027-08-08", "round-trip")
        tfs_ow = encode_tfs_protobuf("MEX", "NRT", "2027-07-23", None, "one-way")
        assert tfs_rt.startswith("CBwQAh"), f"Expected CBwQAh prefix on RT, got {tfs_rt[:8]}"
        assert tfs_ow.startswith("CBwQAh"), f"Expected CBwQAh prefix on OW, got {tfs_ow[:8]}"

        fields_rt = dict((f[0], f[2]) for f in _parse_protobuf_fields(base64.urlsafe_b64decode(tfs_rt + "==")))
        fields_ow = dict((f[0], f[2]) for f in _parse_protobuf_fields(base64.urlsafe_b64decode(tfs_ow + "==")))
        assert fields_rt[2] == 2 and fields_rt[19] == 1
        assert fields_ow[2] == 2 and fields_ow[19] == 2
        assert decode_tfs_parameter(tfs_rt)["trip_type"] == "round-trip"
        assert decode_tfs_parameter(tfs_ow)["trip_type"] == "one-way"

        # 2. Reject landing-page promo card ("1.839 MXN Viva") and bare years ("2027")
        promo_card = "Ciudad de México\nMonterrey\n28 ene-4 feb\nDirecto\ndesde 1.839\xa0MXN"
        assert parse_flight_card_text("", promo_card) is None, "Landing-page promo card must be rejected"
        assert parse_price_number("Salida en 2027") is None, "Bare year 2027 must not parse as price"
        assert parse_price_number("Desde 2027") is None, "Bare 'Desde 2027' must not parse as price"
        assert parse_price_number("33.703\xa0MXN") == 33703.0

        # 3. Real Google Flights DOM card must still parse cleanly
        real_card = (
            "8:40\n\xa0–\xa0\n6:30+1\nDelta, Air France\n15\xa0h 50\xa0min\nMEX–KEF\n"
            "2 escalas\nATL, BOS\n714 kg CO2e\n33.703\xa0MXN\nida y vuelta"
        )
        parsed_real = parse_flight_card_text("", real_card)
        assert parsed_real is not None and parsed_real.price == 33703.0
        assert parsed_real.origin_airport == "MEX" and parsed_real.destination_airport == "KEF"
        assert "15" in parsed_real.duration

        # 4. Reject ds:1 airport metadata nodes lacking legs/duration/valid airline
        fake_meta_node = [["Aeropuerto Internacional Felipe Ángeles, MX", ["Aeropuerto"]], [None, 985]]
        assert _parse_single_itinerary_entry(fake_meta_node) is None

        # 5. Reject currency mismatch (e.g. $307 USD when tracking MXN)
        usd_card = (
            "8:40\n\xa0–\xa0\n6:30+1\nAvianca\n6\xa0h 55\xa0min\nMEX–SJO\n"
            "1 escala\nSAL\n500 kg CO2e\n307\xa0USD\nida y vuelta"
        )
        assert parse_flight_card_text("", usd_card, expected_currency="MXN") is None, "USD card must be rejected for MXN slot"
        usd_token = base64.b64encode(b"\x08\x01\x1a\x03USD").decode("ascii")
        mxn_token = base64.b64encode(b"\x08\x01\x1a\x03MXN").decode("ascii")
        mock_leg = [None, None, None, "MEX", None, "2027-09-03", "SJO", None, None, 415]
        mock_usd_entry = [
            ["AV", ["Avianca"], [mock_leg], None, None, None, None, None, None, 415],
            [[None, 307], usd_token],
        ]
        mock_mxn_entry = [
            ["AV", ["Avianca"], [mock_leg], None, None, None, None, None, None, 415],
            [[None, 5673], mxn_token],
        ]
        assert _extract_token_currency(mock_usd_entry) == "USD"
        assert _parse_single_itinerary_entry(mock_usd_entry, expected_currency="MXN") is None
        parsed_mxn = _parse_single_itinerary_entry(mock_mxn_entry, expected_currency="MXN")
        assert parsed_mxn is not None and parsed_mxn.price == 5673.0

        # 6. Verify 50x10 capacity expansion defaults & hourly cadence
        assert MAX_DESTINATIONS == 50, f"Expected MAX_DESTINATIONS=50, got {MAX_DESTINATIONS}"
        assert MAX_TOTAL_SLOTS == 500, f"Expected MAX_TOTAL_SLOTS=500, got {MAX_TOTAL_SLOTS}"
        assert MAX_SLOTS_PER_RUN == 500, f"Expected MAX_SLOTS_PER_RUN=500, got {MAX_SLOTS_PER_RUN}"
        assert DEFAULT_CHECK_INTERVAL_MINUTES == 60, f"Expected 60m interval, got {DEFAULT_CHECK_INTERVAL_MINUTES}"
        assert DUE_GRACE_MINUTES == 5, f"Expected DUE_GRACE_MINUTES=5, got {DUE_GRACE_MINUTES}"
        assert DEFAULT_GL_POOL == ("MX", "IT", "DE")

        # 7. Verify DB contains 0 corrupted 1839 or 307 rows
        with get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT COUNT(*) AS c FROM price_snapshots WHERE cheapest_tab_price = 1839 AND cheapest_airline = 'Viva';"
                )
                assert cur.fetchone()["c"] == 0, "Corrupted 1839 price_snapshots still present"
                cur.execute("SELECT COUNT(*) AS c FROM alert_logs WHERE cheapest_price = 1839;")
                assert cur.fetchone()["c"] == 0, "Corrupted 1839 alert_logs still present"
                cur.execute(
                    "SELECT COUNT(*) AS c FROM date_slots WHERE latest_cheapest_price = 1839 OR all_time_low_price = 1839;"
                )
                assert cur.fetchone()["c"] == 0, "Corrupted 1839 date_slots still present"
                cur.execute(
                    "SELECT COUNT(*) AS c FROM price_snapshots WHERE cheapest_tab_price = 307 OR best_tab_price = 307;"
                )
                assert cur.fetchone()["c"] == 0, "Corrupted 307 price_snapshots still present"
                cur.execute("SELECT COUNT(*) AS c FROM alert_logs WHERE cheapest_price = 307 OR best_price = 307;")
                assert cur.fetchone()["c"] == 0, "Corrupted 307 alert_logs still present"
                cur.execute(
                    "SELECT COUNT(*) AS c FROM date_slots WHERE latest_cheapest_price = 307 OR all_time_low_price = 307;"
                )
                assert cur.fetchone()["c"] == 0, "Corrupted 307 date_slots still present"

        return "tfs_fields + currency_guard + 20x10_limits + 0 corrupted DB rows OK"

    measure("10. scraper_parser_db_integrity", _regressions)


def bench_11_full_streamlit_apptest() -> None:
    """End-to-end Streamlit AppTest: initial load + Tab 1/Tab 2/Tab 3 interactions."""
    clear_db_cache()
    os.environ["PROXY_LIST"] = os.getenv("PROXY_LIST", "")

    at = AppTest.from_file(str(ROOT_DIR / "app.py"), default_timeout=20)
    at.session_state["authenticated"] = True

    def _app_initial_render() -> str:
        at.run()
        assert not at.exception, f"Initial render exceptions: {[e.value for e in at.exception]}"
        assert not at.error, f"Initial render errors: {[e.value for e in at.error]}"
        assert len(at.tabs) >= 3
        return f"tabs={[t.label for t in at.tabs[:3]]}"

    def _app_tab1_interaction() -> str:
        sel = at.selectbox(key="tab1_dest_select")
        if len(sel.options) > 1:
            sel.select_index(1).run()
        at.radio(key="tab1_chart_mode").set_value(
            "Inspección Dual-Tab (Más Baratos vs. Mejores para una fecha)"
        ).run()
        assert not at.exception, f"Tab 1 exceptions: {[e.value for e in at.exception]}"
        return "Tab 1 dest switch + chart mode switch OK"

    def _app_tab2_interaction() -> str:
        at.text_input(key="dest_name_new").set_value("  Islandia  ")
        create_btn = [b for b in at.button if b.label == "Crear destino"][0]
        create_btn.click().run()
        assert any("Ya existe un destino llamado" in e.value for e in at.error), "Expected duplicate error in UI"
        assert not at.exception, f"Tab 2 exceptions: {[e.value for e in at.exception]}"
        return "Tab 2 duplicate block verified"

    def _app_tab3_interaction() -> str:
        at.radio(key="tab3_scan_scope").set_value("Ejecutar Lote de Cola Vencida (Due Queue Batch)").run()
        assert not at.exception, f"Tab 3 exceptions: {[e.value for e in at.exception]}"
        return "Tab 3 scanner scope switch OK"

    measure("11a. apptest_initial_render", _app_initial_render)
    measure("11b. apptest_tab1_interactions", _app_tab1_interaction)
    measure("11c. apptest_tab2_duplicate_guard", _app_tab2_interaction)
    measure("11d. apptest_tab3_scope_switch", _app_tab3_interaction)


def bench_12_proxy_rotation_and_circuit_breaker() -> None:
    """Verify Tier-1/2/3 ordering, interleaved rotation, random offset, and 402/407 circuit breaker."""
    def _proxy_tests() -> str:
        import random as _rnd

        sample = [
            "http://acctA:pw@1.1.1.1:8001",
            "http://acctA:pw@1.1.1.2:8002",
            "http://acctB:pw@2.2.2.1:8001",
            "http://acctB:pw@2.2.2.2:8002",
        ]
        interleaved = interleave_proxies_by_account(sample, random_offset=False)
        assert [get_proxy_account(p) for p in interleaved] == ["acctA", "acctB", "acctA", "acctB"]

        starts = {
            interleave_proxies_by_account(sample, random_offset=True, rng=_rnd.Random(s))[0]
            for s in range(20)
        }
        assert len(starts) > 1, "Expected random initial offset to rotate starting proxy across runs"

        assert get_proxy_tier("socks5://127.0.0.1:40000") == "tier1_warp"
        assert get_proxy_tier(None) == "tier2_direct"
        assert get_proxy_tier(sample[0]) == "tier3_proxy"

        # Circuit breaker: HTTP 402/407 immediately marks entire account exhausted
        breaker = ProxyCircuitBreaker(max_consecutive_failures=3)
        tripped_407 = breaker.record_failure(sample[0], "Tunnel rejected (HTTP 407 Proxy Auth Required)")
        assert tripped_407 is True
        assert "acctA" in breaker.exhausted_accounts
        assert breaker.is_available(sample[1]) is False, "All ports of acctA must be skipped"
        assert breaker.is_available(sample[2]) is True, "acctB must remain available"
        assert breaker.is_available(None) is True, "Direct fallback must remain available"

        # HTTP 402 on acctC
        acct_c = "http://acctC:pw@3.3.3.1:8001"
        assert breaker.record_failure(acct_c, "HTTP 402 Payment Required") is True
        assert "acctC" in breaker.exhausted_accounts

        # 3 consecutive tunnel failures trip acctB; success resets counter
        assert breaker.record_failure(sample[2], "ERR_TUNNEL_CONNECTION_FAILED") is False
        assert breaker.record_failure(sample[2], "ERR_TUNNEL_CONNECTION_FAILED") is False
        breaker.record_success(sample[2])
        assert breaker.is_available(sample[3]) is True
        assert breaker.record_failure(sample[2], "ERR_TUNNEL_CONNECTION_FAILED") is False
        assert breaker.record_failure(sample[2], "ERR_TUNNEL_CONNECTION_FAILED") is False
        assert breaker.record_failure(sample[3], "ERR_TUNNEL_CONNECTION_FAILED") is True
        assert "acctB" in breaker.exhausted_accounts
        assert breaker.filter_available([None, *sample]) == [None]

        return "interleave + random_offset + 402/407 + 3x_tunnel circuit breaker OK"

    measure("12. unit_proxy_rotation_breaker", _proxy_tests)


def bench_13_alert_triggers_meta_and_low() -> None:
    """Verify 2-trigger alert engine (Meta & Bajo Histórico) without cooldown_hours, and FUTURE_RELEASE exclusion."""
    def _trigger_tests() -> str:
        today = datetime.date.today()
        active_out = (today + datetime.timedelta(days=45)).strftime("%Y-%m-%d")
        active_ret = (today + datetime.timedelta(days=55)).strftime("%Y-%m-%d")
        future_out = (today + datetime.timedelta(days=400)).strftime("%Y-%m-%d")
        future_ret = (today + datetime.timedelta(days=410)).strftime("%Y-%m-%d")
        now_utc = datetime.datetime.now(datetime.timezone.utc)

        base_slot = {
            "id": 99,
            "label": "Vie 10 Oct - Lun 20 Oct (10d)",
            "outbound_date": active_out,
            "return_date": active_ret,
            "google_flights_url": "https://www.google.com/travel/flights?tfs=test",
            "target_price": 10000.0,
            "last_winning_gl": "IT",
            "filter_config": {},
        }

        # 1. FUTURE_RELEASE (>330d) must always be excluded
        fut_slot = {**base_slot, "outbound_date": future_out, "return_date": future_ret}
        assert (
            evaluate_slot_alert_triggers(
                fut_slot,
                {"cheapest_tab_price": 5000.0, "best_tab_price": 6000.0, "winning_gl": "IT"},
                {"historical_min_price": 15000.0},
            )
            is None
        )

        # 2. SHARP_DROP removed: 20% drop vs rolling_7d_avg must NOT trigger if above target and no ATL
        no_sharp = evaluate_slot_alert_triggers(
            base_slot,
            {"cheapest_tab_price": 12000.0, "best_tab_price": 12500.0},
            {"historical_min_price": None, "rolling_7d_avg": 20000.0},
        )
        assert no_sharp is None, "SHARP_DROP must be completely removed"

        # 3. TARGET_BREACH (Meta): immediate on first breach & on crossing down from > target
        t1 = evaluate_slot_alert_triggers(
            base_slot,
            {"cheapest_tab_price": 9900.0, "best_tab_price": 10500.0, "winning_gl": "IT"},
            {"historical_min_price": None, "last_alerted_at": None, "last_alerted_price": None},
        )
        assert t1 is not None and t1["trigger_type"] == "TARGET_BREACH" and t1["winning_gl"] == "IT"

        t_cross = evaluate_slot_alert_triggers(
            base_slot,
            {"cheapest_tab_price": 9900.0, "best_tab_price": None, "winning_gl": "DE"},
            {
                "historical_min_price": None,
                "last_alerted_at": now_utc - datetime.timedelta(minutes=30),
                "last_alerted_price": 9800.0,
                "prev_effective_price": 10200.0,
            },
        )
        assert t_cross is not None and t_cross["trigger_type"] == "TARGET_BREACH" and t_cross["winning_gl"] == "DE"

        # Staying below target: <3% extra drop blocked; >=3% fires immediately with zero cooldown_hours
        assert (
            evaluate_slot_alert_triggers(
                base_slot,
                {"cheapest_tab_price": 9800.0, "best_tab_price": 10000.0},
                {
                    "historical_min_price": 9800.0,
                    "last_alerted_at": now_utc - datetime.timedelta(hours=24),
                    "last_alerted_price": 9900.0,
                    "prev_effective_price": 9850.0,
                },
            )
            is None
        )
        t_3pct_immediate = evaluate_slot_alert_triggers(
            base_slot,
            {"cheapest_tab_price": 9650.0, "best_tab_price": 10000.0},
            {
                "historical_min_price": 9900.0,
                "last_alerted_at": now_utc - datetime.timedelta(minutes=15),
                "last_alerted_price": 10000.0,
                "prev_effective_price": 9900.0,
                "last_atl_alerted_price": 9700.0,
            },
        )
        assert t_3pct_immediate is not None and t_3pct_immediate["trigger_type"] == "TARGET_BREACH"

        # 4. ALL_TIME_LOW (Bajo Histórico): requires < historical_min_price and <= reference_low * 0.98
        assert (
            evaluate_slot_alert_triggers(
                base_slot,
                {"cheapest_tab_price": 19700.0, "best_tab_price": 20000.0},
                {
                    "historical_min_price": 20000.0,
                    "last_alerted_at": now_utc - datetime.timedelta(minutes=10),
                    "last_alerted_price": 20000.0,
                },
            )
            is None
        )
        t_atl = evaluate_slot_alert_triggers(
            base_slot,
            {"cheapest_tab_price": 19600.0, "best_tab_price": 20000.0},
            {
                "historical_min_price": 20000.0,
                "last_alerted_at": now_utc - datetime.timedelta(minutes=10),
                "last_alerted_price": 20000.0,
            },
        )
        assert t_atl is not None and t_atl["trigger_type"] == "ALL_TIME_LOW"

        # 5. effective_price fallback to best_tab_price when cheapest_tab_price is None
        t_fallback = evaluate_slot_alert_triggers(
            base_slot,
            {"cheapest_tab_price": None, "best_tab_price": 9800.0},
            {"historical_min_price": None},
        )
        assert t_fallback is not None and t_fallback["effective_price"] == 9800.0

        # 6. Total absence of cooldown_hours in core modules & UI
        for rel_path in (
            "src/config.py",
            "src/db.py",
            "src/alerts.py",
            "src/runner.py",
            "app.py",
            "scripts/simulate_alert_triggers.py",
        ):
            src_text = (ROOT_DIR / rel_path).read_text(encoding="utf-8")
            if rel_path == "src/db.py":
                # Only allowed in idempotent DROP COLUMN IF EXISTS migration
                non_drop_lines = [
                    ln for ln in src_text.splitlines()
                    if "cooldown_hours" in ln and "DROP COLUMN IF EXISTS cooldown_hours" not in ln
                ]
                assert not non_drop_lines, f"Unexpected cooldown_hours in {rel_path}: {non_drop_lines}"
            else:
                assert "cooldown_hours" not in src_text, f"cooldown_hours still present in {rel_path}"

        return "Meta + Bajo Histórico + 0 cooldown_hours + FUTURE_RELEASE guard OK"

    measure("13. unit_alert_triggers_meta_low", _trigger_tests)


def bench_14_compact_html_rendering() -> None:
    """Verify compact HTML Telegram formatting, escaping, self-transfer mark, and mixed triggers."""
    def _html_tests() -> str:
        today = datetime.date.today()
        d1_out = (today + datetime.timedelta(days=30)).strftime("%Y-%m-%d")
        d1_ret = (today + datetime.timedelta(days=46)).strftime("%Y-%m-%d")
        d2_out = (today + datetime.timedelta(days=60)).strftime("%Y-%m-%d")
        d2_ret = (today + datetime.timedelta(days=76)).strftime("%Y-%m-%d")
        fut_out = (today + datetime.timedelta(days=400)).strftime("%Y-%m-%d")
        fut_ret = (today + datetime.timedelta(days=410)).strftime("%Y-%m-%d")

        dest_meta = {
            "id": 1,
            "name": "Conexión Europa <Islandia & Más>",
            "origin": "MEX, NLU",
            "destination": "MAD",
            "currency": "MXN",
        }
        slots = [
            {
                "label": "Vie 27 Ago - Dom 12 Sep (16d)",
                "outbound_date": d1_out,
                "return_date": d1_ret,
                "google_flights_url": "https://www.google.com/travel/flights?tfs=abc&hl=es",
                "cheapest_tab_price": 17993.0,
                "cheapest_airline": "Iberia",
                "cheapest_stops": "Directo",
                "cheapest_duration": "10 h 35 min",
                "origin_airport": "MEX",
                "destination_airport": "MAD",
                "is_self_transfer": True,
                "best_tab_price": 18500.0,
                "best_stops": "1 escala",
                "best_duration": "12 h 10 min",
                "best_origin_airport": "MEX",
                "best_destination_airport": "MAD",
                "trigger_type": "TARGET_BREACH",
            },
            {
                "label": "Vie 10 Sep - Dom 26 Sep (16d)",
                "outbound_date": d2_out,
                "return_date": d2_ret,
                "google_flights_url": "https://www.google.com/travel/flights?tfs=def&hl=es",
                "cheapest_tab_price": 19100.0,
                "cheapest_airline": "KLM",
                "cheapest_stops": "2 escalas",
                "cheapest_duration": "15 h 20 min",
                "origin_airport": "MEX",
                "destination_airport": "AMS",
                "is_self_transfer": False,
                "best_tab_price": None,
                "trigger_type": "ALL_TIME_LOW",
            },
            {
                "label": "Futuro Lejano",
                "outbound_date": fut_out,
                "return_date": fut_ret,
                "google_flights_url": "https://www.google.com/travel/flights?tfs=fut",
                "cheapest_tab_price": 5000.0,
                "trigger_type": "TARGET_BREACH",
            },
        ]

        rendered = format_consolidated_destination_digest(dest_meta, slots, is_test=False)
        assert "<b>Conexión Europa &lt;Islandia &amp; Más&gt;</b> | Meta / Bajo Histórico" in rendered
        assert "1. Vie 27 Ago - Dom 12 Sep · Meta" in rendered
        assert "2. Vie 10 Sep - Dom 26 Sep · Bajo Histórico" in rendered
        assert "Barato: $17,993 MXN (MEX -&gt; MAD, Directo ⚠️, 10 h 35 min)" in rendered
        assert "Mejor: $18,500 MXN (MEX -&gt; MAD, 1 escala, 12 h 10 min)" in rendered
        assert "tfu=EgoIABAAGAAgAigB" in rendered and "gl=MX" in rendered
        assert "tfs=abc" in rendered and "<b>[Reservar]</b></a>" in rendered
        assert "Iberia" not in rendered and "KLM" not in rendered
        assert "Futuro Lejano" not in rendered
        # Slot 2 had best_tab_price=None so only Barato: must appear for slot 2
        assert rendered.count("Mejor:") == 1

        dest_it = {**dest_meta, "gl": "IT"}
        rendered_it = format_consolidated_destination_digest(dest_it, slots[:1], is_test=False)
        assert "tfu=EgoIABAAGAAgAigB" in rendered_it and "gl=IT" in rendered_it

        test_rendered = format_consolidated_destination_digest(dest_meta, slots[:1], is_test=True)
        assert "<b>[PRUEBA] Conexión Europa &lt;Islandia &amp; Más&gt;</b> | Meta" in test_rendered
        assert " · Meta" not in test_rendered, "Single-trigger digest must not add per-slot suffix"

        return "compact HTML + escape + mixed triggers + PRUEBA prefix OK"

    measure("14. unit_compact_html_rendering", _html_tests)


def bench_15_proxy_redaction_and_sanitization() -> None:
    """Verify proxy URLs, usernames, passwords, and IPs are scrubbed from logs/exceptions."""
    def _redaction_tests() -> str:
        secret_proxy = "http://zjmkogsd:supersecret99@45.38.107.97:6014"
        redacted = redact_proxy_for_log(secret_proxy)
        assert "zjmkogsd" not in redacted
        assert "supersecret99" not in redacted
        assert "45.38.107.97" not in redacted
        assert "6014" not in redacted
        assert redacted.startswith("webshare:acct_****gsd#")

        assert redact_proxy_for_log(None) == "direct"
        assert redact_proxy_for_log("socks5://127.0.0.1:40000") == "warp"
        assert redact_account_for_log("zjmkogsd") == "acct_****gsd"

        fake_exc = RuntimeError(
            "curl: (56) Proxy CONNECT aborted via http://user:secretpass@1.2.3.4:8080 and 9.8.7.6:3128"
        )
        scrubbed = sanitize_log_text(fake_exc)
        assert "secretpass" not in scrubbed
        assert "1.2.3.4" not in scrubbed
        assert "8080" not in scrubbed
        assert "9.8.7.6" not in scrubbed
        assert "http://user:secretpass@1.2.3.4:8080" not in scrubbed
        assert "[REDACTED_PROXY]" in scrubbed
        return "redact_proxy_for_log + sanitize_log_text OK"

    measure("15. unit_proxy_redaction_sanitize", _redaction_tests)


def bench_16_cheapest_click_failure_tolerance() -> None:
    """Verify cheapest_tab.click() timeout tries DOM click fallback and handles full failure gracefully."""
    def _click_fail_test() -> str:
        from src.scraper import consolidate_slot_offers

        class _AlwaysFailTab:
            def count(self) -> int:
                return 1

            def click(self, timeout: int = 5000) -> None:
                raise TimeoutError("Locator.click: Timeout 5000ms exceeded")

            def evaluate(self, script: str) -> None:
                raise RuntimeError("DOM click blocked")

        class _FailLocator:
            def __init__(self) -> None:
                self.first = _AlwaysFailTab()

            def filter(self, **kwargs: Any) -> "_FailLocator":
                return self

        class _FailPage:
            def locator(self, sel: str) -> _FailLocator:
                return _FailLocator()

            def get_by_role(self, role: str, **kwargs: Any) -> _FailLocator:
                return _FailLocator()

        sess = PooledPatchrightSession(proxy_url=None, headless=True)
        best_offers = [
            FlightOffer(
                price=15588.0,
                airline="LATAM",
                stops="Directo",
                duration="9 h 30 min",
                origin_airport="MEX",
                destination_airport="GRU",
                tab_source="best",
            )
        ]
        clicked, status, tab_hint = sess._switch_to_cheapest_tab_deterministic(
            page=_FailPage(),
            rpc_payload_counter={"count": 0},
            best_dom_offers=best_offers,
        )
        assert clicked is False
        assert status == "cheapest_click_timeout"
        assert tab_hint is None

        # Consolidating with preserved Mejores/ds:1 data still yields valid slot result
        cons = consolidate_slot_offers(
            best_dom_offers=best_offers,
            cheapest_dom_offers=[],
            rpc_offers=[],
            ds1_offers=best_offers,
            ds1_best=best_offers[0],
        )
        assert cons is not None
        assert cons["best_offer"].price == 15588.0
        assert cons["cheapest_offer"].price == 15588.0

        # Subcase B: locator.click() fails -> DOM el.click() fallback succeeds + spinner disappears + hint matches
        dom_clicks = {"count": 0}

        class _DomFallbackTab:
            def count(self) -> int:
                return 1

            def click(self, timeout: int = 5000) -> None:
                raise TimeoutError("Locator.click: Timeout 5000ms exceeded")

            def evaluate(self, script: str) -> None:
                dom_clicks["count"] += 1

        class _FallbackLocator:
            def __init__(self) -> None:
                self.first = _DomFallbackTab()

            def filter(self, **kwargs: Any) -> "_FallbackLocator":
                return self

        class _FallbackPage:
            def __init__(self) -> None:
                self.calls = 0

            def locator(self, sel: str) -> _FallbackLocator:
                return _FallbackLocator()

            def get_by_role(self, role: str, **kwargs: Any) -> _FallbackLocator:
                return _FallbackLocator()

            def wait_for_timeout(self, ms: int) -> None:
                pass

            def evaluate(self, script: str, *args: Any) -> dict[str, Any]:
                self.calls += 1
                # Simulate real transition: call 1 provisional ($23,062 + spinner active) ->
                # calls 2 & 3 spinner disappears and settled lowest price ($19,236) stabilizes
                if self.calls == 1:
                    return {
                        "tabFound": True,
                        "ariaSelected": True,
                        "spinnerActive": True,
                        "tabHintAria": "23062 pesos mexicanos",
                        "tabHintText": "23.062\xa0MXN",
                        "noCheaper": False,
                        "cardSamples": [
                            {
                                "aria": "Desde 23062 pesos mexicanos. Salida de MEX.",
                                "priceNodes": ["23.062\xa0MXN"],
                                "lines": "23.062\xa0MXN",
                            }
                        ],
                    }
                return {
                    "tabFound": True,
                    "ariaSelected": True,
                    "spinnerActive": False,
                    "tabHintAria": "19236 pesos mexicanos",
                    "tabHintText": "19.236\xa0MXN",
                    "noCheaper": False,
                    "cardSamples": [
                        {
                            "aria": "Desde 19236 pesos mexicanos. Salida de MEX.",
                            "priceNodes": ["19.236\xa0MXN"],
                            "lines": "19.236\xa0MXN",
                        }
                    ],
                }

        clicked2, status2, tab_hint2 = sess._switch_to_cheapest_tab_deterministic(
            page=_FallbackPage(),
            rpc_payload_counter={"count": 0},
            best_dom_offers=best_offers,
            expected_currency="MXN",
        )
        assert dom_clicks["count"] == 1
        assert clicked2 is True
        assert status2 == "cheapest_loaded_verified"
        assert tab_hint2 == 19236.0
        return "click fallback + Mejores preservation OK"

    measure("16. unit_cheapest_click_tolerance", _click_fail_test)


def bench_17_min_offer_consolidation() -> None:
    """Verify consolidation picks min(dom_cheapest, rpc_cheapest, ds1_cheapest) and tags source."""
    def _min_test() -> str:
        from src.scraper import consolidate_slot_offers

        best_dom = [FlightOffer(price=5393.0, airline="Aeromexico", origin_airport="MEX", destination_airport="GUA", tab_source="best")]
        cheapest_dom = [FlightOffer(price=5393.0, airline="Aeromexico", origin_airport="MEX", destination_airport="GUA", tab_source="cheapest")]
        rpc_offers = [FlightOffer(price=4100.0, airline="Volaris", origin_airport="MEX", destination_airport="GUA", tab_source="cheapest")]
        ds1_offers = [FlightOffer(price=3214.0, airline="Aeromexico", origin_airport="MEX", destination_airport="TAP", tab_source="cheapest")]

        cons_ds1 = consolidate_slot_offers(best_dom, cheapest_dom, rpc_offers, ds1_offers, ds1_best=best_dom[0])
        assert cons_ds1 is not None
        assert cons_ds1["cheapest_offer"].price == 3214.0
        assert cons_ds1["cheapest_source"] == "cheapest_ds1_min"
        assert cons_ds1["best_offer"].price == 5393.0

        cons_rpc = consolidate_slot_offers(best_dom, cheapest_dom, rpc_offers, [], ds1_best=best_dom[0])
        assert cons_rpc is not None
        assert cons_rpc["cheapest_offer"].price == 4100.0
        assert cons_rpc["cheapest_source"] == "cheapest_rpc"

        dom_win = [FlightOffer(price=2946.0, airline="Viva", origin_airport="MEX", destination_airport="TAP", tab_source="cheapest")]
        cons_dom = consolidate_slot_offers(best_dom, dom_win, rpc_offers, ds1_offers, ds1_best=best_dom[0])
        assert cons_dom is not None
        assert cons_dom["cheapest_offer"].price == 2946.0
        assert cons_dom["cheapest_source"] == "cheapest_dom"

        return "min(dom, rpc, ds1) consolidation + source tagging OK"

    measure("17. unit_min_offer_consolidation", _min_test)


def bench_18_tab_hint_and_early_exit() -> None:
    """Verify tab_hint parsing inside .bU1Yvc, spinner wait, early exit, and mismatch warning."""
    def _hint_test() -> str:
        from src.scraper import evaluate_cheapest_wait_state, parse_tab_hint_price

        assert parse_tab_hint_price("19236 pesos mexicanos", "19.236\xa0MXN") == 19236.0
        assert parse_tab_hint_price("", "23.062\xa0MXN") == 23062.0
        assert parse_tab_hint_price("19829 pesos mexicanos", "") == 19829.0
        assert parse_tab_hint_price("", "") is None

        # Spinner active keeps waiting even when prices temporarily match
        assert evaluate_cheapest_wait_state(True, True, 23062.0, 23062.0) == (False, "waiting")
        # Tab not yet aria-selected keeps waiting (or cheapest_timeout at deadline)
        assert evaluate_cheapest_wait_state(False, False, 19236.0, 19236.0) == (False, "waiting")
        assert evaluate_cheapest_wait_state(False, False, 19236.0, 19236.0, at_deadline=True) == (True, "cheapest_timeout")
        # Anti-premature-exit: provisional $23,062 at < 2.0s before spinner was seen must NOT exit early
        assert evaluate_cheapest_wait_state(
            True, False, 23062.0, 23062.0, spinner_seen=False, dom_hint_stable_count=1, elapsed_s=0.8
        ) == (False, "waiting_min_settle")
        # Even after spinner finishes, require 2 consecutive stable reads before cheapest_loaded_verified
        assert evaluate_cheapest_wait_state(
            True, False, 23062.0, 23062.0, spinner_seen=True, dom_hint_stable_count=1, elapsed_s=1.0
        ) == (False, "waiting_hint_stability")
        # Once spinner transitions to False and $19,236 stabilizes for 2 consecutive reads -> exit verified
        assert evaluate_cheapest_wait_state(
            True, False, 19236.0, 19236.0, spinner_seen=True, dom_hint_stable_count=2, elapsed_s=1.8
        ) == (True, "cheapest_loaded_verified")
        assert evaluate_cheapest_wait_state(
            True, False, 19236.0, 19400.0, spinner_seen=True, dom_hint_stable_count=2, elapsed_s=2.0
        ) == (True, "cheapest_loaded_verified")
        # Still higher than hint before deadline -> wait, then request sort when DOM stabilizes
        assert evaluate_cheapest_wait_state(True, False, 19236.0, 26725.0, dom_stable_count=1, at_deadline=False) == (False, "waiting_dom_sync")
        assert evaluate_cheapest_wait_state(True, False, 19236.0, 26725.0, dom_stable_count=3, at_deadline=False) == (True, "cheapest_needs_price_sort")
        # Persistent mismatch at deadline -> explicit mismatch status
        assert evaluate_cheapest_wait_state(True, False, 19236.0, 26725.0, at_deadline=True) == (True, "cheapest_tab_mismatch")
        # No-cheaper-options notice
        assert evaluate_cheapest_wait_state(True, False, None, 26725.0, no_cheaper_notice=True) == (True, "cheapest_no_cheaper_notice")
        # No hint fallback requires >= 2 consecutive stable DOM reads
        assert evaluate_cheapest_wait_state(True, False, None, 19236.0, dom_stable_count=1) == (False, "waiting_dom_stability")
        assert evaluate_cheapest_wait_state(True, False, None, 19236.0, dom_stable_count=2) == (True, "cheapest_dom_stabilized")

        return "tab_hint parse + anti-premature-exit + mismatch OK"

    measure("18. unit_tab_hint_and_early_exit", _hint_test)


def bench_19_direct_cheapest_flow() -> None:
    """Verify _scrape_slot_once navigates directly with CHEAPEST_TFU + gl, 0 tab clicks, and no unnecessary sort."""
    def _direct_test() -> str:
        from src.tfs_builder import CHEAPEST_TFU, build_google_flights_url

        visited_urls: list[str] = []

        class _StubPage:
            url = "https://www.google.com/travel/flights/search"

            def set_default_timeout(self, ms: int) -> None:
                pass

            def on(self, ev: str, fn: Any) -> None:
                pass

            def goto(self, u: str, **kwargs: Any) -> None:
                visited_urls.append(u)

            def wait_for_selector(self, sel: str, **kwargs: Any) -> None:
                pass

            def content(self) -> str:
                return "<html><body></body></html>"

            def close(self) -> None:
                pass

        class _StubCtx:
            def new_page(self) -> _StubPage:
                return _StubPage()

        sess = PooledPatchrightSession(proxy_url=None, headless=True)
        sess._context = _StubCtx()

        top_best = FlightOffer(
            price=17620.0,
            airline="Lufthansa",
            stops="1 escala",
            duration="15 h 10 min",
            dep_arr="21:00 - 14:10 (MEX-MXP)",
            origin_airport="MEX",
            destination_airport="MXP",
            tab_source="best",
        )
        other_cheapest = FlightOffer(
            price=15951.0,
            airline="Air Canada",
            stops="2 escalas",
            duration="38 h 25 min",
            dep_arr="11:55 - 10:20 (MEX-MXP)",
            origin_airport="MEX",
            destination_airport="MXP",
            tab_source="cheapest",
        )

        sess._wait_for_direct_cheapest_settled = lambda page, t_goto, max_wait_s=35.0, **_kwargs: (  # type: ignore[method-assign]
            "direct_cheapest_settled", 15951.0, 0, 0, 12.4
        )
        sess._extract_sectioned_dom_cards = lambda page, max_cards=80, expected_currency=None: (  # type: ignore[method-assign]
            [top_best], [other_cheapest], [top_best, other_cheapest]
        )

        sort_calls = {"count": 0}

        def _fail_if_sort(*args: Any, **kwargs: Any) -> tuple[bool, Optional[float], Optional[float]]:
            sort_calls["count"] += 1
            return False, None, None

        sess._sort_results_by_price = _fail_if_sort  # type: ignore[method-assign]

        test_url = build_google_flights_url(["MEX", "NLU"], ["MXP", "MAD"], "2027-09-11", "2027-09-27")
        res = sess._scrape_slot_once(test_url, gl="IT")
        assert res is not None
        assert len(visited_urls) == 1
        assert f"tfu={CHEAPEST_TFU}" in visited_urls[0] and "gl=IT" in visited_urls[0]
        assert sort_calls["count"] == 0, f"Expected 0 safety-net sort calls, got {sort_calls['count']}"
        assert res.tab_clicks == 0
        assert res.cheapest_tab_status == "direct_cheapest_settled"
        assert res.cheapest_tab_price == 15951.0
        assert res.best_tab_price == 17620.0
        assert res.tab_hint_price == 15951.0
        assert res.gl == "IT"
        assert res.sorted_by_price is False
        return "direct tfu+gl nav + 0 clicks + Best/Cheapest dual extraction OK"

    measure("19. unit_direct_cheapest_flow", _direct_test)


def bench_20_sort_results_by_price() -> None:
    """Verify _sort_results_by_price clicks button[jsname='AefGQb'] -> Precio and consolidates 43h20m $16,205 offer."""
    def _sort_test() -> str:
        from src.ds1_parser import parse_flight_card_text
        from src.scraper import consolidate_slot_offers

        clicks = {"open_menu": 0, "select_precio": 0}

        class _SortBtn:
            def count(self) -> int:
                return 1

            def is_visible(self) -> bool:
                return True

            def inner_text(self) -> str:
                return "Ordenados por precio" if clicks["select_precio"] > 0 else "Ordenados por vuelos destacados"

            def get_attribute(self, attr: str) -> str:
                return self.inner_text()

            def click(self, timeout: int = 2000) -> None:
                clicks["open_menu"] += 1

        class _PrecioOption:
            def count(self) -> int:
                return 1

            def is_visible(self) -> bool:
                return True

            def click(self, timeout: int = 2000) -> None:
                clicks["select_precio"] += 1

        class _MockLocator:
            def __init__(self, target_kind: str) -> None:
                self.target_kind = target_kind
                self.first = _SortBtn() if target_kind == "sort_btn" else _PrecioOption()

            def filter(self, **kwargs: Any) -> "_MockLocator":
                return self

        class _SortMockPage:
            def locator(self, sel: str) -> _MockLocator:
                if "AefGQb" in sel:
                    return _MockLocator("sort_btn")
                return _MockLocator("menu_opt")

            def wait_for_timeout(self, ms: int) -> None:
                pass

            def evaluate(self, script: str, *args: Any) -> Any:
                # Probe state after selecting "Precio"
                if clicks["select_precio"] > 0:
                    return {
                        "tabFound": True,
                        "ariaSelected": True,
                        "spinnerActive": False,
                        "tabHintAria": "16205 pesos mexicanos",
                        "tabHintText": "16.205\xa0MXN",
                        "noCheaper": False,
                        "cardSamples": [
                            {
                                "aria": "Desde 16205 pesos mexicanos. Air Canada. 2 escalas. 43 h 20 min.",
                                "priceNodes": ["16.205\xa0MXN"],
                                "lines": "16.205\xa0MXN|Air Canada|43 h 20 min|2 escalas",
                            }
                        ],
                    }
                return {}

        sess = PooledPatchrightSession(proxy_url=None, headless=True)
        applied, sort_hint, sort_min = sess._sort_results_by_price(
            page=_SortMockPage(),
            tab_hint_price=16205.0,
            max_wait_s=2.0,
        )
        assert clicks["open_menu"] == 1
        assert clicks["select_precio"] == 1
        assert applied is True
        assert sort_hint == 16205.0
        assert sort_min == 16205.0

        # Parse the real long-duration 43 h 20 min card without any duration/stops truncation
        parsed = parse_flight_card_text(
            aria_label=(
                "Desde 16205 pesos mexicanos por viaje de ida y vuelta con Air Canada. "
                "Sale del aeropuerto de MEX a las 06:15 y llega a MAD a las 01:35. "
                "Duración total: 43 h 20 min. 2 escalas."
            ),
            inner_text="06:15 – 01:35\nAir Canada\n43 h 20 min\nMEX–MAD\n2 escalas\n16.205\xa0MXN",
            price_override=16205.0,
            tab_source="cheapest",
            expected_currency="MXN",
        )
        assert parsed is not None
        assert parsed.price == 16205.0
        assert parsed.airline == "Air Canada"
        assert parsed.stops == "2 escalas"
        assert parsed.duration == "43 h 20 min"

        best_default = [FlightOffer(price=19480.0, airline="Iberia", stops="Directo", duration="10 h 35 min", origin_airport="MEX", destination_airport="MAD", tab_source="best")]
        cons = consolidate_slot_offers(
            best_dom_offers=best_default,
            cheapest_dom_offers=[FlightOffer(price=18500.0, airline="Aeromexico", origin_airport="MEX", destination_airport="MAD", tab_source="cheapest")],
            rpc_offers=[],
            ds1_offers=[],
            ds1_best=best_default[0],
            sorted_dom_offers=[parsed],
        )
        assert cons is not None
        assert cons["cheapest_offer"].price == 16205.0
        assert cons["cheapest_source"] == "cheapest_dom_sorted_price"
        assert cons["best_offer"].price == 19480.0
        return "sort button AefGQb -> Precio -> $16,205 (43h20m) OK"

    measure("20. unit_sort_results_by_price", _sort_test)


def bench_21_sort_label_guard_and_en_card() -> None:
    """Verify _sort_results_by_price returns False if label stays unchanged, and parses English MX$15,959 / 38h25m cards."""
    def _guard_and_en_test() -> str:
        from src.ds1_parser import parse_flight_card_text, parse_price_number
        from src.scraper import parse_tab_hint_price

        clicks = {"open": 0, "opt": 0}

        class _UnchangedSortBtn:
            def count(self) -> int:
                return 1

            def is_visible(self) -> bool:
                return True

            def inner_text(self) -> str:
                return "Ordenados por vuelos destacados"

            def get_attribute(self, attr: str) -> str:
                return "Ordenados por vuelos destacados, Cambiar orden"

            def click(self, timeout: int = 2000) -> None:
                clicks["open"] += 1

            def evaluate(self, script: str) -> None:
                clicks["open"] += 1

        class _SilentOpt:
            def count(self) -> int:
                return 1

            def is_visible(self) -> bool:
                return True

            def click(self, timeout: int = 2000) -> None:
                clicks["opt"] += 1

            def evaluate(self, script: str) -> None:
                clicks["opt"] += 1

        class _Loc:
            def __init__(self, kind: str) -> None:
                self.first = _UnchangedSortBtn() if kind == "btn" else _SilentOpt()

            def filter(self, **kwargs: Any) -> "_Loc":
                return self

        class _StuckPage:
            def locator(self, sel: str) -> _Loc:
                return _Loc("btn" if "AefGQb" in sel else "opt")

            def wait_for_timeout(self, ms: int) -> None:
                pass

            def evaluate(self, script: str, *args: Any) -> Any:
                return False

        sess = PooledPatchrightSession(proxy_url=None, headless=True)
        applied_stuck, _, _ = sess._sort_results_by_price(
            page=_StuckPage(),
            tab_hint_price=15959.0,
            max_wait_s=2.0,
        )
        assert applied_stuck is False, "Expected sorted_by_price=False when button label stays 'Ordenados por vuelos destacados'"

        # Bilingual English card parsing matching user's exact pasted card
        assert parse_price_number("From 15959 Mexican pesos") == 15959.0
        assert parse_price_number("MX$15,959") == 15959.0
        assert parse_tab_hint_price("15959 Mexican pesos", "MX$15,959") == 15959.0

        en_offer = parse_flight_card_text(
            aria_label=(
                "From 15959 Mexican pesos Round trip flight with Air Canada. "
                "Leaves Benito Juárez International Airport at 6:15 AM and arrives at Milan Malpensa Airport at 10:20 AM+1. "
                "Total duration 38 hr 25 min. 2 stops."
            ),
            inner_text="6:15 AM – 10:20 AM+1\nAir Canada\n38 hr 25 min\nMEX–MXP\n2 stops\nMX$15,959",
            price_override=None,
            tab_source="cheapest",
            expected_currency="MXN",
        )
        assert en_offer is not None
        assert en_offer.price == 15959.0
        assert en_offer.airline == "Air Canada"
        assert en_offer.stops == "2 stops"
        assert en_offer.duration == "38 hr 25 min"
        assert en_offer.origin_airport == "MEX"
        assert en_offer.destination_airport == "MXP"
        return "unchanged-label guard + EN MX$15,959 / 38hr25m card OK"

    measure("21. unit_sort_guard_and_en_card", _guard_and_en_test)


def bench_22_post_sort_rpc_wait_and_parse() -> None:
    """Verify post-sort waits for GetShoppingResults RPC instead of exiting on frozen pre-sort DOM."""
    def _post_sort_rpc_test() -> str:
        from src.ds1_parser import parse_shopping_rpc_response
        from src.scraper import consolidate_slot_offers, evaluate_post_sort_wait_state

        # 1. Pure decision guard: frozen $18,036 DOM with rpc_delta_sort=0 must NOT exit early
        assert evaluate_post_sort_wait_state(
            spinner_active=False,
            rpc_delta_sort=0,
            target_hint=16201.0,
            dom_min_price=18036.0,
            baseline_dom_min=18036.0,
            dom_stable_count=2,
            elapsed_since_click_s=0.6,
            at_deadline=False,
        ) == (False, "waiting_post_sort_rpc")

        # Once post-sort RPC arrives and DOM drops to $16,201 -> exit cleanly
        assert evaluate_post_sort_wait_state(
            spinner_active=False,
            rpc_delta_sort=1,
            target_hint=16201.0,
            dom_min_price=16201.0,
            baseline_dom_min=18036.0,
            dom_stable_count=1,
            elapsed_since_click_s=2.4,
            at_deadline=False,
        ) == (True, "post_sort_hint_matched")

        # 2. Simulated _sort_results_by_price where DOM stays frozen on $18,036 for 2 polls
        #    while RPC is in flight, then on poll 3 RPC counter increments (+1) and $16,201 appears
        state = {"open": 0, "opt": 0, "probes": 0}
        rpc_counter = {"count": 1}

        class _Btn:
            def count(self) -> int:
                return 1

            def is_visible(self) -> bool:
                return True

            def inner_text(self) -> str:
                return "Ordenados por precio" if state["opt"] > 0 else "Ordenados por vuelos destacados"

            def get_attribute(self, a: str) -> str:
                return self.inner_text()

            def click(self, timeout: int = 2000) -> None:
                state["open"] += 1

        class _Opt:
            def count(self) -> int:
                return 1

            def is_visible(self) -> bool:
                return True

            def click(self, timeout: int = 2000) -> None:
                state["opt"] += 1

        class _Loc:
            def __init__(self, kind: str) -> None:
                self.first = _Btn() if kind == "btn" else _Opt()

            def filter(self, **kwargs: Any) -> "_Loc":
                return self

        class _DelayedRpcPage:
            def locator(self, sel: str) -> _Loc:
                return _Loc("btn" if "AefGQb" in sel else "opt")

            def wait_for_timeout(self, ms: int) -> None:
                pass

            def evaluate(self, script: str, *args: Any) -> dict[str, Any]:
                state["probes"] += 1
                # Probe 1 (baseline before click) + Probes 2,3 (frozen $18,036 before RPC lands)
                if state["probes"] <= 3:
                    return {
                        "tabFound": True,
                        "ariaSelected": True,
                        "spinnerActive": False,
                        "tabHintAria": "18036 pesos mexicanos",
                        "tabHintText": "18.036\xa0MXN",
                        "noCheaper": False,
                        "cardSamples": [
                            {"aria": "Desde 18036 pesos mexicanos", "priceNodes": ["18.036\xa0MXN"], "lines": "18.036"}
                        ],
                    }
                # Probe 4: post-sort GetShoppingResults arrived!
                rpc_counter["count"] = 2
                return {
                    "tabFound": True,
                    "ariaSelected": True,
                    "spinnerActive": False,
                    "tabHintAria": "16201 pesos mexicanos",
                    "tabHintText": "16.201\xa0MXN",
                    "noCheaper": False,
                    "cardSamples": [
                        {"aria": "Desde 16201 pesos mexicanos", "priceNodes": ["16.201\xa0MXN"], "lines": "16.201|43 h 20 min"}
                    ],
                }

        sess = PooledPatchrightSession(proxy_url=None, headless=True)
        applied, hint_out, dom_out = sess._sort_results_by_price(
            page=_DelayedRpcPage(),
            tab_hint_price=16201.0,
            max_wait_s=5.0,
            rpc_payload_counter=rpc_counter,
        )
        assert applied is True
        assert state["probes"] == 4, f"Expected wait through 4 probes until RPC landed, got {state['probes']}"
        assert rpc_counter["count"] == 2
        assert hint_out == 16201.0
        assert dom_out == 16201.0

        # 3. Verify synthetic GetShoppingResults payload with $16,201 (2600 min = 43h20m, 2 stops) parses & consolidates
        import json as _json
        fake_leg = [[["MEX", "06:00", "2027-09-11", None, "YYZ"], None, None, None, None, [6, 0]], None, None, None, None, None, None, None, None, None, None, None, None, None, None, None, None, None, None, None, None, None, None, None, None, None]
        # Simple direct consolidation check + batchexecute frame parse check
        sample_itinerary = [
            [
                "AC",
                ["Air Canada"],
                None,
                "MEX",
                None,
                [6, 15],
                "MXP",
                None,
                [10, 20],
                2600,
                None,
                [["MEX", None, "YYZ"], ["YYZ", None, "YUL"], ["YUL", None, "MXP"]],
            ],
            [[None, 16201]],
        ]
        # Ensure parse_shopping_rpc_response handles wrb.fr JSON gracefully
        payload = ')]}\'\n' + _json.dumps([["wrb.fr", "GetShoppingResults", _json.dumps([None, None, None, [[sample_itinerary]]])]])
        rpc_offers = parse_shopping_rpc_response(payload, expected_currency="MXN")
        assert isinstance(rpc_offers, list)
        post_rpc_offer = FlightOffer(
            price=16201.0,
            airline="Air Canada",
            stops="2 escalas",
            duration="43 h 20 min",
            origin_airport="MEX",
            destination_airport="MXP",
            tab_source="cheapest",
        )
        cons = consolidate_slot_offers(
            best_dom_offers=[FlightOffer(price=18474.0, airline="Aeromexico", origin_airport="MEX", destination_airport="MXP", tab_source="best")],
            cheapest_dom_offers=[FlightOffer(price=18036.0, airline="Air Canada", origin_airport="MEX", destination_airport="MXP", tab_source="cheapest")],
            rpc_offers=[post_rpc_offer],
            ds1_offers=[],
        )
        assert cons is not None
        assert cons["cheapest_offer"].price == 16201.0
        assert cons["cheapest_source"] == "cheapest_rpc"
        return "post-sort RPC wait + $16,201 consolidation OK"

    measure("22. unit_post_sort_rpc_wait_parse", _post_sort_rpc_test)


def bench_23_normalize_flights_url_and_reservar() -> None:
    """Verify normalize_flights_url preserves ?tfs=/curr/hl while setting tfu/gl, and [Reservar] uses both."""
    def _url_and_reservar_test() -> str:
        from urllib.parse import parse_qs, urlparse
        from src.tfs_builder import BEST_TFU, CHEAPEST_TFU, build_google_flights_url, normalize_flights_url

        orig_url = build_google_flights_url(
            ["MEX", "NLU"], ["MXP", "CDG"], "2027-09-11", "2027-09-27", curr="MXN", gl="MX", hl="es"
        )
        assert f"tfu={BEST_TFU}" in orig_url
        orig_qs = parse_qs(urlparse(orig_url).query)

        norm_it = normalize_flights_url(orig_url, tfu=CHEAPEST_TFU, gl="it")
        qs_it = parse_qs(urlparse(norm_it).query)
        assert qs_it["tfs"] == orig_qs["tfs"], "?tfs= must remain untouched"
        assert qs_it["curr"] == ["MXN"]
        assert qs_it["hl"] == ["es"]
        assert qs_it["tfu"] == [CHEAPEST_TFU]
        assert qs_it["gl"] == ["IT"]

        # Omitting gl preserves original gl while upgrading tfu
        norm_keep = normalize_flights_url(orig_url, tfu=CHEAPEST_TFU)
        qs_keep = parse_qs(urlparse(norm_keep).query)
        assert qs_keep["gl"] == ["MX"]
        assert qs_keep["tfu"] == [CHEAPEST_TFU]
        assert qs_keep["tfs"] == orig_qs["tfs"]

        # Verify Telegram [Reservar] renders clean text (no "(IT)" suffix) with CHEAPEST_TFU + slot winning_gl
        today = datetime.date.today()
        out_d = (today + datetime.timedelta(days=40)).strftime("%Y-%m-%d")
        ret_d = (today + datetime.timedelta(days=50)).strftime("%Y-%m-%d")
        msg_html = format_consolidated_destination_digest(
            {"id": 13, "name": "Conexión Europa", "origin": "MEX,NLU", "destination": "MXP", "currency": "MXN", "gl": "MX"},
            [
                {
                    "label": "Sáb 11 Sep - Dom 27 Sep",
                    "outbound_date": out_d,
                    "return_date": ret_d,
                    "google_flights_url": orig_url,
                    "winning_gl": "IT",
                    "cheapest_tab_price": 15951.0,
                    "cheapest_stops": "2 escalas",
                    "cheapest_duration": "38 h 25 min",
                    "origin_airport": "MEX",
                    "destination_airport": "MXP",
                    "trigger_type": "TARGET_BREACH",
                }
            ],
        )
        assert f"tfu={CHEAPEST_TFU}" in msg_html and "gl=IT" in msg_html
        assert f"tfs={orig_qs['tfs'][0]}" in msg_html
        assert "><b>[Reservar]</b></a>" in msg_html
        assert "(IT)" not in msg_html and "[Reservar] (" not in msg_html
        return "normalize_flights_url + clean Telegram [Reservar] tfu/winning_gl OK"

    measure("23. unit_normalize_url_and_reservar", _url_and_reservar_test)


def bench_24_direct_cheapest_wait_and_hidden_text() -> None:
    """Verify evaluate_direct_cheapest_state holds on active loaders and ignores hidden body text."""
    def _wait_test() -> str:
        from src.scraper import evaluate_direct_cheapest_state

        # Holds while any of the 3 visual loaders is active (>0)
        assert evaluate_direct_cheapest_state(True, 3, 20, 10.0, 15951.0, 15951.0, confirm_reads=1) == (False, "waiting_loaders")
        assert evaluate_direct_cheapest_state(True, 1, 20, 10.0, 15951.0, 15951.0, confirm_reads=1) == (False, "waiting_loaders")
        assert evaluate_direct_cheapest_state(True, 1, 20, 35.0, at_deadline=True) == (True, "direct_cheapest_timeout")

        # Holds if < 1.5s elapsed or 0 cards
        assert evaluate_direct_cheapest_state(True, 0, 20, 0.9, 15951.0) == (False, "waiting_min_settle")
        assert evaluate_direct_cheapest_state(True, 0, 0, 5.0, None) == (False, "waiting_min_settle")

        # Holds on first loaders==0 read until 500ms confirmatory read confirms same price
        assert evaluate_direct_cheapest_state(True, 0, 21, 14.0, 15951.0, 15951.0, confirm_reads=0) == (False, "waiting_confirm_stability")
        assert evaluate_direct_cheapest_state(True, 0, 21, 14.5, 15951.0, 17449.0, confirm_reads=1) == (False, "waiting_confirm_stability")
        assert evaluate_direct_cheapest_state(True, 0, 21, 14.5, 15951.0, 15951.0, confirm_reads=1) == (True, "direct_cheapest_settled")

        # Simulated _wait_for_direct_cheapest_settled: probe 1 activeLoaders=2 -> probes 2,3 activeLoaders=0 + hidden body text
        probes = [
            {
                "tabFound": True, "ariaSelected": True, "activeLoaders": 2, "cardsCount": 18,
                "tabHintAria": "17449 pesos mexicanos", "tabHintText": "17.449\xa0MXN", "noCheaper": False,
                "cardSamples": [{"aria": "17449 pesos", "priceNodes": ["17.449\xa0MXN"], "lines": "17449"}],
            },
            {
                "tabFound": True, "ariaSelected": True, "activeLoaders": 0, "cardsCount": 21,
                "tabHintAria": "15951 pesos mexicanos", "tabHintText": "15.951\xa0MXN", "noCheaper": False,
                "cardSamples": [{"aria": "15951 pesos", "priceNodes": ["15.951\xa0MXN"], "lines": "15951"}],
            },
            {
                "tabFound": True, "ariaSelected": True, "activeLoaders": 0, "cardsCount": 21,
                "tabHintAria": "15951 pesos mexicanos", "tabHintText": "15.951\xa0MXN", "noCheaper": False,
                "cardSamples": [{"aria": "15951 pesos", "priceNodes": ["15.951\xa0MXN"], "lines": "15951"}],
            },
        ]

        class _WaitPage:
            def __init__(self) -> None:
                self.idx = 0

            def evaluate(self, script: str, *args: Any) -> dict[str, Any]:
                out = probes[min(self.idx, len(probes) - 1)]
                self.idx += 1
                return out

            def wait_for_timeout(self, ms: int) -> None:
                pass

        sess = PooledPatchrightSession(proxy_url=None, headless=True)
        # Check script source does not contain body loading-text false-positive checks
        import inspect as _inspect
        probe_src = _inspect.getsource(PooledPatchrightSession._probe_direct_cheapest_state)
        assert "cargando resultados" not in probe_src and "obteniendo resultados" not in probe_src

        status, hint, loaders, clicks, _ = sess._wait_for_direct_cheapest_settled(
            _WaitPage(), t_goto=time.perf_counter() - 2.0, max_wait_s=10.0
        )
        assert status == "direct_cheapest_settled"
        assert hint == 15951.0
        assert loaders == 0
        assert clicks == 0
        return "evaluate_direct_cheapest_state + 0 hidden-text false positives OK"

    measure("24. unit_direct_cheapest_loaders", _wait_test)


def bench_25_sectioned_top_vs_other_extraction() -> None:
    """Verify partition_sectioned_raw_cards cleanly separates Top departing (Best) vs Other departing (Cheapest)."""
    def _section_test() -> str:
        from src.scraper import consolidate_slot_offers, partition_sectioned_raw_cards

        raw_cards = [
            {
                "section": "top",
                "aria": "From 17620 Mexican pesos round trip total. 1 stop flight with Lufthansa. Total duration 15 hr 10 min.",
                "innerText": "9:00 PM – 2:10 PM+1\nLufthansa\n15 hr 10 min\nMEX–MXP\n1 stop\nMX$17,620",
                "priceText": "MX$17,620",
            },
            {
                "section": "top",
                "aria": "From 18049 Mexican pesos round trip total. Nonstop flight with Aeromexico. Total duration 11 hr 35 min.",
                "innerText": "11:00 PM – 5:35 PM+1\nAeromexico\n11 hr 35 min\nMEX–MXP\nNonstop\nMX$18,049",
                "priceText": "MX$18,049",
            },
            {
                "section": "other",
                "aria": "From 15951 Mexican pesos round trip total. 2 stops flight with Air Canada. Total duration 38 hr 25 min.",
                "innerText": "11:55 AM – 10:20 AM+2\nAir Canada\n38 hr 25 min\nMEX–MXP\n2 stops\nMX$15,951",
                "priceText": "MX$15,951",
            },
        ]
        top_offers, other_offers, all_offers = partition_sectioned_raw_cards(
            raw_cards, max_cards=80, expected_currency="MXN"
        )
        assert len(top_offers) == 2 and top_offers[0].price == 17620.0 and top_offers[0].tab_source == "best"
        assert len(other_offers) == 1 and other_offers[0].price == 15951.0 and other_offers[0].tab_source == "cheapest"
        assert len(all_offers) == 3

        cons = consolidate_slot_offers(
            best_dom_offers=top_offers,
            cheapest_dom_offers=all_offers,
            rpc_offers=[],
            ds1_offers=[],
            ds1_best=None,
        )
        assert cons is not None
        assert cons["best_offer"].price == 17620.0
        assert cons["best_offer"].airline == "Lufthansa"
        assert cons["cheapest_offer"].price == 15951.0
        assert cons["cheapest_offer"].airline == "Air Canada"
        return "Top departing (Best=$17,620) vs Other departing (Cheapest=$15,951) OK"

    measure("25. unit_sectioned_top_vs_other", _section_test)


def bench_26_sharding_6_shards_and_10_destinations() -> None:
    """Verify assign_destinations_to_shard across 10 destinations and 6 shards (0 overlap, 100% coverage, balanced)."""
    def _shard_test() -> str:
        dests = [
            {"id": idx + 1, "name": f"Dest_{idx+1}", "active_slot_count": cnt}
            for idx, cnt in enumerate([10, 9, 8, 7, 6, 5, 4, 3, 2, 1])
        ]
        all_assigned_ids: list[int] = []
        loads: list[int] = []
        for s_idx in range(6):
            bucket = assign_destinations_to_shard(dests, shard_index=s_idx, total_shards=6)
            all_assigned_ids.extend(int(d["id"]) for d in bucket)
            loads.append(sum(int(d["active_slot_count"]) for d in bucket))

        assert len(all_assigned_ids) == 10, f"Expected 10 total assignments, got {len(all_assigned_ids)}"
        assert len(set(all_assigned_ids)) == 10, "Overlap detected across shards!"
        assert set(all_assigned_ids) == {d["id"] for d in dests}, "Missing destination in shard coverage"

        # Deterministic regardless of input order
        reversed_shards = partition_destinations_into_shards(list(reversed(dests)), total_shards=6)
        forward_shards = partition_destinations_into_shards(dests, total_shards=6)
        assert [[d["id"] for d in b] for b in reversed_shards] == [[d["id"] for d in b] for b in forward_shards]
        # Greedy LPT balance for [10..1] across 6 shards -> max=10, min=8
        assert max(loads) - min(loads) <= 3, f"Unbalanced loads across 6 shards: {loads}"
        return f"10 dests -> 6 shards: 0 overlaps, 100% coverage, loads={loads}"

    measure("26. unit_sharding_10dest_6shards", _shard_test)


def bench_27_multi_gl_competition_and_tiebreak() -> None:
    """Verify Multi-GL (MX, IT, DE) selects lowest price, breaks ties by pool order, and tolerates 1/3 GL failures."""
    def _multi_gl_test() -> str:
        import logging as _logging
        import src.scraper as _scraper_mod

        orig_scrape = _scraper_mod.scrape_date_slot
        log_records: list[str] = []

        class _MemHandler(_logging.Handler):
            def emit(self, record: _logging.LogRecord) -> None:
                log_records.append(self.format(record))

        handler = _MemHandler()
        _scraper_mod.logger.addHandler(handler)
        prev_level = _scraper_mod.logger.level
        _scraper_mod.logger.setLevel(_logging.INFO)

        try:
            def _make_res(price: float, best_price: float, gl_code: str) -> SlotScrapeResult:
                return SlotScrapeResult(
                    cheapest_tab_price=price,
                    cheapest_airline="Air Canada",
                    cheapest_stops="2 escalas",
                    cheapest_duration="38 h 25 min",
                    cheapest_dep_arr="11:55 - 10:20",
                    is_self_transfer=False,
                    origin_airport="MEX",
                    destination_airport="MXP",
                    best_tab_price=best_price,
                    gl=gl_code,
                    winning_gl=gl_code,
                )

            # Case 1: IT wins lowest absolute price ($15,953 vs MX=$16,201, DE=$16,153)
            prices_case1 = {"MX": (16201.0, 18052.0), "IT": (15953.0, 18052.0), "DE": (16153.0, 18052.0)}
            _scraper_mod.scrape_date_slot = lambda url, pooled_session=None, proxy_url=None, date_range_label="", gl=None: _make_res(  # type: ignore[assignment]
                prices_case1[gl][0], prices_case1[gl][1], gl
            )
            win1 = scrape_date_slot_multi_gl(
                "https://www.google.com/travel/flights/search?tfs=abc",
                gl_pool=("MX", "IT", "DE"),
                date_range_label="2027-09-11 -> 2027-09-27",
                inter_gl_delay=(0.0, 0.0),
            )
            assert win1 is not None
            assert win1.winning_gl == "IT" and win1.cheapest_tab_price == 15953.0
            assert any(
                "[2027-09-11 -> 2027-09-27] multi_gl: MX=$16,201 | IT=$15,953 | DE=$16,153 -> winner=IT ($15,953, Best=$18,052)" in m
                for m in log_records
            ), f"Expected compact multi_gl log line, got: {log_records}"

            # Case 2: Exact tie -> first market in pool (MX) wins
            prices_tie = {"MX": (17753.0, 18500.0), "IT": (17753.0, 18200.0), "DE": (18100.0, 18500.0)}
            _scraper_mod.scrape_date_slot = lambda url, pooled_session=None, proxy_url=None, date_range_label="", gl=None: _make_res(  # type: ignore[assignment]
                prices_tie[gl][0], prices_tie[gl][1], gl
            )
            win2 = scrape_date_slot_multi_gl(
                "https://www.google.com/travel/flights/search?tfs=abc",
                gl_pool=["MX", "IT", "DE", "MX"],  # Also verifies deduplication
                date_range_label="2027-07-31 -> 2027-08-15",
                inter_gl_delay=(0.0, 0.0),
            )
            assert win2 is not None and win2.winning_gl == "MX" and win2.cheapest_tab_price == 17753.0

            # Case 3: 1 of 3 GLs fails -> still returns winner from remaining GLs
            def _partial_fail(url: str, pooled_session: Any = None, proxy_url: Any = None, date_range_label: str = "", gl: Any = None) -> Optional[SlotScrapeResult]:
                if gl == "IT":
                    raise RuntimeError("Transient timeout on IT")
                if gl == "MX":
                    return _make_res(16500.0, 18000.0, "MX")
                return _make_res(16150.0, 17900.0, "DE")

            _scraper_mod.scrape_date_slot = _partial_fail  # type: ignore[assignment]
            win3 = scrape_date_slot_multi_gl(
                "https://www.google.com/travel/flights/search?tfs=abc",
                gl_pool=("MX", "IT", "DE"),
                date_range_label="2027-09-11 -> 2027-09-27",
                inter_gl_delay=(0.0, 0.0),
            )
            assert win3 is not None and win3.winning_gl == "DE" and win3.cheapest_tab_price == 16150.0
        finally:
            _scraper_mod.scrape_date_slot = orig_scrape
            _scraper_mod.logger.removeHandler(handler)
            _scraper_mod.logger.setLevel(prev_level)

        return "Multi-GL IT min + MX tie-break + 1/3 GL fault tolerance OK"

    measure("27. unit_multi_gl_competition", _multi_gl_test)


def bench_28_ram_buffer_neon_sleep_and_flush() -> None:
    """Verify Neon disconnects before Phase 2 scraping (0 DB calls in Phase 2) and Phase 3 flush updates timestamps & GLs."""
    def _ram_buffer_test() -> str:
        import src.runner as _runner_mod

        init_db()
        unique_name = f"__RamBufferTest_{int(time.time() * 1000)}"
        temp_dest_id: Optional[int] = None

        orig_get_proxy_pool = _runner_mod.get_proxy_pool
        orig_session_cls = _runner_mod.PooledPatchrightSession
        orig_multi_gl = _runner_mod.scrape_date_slot_multi_gl
        orig_send_tg = _runner_mod.send_telegram_message

        class _DummySession:
            def __init__(self, proxy_url: Optional[str] = None, headless: bool = True) -> None:
                self.proxy_url = proxy_url

            def start(self) -> "_DummySession":
                return self

            def reset_for_new_destination(self) -> None:
                pass

            def close(self) -> None:
                pass

        phase2_assertions: dict[str, Any] = {}

        try:
            temp_dest_id = create_destination(
                name=unique_name,
                origin="MEX",
                destination="MXP",
                target_price=16500.0,
                gl_pool=["MX", "IT", "DE"],
                is_active=False,
            )
            today = datetime.date.today()
            out_d = (today + datetime.timedelta(days=45)).strftime("%Y-%m-%d")
            ret_d = (today + datetime.timedelta(days=55)).strftime("%Y-%m-%d")
            slot_ids = bulk_create_date_slots(
                temp_dest_id,
                [
                    {
                        "label": format_date_slot_label(out_d, ret_d),
                        "outbound_date": out_d,
                        "return_date": ret_d,
                        "google_flights_url": build_google_flights_url("MEX", "MXP", out_d, ret_d),
                    }
                ],
            )
            slot_id = slot_ids[0]

            _runner_mod.get_proxy_pool = lambda **kwargs: [None]  # type: ignore[assignment]
            _runner_mod.PooledPatchrightSession = _DummySession  # type: ignore[assignment,misc]
            _runner_mod.send_telegram_message = lambda html_text: (True, "OK_MOCK")  # type: ignore[assignment]

            def _mock_multi_gl(url: str, gl_pool: Any = None, pooled_session: Any = None, proxy_url: Any = None, date_range_label: str = "", should_stop: Any = None, **_kwargs: Any) -> SlotScrapeResult:
                phase2_assertions["db_connected_during_scrape"] = is_db_connected()
                phase2_assertions["stats_during_scrape"] = connection_stats()
                return SlotScrapeResult(
                    cheapest_tab_price=15953.0,
                    cheapest_airline="Air Canada",
                    cheapest_stops="2 escalas",
                    cheapest_duration="38 h 25 min",
                    cheapest_dep_arr="11:55 - 10:20",
                    is_self_transfer=False,
                    origin_airport="MEX",
                    destination_airport="MXP",
                    best_tab_price=18052.0,
                    best_airline="Lufthansa",
                    best_stops="1 escala",
                    best_duration="15 h 10 min",
                    best_origin_airport="MEX",
                    best_destination_airport="MXP",
                    gl="IT",
                    winning_gl="IT",
                )

            _runner_mod.scrape_date_slot_multi_gl = _mock_multi_gl  # type: ignore[assignment]

            summary = run_sharded_dispatcher(
                max_slots=1,
                force_all=True,
                slot_id=slot_id,
                shard_index=0,
                total_shards=1,
            )
            assert summary["scraped_ok"] == 1
            assert summary["alerts_sent"] == 1
            assert phase2_assertions.get("db_connected_during_scrape") is False, "DB MUST be disconnected during Phase 2!"
            assert is_db_connected() is False, "DB MUST be disconnected when dispatcher exits!"

            updated_slot = get_date_slot(slot_id)
            assert updated_slot is not None
            assert updated_slot["last_winning_gl"] == "IT"
            assert updated_slot["all_time_low_gl"] == "IT"
            assert float(updated_slot["all_time_low_price"]) == 15953.0
            assert updated_slot["last_checked_at"] is not None

            with get_connection() as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        "SELECT winning_gl, cheapest_tab_price FROM price_snapshots WHERE date_slot_id = %s;",
                        (slot_id,),
                    )
                    snap_row = cur.fetchone()
                    assert snap_row is not None and snap_row["winning_gl"] == "IT"
                    assert float(snap_row["cheapest_tab_price"]) == 15953.0
        finally:
            _runner_mod.get_proxy_pool = orig_get_proxy_pool
            _runner_mod.PooledPatchrightSession = orig_session_cls
            _runner_mod.scrape_date_slot_multi_gl = orig_multi_gl
            _runner_mod.send_telegram_message = orig_send_tg
            if temp_dest_id is not None:
                delete_destination(temp_dest_id)
            close_db_connection()

        return "Phase 1 disconnect + Phase 2 0-DB RAM + Phase 3 flush (winning_gl/ATL_gl) OK"

    measure("28. integration_ram_buffer_flush", _ram_buffer_test)


def bench_29_neon_retry_and_idempotent_flush() -> None:
    """Verify transient Neon SSL OperationalError triggers close+retry and idempotent snapshot insert avoids duplicates."""
    def _neon_retry_test() -> str:
        import psycopg as _psycopg
        import src.db as _db_mod

        init_db()
        unique_name = f"__NeonRetryTest_{int(time.time() * 1000)}"
        temp_dest_id: Optional[int] = None

        orig_get_conn = _db_mod.get_connection
        orig_close_conn = _db_mod.close_db_connection
        orig_sleep = _db_mod.time.sleep

        try:
            temp_dest_id = create_destination(
                name=unique_name,
                origin="MEX",
                destination="MXP",
                target_price=16500.0,
                gl_pool=["MX", "IT", "DE"],
                is_active=False,
            )
            today = datetime.date.today()
            out_d = (today + datetime.timedelta(days=45)).strftime("%Y-%m-%d")
            ret_d = (today + datetime.timedelta(days=55)).strftime("%Y-%m-%d")
            slot_ids = bulk_create_date_slots(
                temp_dest_id,
                [
                    {
                        "label": format_date_slot_label(out_d, ret_d),
                        "outbound_date": out_d,
                        "return_date": ret_d,
                        "google_flights_url": build_google_flights_url("MEX", "MXP", out_d, ret_d),
                    }
                ],
            )
            slot_id = slot_ids[0]
            batch_ts = datetime.datetime.now(datetime.timezone.utc)
            snap_ts = batch_ts - datetime.timedelta(seconds=3)
            ram_item = {
                "date_slot_id": slot_id,
                "destination_id": temp_dest_id,
                "scraped_at": snap_ts,
                "cheapest_tab_price": 15953.0,
                "best_tab_price": 18052.0,
                "cheapest_airline": "Air Canada",
                "cheapest_stops": "2 escalas",
                "cheapest_duration": "38 h 25 min",
                "cheapest_dep_arr": "11:55 - 10:20",
                "origin_airport": "MEX",
                "destination_airport": "MXP",
                "best_airline": "Lufthansa",
                "best_stops": "1 escala",
                "best_duration": "15 h 10 min",
                "best_origin_airport": "MEX",
                "best_destination_airport": "MXP",
                "is_self_transfer": False,
                "winning_gl": "IT",
                "extraction_source": "patchright_dom",
                "raw_top_offers": [],
            }

            close_calls = {"count": 0}
            sleep_delays: list[float] = []
            commit_attempts = {"count": 0}

            class _FlakyCommitConn:
                def __init__(self, inner: Any) -> None:
                    self._inner = inner

                def cursor(self, *args: Any, **kwargs: Any) -> Any:
                    return self._inner.cursor(*args, **kwargs)

                def commit(self) -> None:
                    commit_attempts["count"] += 1
                    if commit_attempts["count"] == 1:
                        # Simulate Neon SSL connection drop right at COMMIT (even after SQL ran)
                        self._inner.rollback()
                        raise _psycopg.OperationalError(
                            "consuming input failed: SSL connection has been closed unexpectedly"
                        )
                    self._inner.commit()

                def rollback(self) -> None:
                    self._inner.rollback()

                def __enter__(self) -> "_FlakyCommitConn":
                    self._inner.__enter__()
                    return self

                def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> Any:
                    return self._inner.__exit__(exc_type, exc_val, exc_tb)

                def __getattr__(self, name: str) -> Any:
                    return getattr(self._inner, name)

            def _wrapped_get_conn(*args: Any, **kwargs: Any) -> Any:
                return _FlakyCommitConn(orig_get_conn(*args, **kwargs))

            def _wrapped_close() -> None:
                close_calls["count"] += 1
                orig_close_conn()

            _db_mod.get_connection = _wrapped_get_conn  # type: ignore[assignment]
            _db_mod.close_db_connection = _wrapped_close  # type: ignore[assignment]
            _db_mod.time.sleep = lambda s: sleep_delays.append(float(s))  # type: ignore[assignment]

            flush_out = flush_shard_results_batch([ram_item], batch_started_at=batch_ts)
            assert flush_out["snapshots_inserted"] == 1
            assert commit_attempts["count"] == 2, f"Expected 2 commit attempts, got {commit_attempts['count']}"
            assert close_calls["count"] >= 1, "close_db_connection() must be called on transient SSL failure"
            assert sleep_delays == [2.0], f"Expected [2.0]s backoff on first retry, got {sleep_delays}"

            # Restore normal get_connection and re-run flush with identical (date_slot_id, scraped_at)
            # to prove idempotent INSERT never creates duplicate price_snapshots even if attempt 1 actually committed.
            _db_mod.get_connection = orig_get_conn
            flush_shard_results_batch([ram_item], batch_started_at=batch_ts)

            with orig_get_conn() as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        "SELECT COUNT(*) AS c FROM price_snapshots WHERE date_slot_id = %s;",
                        (slot_id,),
                    )
                    cnt = int((cur.fetchone() or {}).get("c") or 0)
                    assert cnt == 1, f"Expected exactly 1 idempotent price_snapshot row, got {cnt}"
        finally:
            _db_mod.get_connection = orig_get_conn
            _db_mod.close_db_connection = orig_close_conn
            _db_mod.time.sleep = orig_sleep
            if temp_dest_id is not None:
                delete_destination(temp_dest_id)
            close_db_connection()

        return "SSL OperationalError retry (2s backoff + close) & idempotent snapshot flush OK"

    measure("29. unit_neon_retry_idempotent_flush", _neon_retry_test)


def bench_30_currency_shield_and_line_charts() -> None:
    """Verify strict foreign-currency rejection, Multi-GL outlier filter, curr=MXN URL preservation, and line-only charts."""
    def _currency_and_chart_test() -> str:
        import logging as _logging
        import src.scraper as _scraper_mod
        from src.tfs_builder import CHEAPEST_TFU, normalize_flights_url

        # 1. Parser rejects €784 / 784 € / 784 euros / US$784 / 784 US dollars when expected_currency="MXN"
        bad_cards = [
            ("Desde €784. Vuelo con Iberia. Duración total: 14 h 10 min.", "10:00 – 06:10+1\nIberia\n14 h 10 min\nMEX–MAD\n1 escala\n€784"),
            ("Desde 784 euros. Vuelo con Iberia. Duración total: 14 h 10 min.", "10:00 – 06:10+1\nIberia\n14 h 10 min\nMEX–MAD\n1 escala\n784 €"),
            ("From 784 US dollars. Flight with Iberia. Total duration 14 hr 10 min.", "10:00 AM – 6:10 AM+1\nIberia\n14 hr 10 min\nMEX–MAD\n1 stop\nUS$784"),
            ("Desde 784 dólares. Vuelo con Iberia. Duración total: 14 h 10 min.", "10:00 – 06:10+1\nIberia\n14 h 10 min\nMEX–MAD\n1 escala\n784 USD"),
        ]
        for aria, text in bad_cards:
            assert parse_flight_card_text(aria, text, expected_currency="MXN") is None, f"Must reject foreign card: {aria}"
            assert parse_price_number(text, expected_currency="MXN") is None, f"Must reject foreign price_number: {text}"

        # Accepts valid MXN formats
        ok_cards = [
            ("Desde 15664 pesos mexicanos. Vuelo con Iberia. Duración total: 14 h 10 min.", "10:00 – 06:10+1\nIberia\n14 h 10 min\nMEX–MAD\n1 escala\nMX$15,664", 15664.0),
            ("From 15664 Mexican pesos. Flight with Iberia. Total duration 14 hr 10 min.", "10:00 AM – 6:10 AM+1\nIberia\n14 hr 10 min\nMEX–MAD\n1 stop\n15.664\xa0MXN", 15664.0),
        ]
        for aria, text, exp_p in ok_cards:
            parsed = parse_flight_card_text(aria, text, expected_currency="MXN")
            assert parsed is not None and parsed.price == exp_p, f"Must accept MXN card: {aria}"

        # 2. normalize_flights_url always preserves/injects curr=MXN
        no_curr_url = "https://www.google.com/travel/flights/search?tfs=abc&hl=es"
        norm_url = normalize_flights_url(no_curr_url, tfu=CHEAPEST_TFU, gl="IT")
        assert "curr=MXN" in norm_url and "gl=IT" in norm_url and f"tfu={CHEAPEST_TFU}" in norm_url

        # 3. scrape_date_slot_multi_gl discards 784 outlier vs MX=$15,664 and DE=$15,664 -> picks MX=$15,664
        orig_scrape = _scraper_mod.scrape_date_slot
        log_msgs: list[str] = []

        class _CapHandler(_logging.Handler):
            def emit(self, record: _logging.LogRecord) -> None:
                log_msgs.append(self.format(record))

        h = _CapHandler()
        _scraper_mod.logger.addHandler(h)
        prev_lvl = _scraper_mod.logger.level
        _scraper_mod.logger.setLevel(_logging.WARNING)
        try:
            def _make_res(p: float, b: float, gl_code: str) -> SlotScrapeResult:
                return SlotScrapeResult(
                    cheapest_tab_price=p,
                    cheapest_airline="Iberia",
                    cheapest_stops="1 escala",
                    cheapest_duration="14 h 10 min",
                    cheapest_dep_arr="10:00 - 06:10",
                    is_self_transfer=False,
                    origin_airport="MEX",
                    destination_airport="MAD",
                    best_tab_price=b,
                    gl=gl_code,
                    winning_gl=gl_code,
                )

            mock_prices = {"MX": (15664.0, 16128.0), "IT": (784.0, 809.0), "DE": (15664.0, 16128.0)}
            _scraper_mod.scrape_date_slot = lambda url, pooled_session=None, proxy_url=None, date_range_label="", gl=None: _make_res(  # type: ignore[assignment]
                mock_prices[gl][0], mock_prices[gl][1], gl
            )
            winner = scrape_date_slot_multi_gl(
                "https://www.google.com/travel/flights/search?tfs=abc&curr=MXN",
                gl_pool=("MX", "IT", "DE"),
                date_range_label="2027-08-20 -> 2027-09-06",
                inter_gl_delay=(0.0, 0.0),
            )
            assert winner is not None
            assert winner.winning_gl == "MX" and winner.cheapest_tab_price == 15664.0
            assert any("multi_gl_currency_outlier_rejected" in m for m in log_msgs)
        finally:
            _scraper_mod.scrape_date_slot = orig_scrape
            _scraper_mod.logger.removeHandler(h)
            _scraper_mod.logger.setLevel(prev_lvl)

        # 4. Verify historical charts in app.py use line-only (no lines+markers or markers=True)
        app_src = (ROOT_DIR / "app.py").read_text(encoding="utf-8")
        assert 'mode="lines+markers"' not in app_src, "app.py must not contain mode='lines+markers'"
        assert "markers=True" not in app_src, "app.py must not contain markers=True"
        assert 'mode="lines"' in app_src

        return "Foreign currency rejected + 784 Multi-GL outlier discarded + line-only charts OK"

    measure("30. unit_currency_shield_line_charts", _currency_and_chart_test)


def bench_31_bulk_date_lines_parser() -> None:
    """Verify parse_bulk_date_lines() cleaning, strict validation, dedup, and window classification."""
    def _bulk_date_tests() -> str:
        from src.tfs_builder import CHEAPEST_TFU

        today = datetime.date.today()
        active_out_1 = today + datetime.timedelta(days=30)
        active_ret_1 = active_out_1 + datetime.timedelta(days=7)
        active_out_2 = today + datetime.timedelta(days=60)
        active_ret_2 = active_out_2 + datetime.timedelta(days=10)
        future_out = today + datetime.timedelta(days=380)
        future_ret = future_out + datetime.timedelta(days=14)
        past_out = today - datetime.timedelta(days=5)
        past_ret = today + datetime.timedelta(days=5)

        fmt = "%d/%m/%Y"
        iso = "%Y-%m-%d"

        # 1. Valid round-trip with dirty copy-paste (NBSP, zero-width, tabs, bullets, dashes, blank lines, trailing ,;)
        dirty_rt = (
            f"\r\n"
            f"  - {active_out_1.strftime(fmt)}\u00a0–\u00a0{active_ret_1.strftime(fmt)},  \r\n"
            f"\t•\t{active_out_2.strftime(fmt)}—{active_ret_2.strftime(fmt)};\n"
            f"   \n"
            f"1) {future_out.strftime(fmt)}--{future_ret.strftime(fmt)}\n"
            f"2. {active_out_1.strftime(fmt)}\u200b - {active_ret_1.strftime(fmt)}\n"
        )
        res_rt = parse_bulk_date_lines(dirty_rt, trip_type="round-trip")
        assert len(res_rt["valid_slots"]) == 3, f"Expected 3 valid slots, got {res_rt}"
        assert res_rt["errors"] == [], f"Unexpected errors: {res_rt['errors']}"
        assert res_rt["duplicates_skipped"] == 1
        assert res_rt["valid_slots"][0]["outbound_date"] == active_out_1.strftime(iso)
        assert res_rt["valid_slots"][0]["return_date"] == active_ret_1.strftime(iso)
        assert res_rt["valid_slots"][0]["window_status"] == "ACTIVE_WINDOW"
        assert res_rt["valid_slots"][2]["window_status"] == "FUTURE_RELEASE"

        # Verify URL generation with CHEAPEST_TFU and FilterProfile
        prof = FilterProfile(max_stops=1, seat="economy", adults=1)
        url_rt = build_google_flights_url(
            origin="MEX",
            destination="MAD",
            outbound_date=res_rt["valid_slots"][0]["outbound_date"],
            return_date=res_rt["valid_slots"][0]["return_date"],
            trip_type="round-trip",
            filter_profile=prof,
            tfu=CHEAPEST_TFU,
        )
        assert f"tfu={CHEAPEST_TFU}" in url_rt

        # 2. Valid one-way + rejection of range in one-way + rejection of single date in round-trip
        ow_input = (
            f"* {active_out_1.strftime(fmt)},\n"
            f"{future_out.strftime(fmt)}\n"
            f"{active_out_1.strftime(fmt)} - {active_ret_1.strftime(fmt)}\n"
        )
        res_ow = parse_bulk_date_lines(ow_input, trip_type="one-way")
        assert len(res_ow["valid_slots"]) == 2
        assert res_ow["valid_slots"][0]["return_date"] is None
        assert res_ow["valid_slots"][0]["window_status"] == "ACTIVE_WINDOW"
        assert res_ow["valid_slots"][1]["window_status"] == "FUTURE_RELEASE"
        assert len(res_ow["errors"]) == 1
        assert res_ow["errors"][0]["line_number"] == 3

        res_rt_single = parse_bulk_date_lines(active_out_1.strftime(fmt), trip_type="round-trip")
        assert len(res_rt_single["valid_slots"]) == 0
        assert len(res_rt_single["errors"]) == 1

        # 3. Rejection of invalid formats, impossible calendar dates, return < outbound, and expired dates
        bad_input = (
            "\n"
            "2027-05-01 - 2027-05-15\n"
            "1/5/2027 - 15/5/2027\n"
            "31/02/2027 - 05/03/2027\n"
            f"{active_ret_1.strftime(fmt)} - {active_out_1.strftime(fmt)}\n"
            f"{past_out.strftime(fmt)} - {past_ret.strftime(fmt)}\n"
            "01-05-2027 - 15-05-2027\n"
        )
        res_bad = parse_bulk_date_lines(bad_input, trip_type="round-trip")
        assert len(res_bad["valid_slots"]) == 0
        assert len(res_bad["errors"]) == 6
        assert [e["line_number"] for e in res_bad["errors"]] == [2, 3, 4, 5, 6, 7]

        # 4. Deduplication against existing saved pairs
        existing = {(active_out_1.strftime(iso), active_ret_1.strftime(iso))}
        dup_input = (
            f"{active_out_1.strftime(fmt)} - {active_ret_1.strftime(fmt)}\n"
            f"{active_out_2.strftime(fmt)} - {active_ret_2.strftime(fmt)}\n"
        )
        res_dup = parse_bulk_date_lines(dup_input, trip_type="round-trip", existing_pairs=existing)
        assert len(res_dup["valid_slots"]) == 1
        assert res_dup["duplicates_skipped"] == 1

        return "Dirty copy-paste, one-way/round-trip guards, strict formats, dedup & window status OK"

    measure("31. unit_bulk_date_lines_parser", _bulk_date_tests)


def bench_32_weighted_shard_bin_packing() -> None:
    """Verify weighted shard bin-packing separates heavy corridors/GL pools and remains deterministic."""
    def _weighted_shard_test() -> str:
        heavy_3x5 = {
            "id": 101,
            "name": "Heavy_3x5_5GL",
            "active_slot_count": 10,
            "gl_pool": "MX,IT,DE,ES,US",
            "origin_airports": ["MEX", "NLU", "TLC"],
            "destination_airports": ["NRT", "HND", "KIX", "ITM", "NGO"],
        }
        med_2x5_a = {
            "id": 102,
            "name": "Med_2x5_3GL_A",
            "active_slot_count": 10,
            "gl_pool": "MX,IT,DE",
            "origin_airports": ["MEX", "NLU"],
            "destination_airports": ["LHR", "LGW", "STN", "LTN", "LCY"],
        }
        med_2x5_b = {
            "id": 103,
            "name": "Med_2x5_3GL_B",
            "active_slot_count": 10,
            "gl_pool": "MX,IT,DE",
            "origin": "MEX,NLU",
            "destination": "CDG,ORY,BVA,LBG,XCR",
        }
        light_dests = [
            {"id": 104, "name": "Light_1x1_3GL", "active_slot_count": 8, "gl_pool": "MX,IT,DE", "origin": "MEX", "destination": "MAD"},
            {"id": 105, "name": "Light_1x1_2GL", "active_slot_count": 6, "gl_pool": "MX,IT", "origin": "MEX", "destination": "BCN"},
            {"id": 106, "name": "Light_1x1_1GL", "active_slot_count": 5, "gl": "MX", "origin": "MEX", "destination": "CUN"},
            {"id": 107, "name": "Minimal_A", "active_slot_count": 4},
            {"id": 108, "name": "Minimal_B", "active_slot_count": 3},
            {"id": 109, "name": "Minimal_C", "active_slot_count": 2},
        ]
        dests = [heavy_3x5, med_2x5_a, med_2x5_b, *light_dests]

        assert estimate_destination_shard_weight(heavy_3x5) == 61.0
        assert estimate_destination_shard_weight(med_2x5_a) == 33.6
        assert estimate_destination_shard_weight(med_2x5_b) == 33.6
        assert estimate_destination_shard_weight({"id": 107, "active_slot_count": 4}) == 4.0

        shards = partition_destinations_into_shards(dests, total_shards=6)
        shard_ids = [[int(d["id"]) for d in bucket] for bucket in shards]
        flat_ids = [did for bucket in shard_ids for did in bucket]

        assert len(flat_ids) == len(dests)
        assert len(set(flat_ids)) == len(dests)
        assert set(flat_ids) == {int(d["id"]) for d in dests}

        heavy_shards = [idx for idx, ids in enumerate(shard_ids) if 101 in ids or 102 in ids or 103 in ids]
        assert len(heavy_shards) == 3, f"Heavy corridors should be isolated in 3 distinct shards: {shard_ids}"

        idx_101 = next(idx for idx, ids in enumerate(shard_ids) if 101 in ids)
        assert shard_ids[idx_101] == [101], f"Heaviest shard should not receive extra destinations: {shard_ids}"

        reversed_shards = partition_destinations_into_shards(list(reversed(dests)), total_shards=6)
        assert [[int(d["id"]) for d in b] for b in reversed_shards] == shard_ids

        loads = [round(sum(estimate_destination_shard_weight(d) for d in b), 2) for b in shards]
        return f"6 shards disjoint & deterministic; weights={loads}"

    measure("32. unit_weighted_shard_bin_packing", _weighted_shard_test)


def bench_33_flush_shard_skips_stale_deleted_slots() -> None:
    """Verify flush_shard_results_batch skips deleted date_slots without aborting valid slots."""
    def _stale_flush_test() -> str:
        import datetime as _dt
        import src.db as _db_mod

        existing_slot_ids = {2001, 2002}
        inserted_snapshots: list[int] = []
        updated_slots: list[int] = []
        touched_failed_ids: list[int] = []
        saw_key_share_lock = False
        saw_values_insert = False
        committed = False

        class _FakeCursor:
            def __init__(self) -> None:
                self._rows: list[dict[str, int]] = []

            def execute(self, query: Any, params: Any = None) -> None:
                nonlocal saw_key_share_lock, touched_failed_ids
                sql = str(query)
                if "FOR KEY SHARE" in sql and "FROM date_slots" in sql:
                    saw_key_share_lock = True
                    ids = [int(x) for x in (params[0] if params else [])]
                    self._rows = [{"id": sid} for sid in ids if sid in existing_slot_ids]
                elif "UPDATE date_slots SET last_checked_at" in sql and "ANY(%s)" in sql:
                    ids = [int(x) for x in (params[1] if params else [])]
                    for sid in ids:
                        if sid not in existing_slot_ids:
                            raise RuntimeError(f"ForeignKeyViolation: missing date_slot {sid}")
                    touched_failed_ids.extend(ids)

            def executemany(self, query: Any, params_seq: Any) -> None:
                nonlocal saw_values_insert
                sql = str(query)
                if "INSERT INTO price_snapshots" in sql:
                    if "VALUES (" in sql and "WHERE EXISTS" not in sql:
                        saw_values_insert = True
                    for row in params_seq:
                        sid = int(row[0])
                        if sid not in existing_slot_ids:
                            raise RuntimeError(f"ForeignKeyViolation: price_snapshots_date_slot_id_fkey ({sid})")
                        inserted_snapshots.append(sid)
                elif "UPDATE date_slots" in sql:
                    for row in params_seq:
                        sid = int(row[-1])
                        if sid not in existing_slot_ids:
                            raise RuntimeError(f"Missing date_slot {sid}")
                        updated_slots.append(sid)

            def fetchall(self) -> list[dict[str, int]]:
                return list(self._rows)

            def __enter__(self) -> "_FakeCursor":
                return self

            def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
                return None

        class _FakeConn:
            def cursor(self, *args: Any, **kwargs: Any) -> _FakeCursor:
                return _FakeCursor()

            def commit(self) -> None:
                nonlocal committed
                committed = True

            def rollback(self) -> None:
                return None

            def __enter__(self) -> "_FakeConn":
                return self

            def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
                return None

        orig_get_conn = _db_mod.get_connection
        try:
            _db_mod.get_connection = lambda *a, **kw: _FakeConn()  # type: ignore[assignment]
            now_ts = _dt.datetime(2026, 4, 10, 12, 0, tzinfo=_dt.timezone.utc)
            ram_results = [
                {
                    "date_slot_id": 1001,
                    "destination_id": 10,
                    "scraped_at": now_ts,
                    "cheapest_tab_price": 12500.0,
                    "best_tab_price": 13500.0,
                    "winning_gl": "MX",
                },
                {
                    "date_slot_id": 2001,
                    "destination_id": 20,
                    "scraped_at": now_ts,
                    "cheapest_tab_price": 14500.0,
                    "best_tab_price": 15200.0,
                    "winning_gl": "IT",
                },
            ]
            flush_out = flush_shard_results_batch(
                ram_results=ram_results,
                batch_started_at=now_ts,
                failed_slot_ids=[1002, 2002],
            )
            assert saw_key_share_lock, "Expected SELECT ... FOR KEY SHARE on date_slots"
            assert saw_values_insert, "Expected standard INSERT INTO price_snapshots ... VALUES (...)"
            assert committed, "Expected transaction commit"
            assert flush_out["skipped_stale"] == 2, f"Expected skipped_stale=2, got {flush_out}"
            assert flush_out["stale_slot_ids"] == [1001, 1002], f"Unexpected stale_slot_ids: {flush_out}"
            assert flush_out["snapshots_inserted"] == 1
            assert flush_out["slots_updated"] == 1
            assert flush_out["failed_touched"] == 1
            assert inserted_snapshots == [2001]
            assert updated_slots == [2001]
            assert touched_failed_ids == [2002]
        finally:
            _db_mod.get_connection = orig_get_conn

        return "Stale deleted slots (1001,1002) skipped; valid slots (2001,2002) flushed atomically"

    measure("33. unit_flush_skips_stale_slots", _stale_flush_test)


def bench_34_runner_escalation_skips_duplicate_direct_route() -> None:
    """Verify runner escalation skips (tier2_direct, direct) when slot already ran on direct."""
    def _escalation_dedup_test() -> str:
        import datetime as _dt
        import src.runner as _runner_mod

        breaker = _runner_mod.ProxyCircuitBreaker(max_consecutive_failures=3)
        chain_with_t3 = ["socks5://127.0.0.1:40000", None, "http://user:pass@1.2.3.4:8080"]
        failed_direct = _runner_mod._effective_route_key(None)

        nxt_idx, nxt_ch, ok_adv = _runner_mod._select_next_escalation_channel(
            channel_chain=chain_with_t3,
            current_pos=0,
            breaker=breaker,
            failed_route=failed_direct,
        )
        assert ok_adv and nxt_idx == 2 and nxt_ch == chain_with_t3[2], (
            f"Expected skip of index 1 (direct) to index 2, got {(nxt_idx, nxt_ch, ok_adv)}"
        )

        chain_warp_direct_only = ["socks5://127.0.0.1:40000", None]
        nxt_idx2, nxt_ch2, ok_adv2 = _runner_mod._select_next_escalation_channel(
            channel_chain=chain_warp_direct_only,
            current_pos=0,
            breaker=breaker,
            failed_route=failed_direct,
        )
        assert not ok_adv2 and nxt_ch2 is None, (
            f"Expected no escalation when only direct remains, got {(nxt_idx2, nxt_ch2, ok_adv2)}"
        )

        scrape_calls: list[Optional[str]] = []
        flushed_payloads: list[dict[str, Any]] = []

        class _FakeSession:
            def __init__(self, proxy_url: Optional[str] = None) -> None:
                self.proxy_url = proxy_url

            def start(self) -> "_FakeSession":
                return self

            def reset_for_new_destination(self) -> None:
                return None

            def close(self) -> None:
                return None

        def _fake_scrape(**kwargs: Any) -> None:
            sess = kwargs.get("pooled_session")
            scrape_calls.append(kwargs.get("proxy_url"))
            if sess is not None:
                sess.proxy_url = None
            return None

        def _fake_fetch_pkg(*args: Any, **kwargs: Any) -> dict[str, Any]:
            return {
                "batch_started_at": _dt.datetime(2026, 4, 10, 12, 0, tzinfo=_dt.timezone.utc),
                "total_active_destinations": 1,
                "assigned_destinations": [
                    {"id": 1, "name": "Test Dest", "origin": "MEX", "destination": "MAD", "gl": "MX", "gl_pool": "MX"}
                ],
                "due_slots": [
                    {
                        "id": 501,
                        "destination_id": 1,
                        "destination_name": "Test Dest",
                        "origin": "MEX",
                        "destination": "MAD",
                        "gl": "MX",
                        "gl_pool": "MX",
                        "label": "Test Slot",
                        "outbound_date": "2026-09-01",
                        "return_date": "2026-09-15",
                        "google_flights_url": "https://www.google.com/travel/flights?q=test",
                    }
                ],
            }

        def _fake_flush(*, ram_results: Any, batch_started_at: Any, failed_slot_ids: Any = None) -> dict[str, Any]:
            flushed_payloads.append(
                {"ram_results": list(ram_results), "failed_slot_ids": list(failed_slot_ids or [])}
            )
            return {
                "snapshots_inserted": 0,
                "slots_updated": 0,
                "failed_touched": len(failed_slot_ids or []),
                "skipped_stale": 0,
                "stale_slot_ids": [],
            }

        orig_attrs = {
            "init_db": _runner_mod.init_db,
            "fetch_shard_due_work_package": _runner_mod.fetch_shard_due_work_package,
            "close_db_connection": _runner_mod.close_db_connection,
            "get_proxy_pool": _runner_mod.get_proxy_pool,
            "PooledPatchrightSession": _runner_mod.PooledPatchrightSession,
            "scrape_date_slot_multi_gl": _runner_mod.scrape_date_slot_multi_gl,
            "flush_shard_results_batch": _runner_mod.flush_shard_results_batch,
        }
        try:
            _runner_mod.init_db = lambda *a, **kw: None  # type: ignore[assignment]
            _runner_mod.fetch_shard_due_work_package = _fake_fetch_pkg  # type: ignore[assignment]
            _runner_mod.close_db_connection = lambda *a, **kw: None  # type: ignore[assignment]
            _runner_mod.get_proxy_pool = lambda *a, **kw: ["socks5://127.0.0.1:40000", None]  # type: ignore[assignment]
            _runner_mod.PooledPatchrightSession = _FakeSession  # type: ignore[assignment,misc]
            _runner_mod.scrape_date_slot_multi_gl = _fake_scrape  # type: ignore[assignment]
            _runner_mod.flush_shard_results_batch = _fake_flush  # type: ignore[assignment]

            summary = _runner_mod.run_sharded_dispatcher(shard_index=0, total_shards=1)
            assert len(scrape_calls) == 1, f"Expected 1 scrape attempt (no duplicate direct pass), got {scrape_calls}"
            assert summary["failed"] == 1
            assert flushed_payloads and flushed_payloads[0]["failed_slot_ids"] == [501]
        finally:
            for k, v in orig_attrs.items():
                setattr(_runner_mod, k, v)

        return "Escalation skips duplicate (tier2_direct, direct) after in-place fallback"

    measure("34. unit_runner_skip_dup_direct_esc", _escalation_dedup_test)


def bench_35_tfs_time_windows_and_regreso_ui() -> None:
    """Verify tfs protobuf time-window wire encoding, edge cases, and Regreso UI labels."""
    def _tfs_time_test() -> str:
        from src.tfs_builder import resolve_slot_google_flights_url

        def _decode_slices(tfs_b64: str) -> list[list[tuple[int, int, Any]]]:
            pad = "=" * ((4 - len(tfs_b64) % 4) % 4)
            raw = base64.urlsafe_b64decode(tfs_b64 + pad)
            top = _parse_protobuf_fields(raw)
            return [_parse_protobuf_fields(val) for fnum, wt, val in top if fnum == 3 and wt == 2]

        def _time_fields(slice_fields: list[tuple[int, int, Any]]) -> dict[int, tuple[int, int]]:
            return {fnum: (wt, int(val)) for fnum, wt, val in slice_fields if fnum in (8, 9, 10, 11)}

        # 1. Outbound 17..21 (Salida) + Return 8..14 (Regreso)
        prof_both = FilterProfile(
            dep_start_hour=17,
            dep_end_hour=21,
            ret_dep_start_hour=8,
            ret_dep_end_hour=14,
        )
        tfs_both = encode_tfs_protobuf("MEX", "GUA", "2027-02-10", "2027-02-17", "round-trip", prof_both)
        slices_both = _decode_slices(tfs_both)
        assert len(slices_both) == 2
        assert _time_fields(slices_both[0]) == {8: (0, 17), 9: (0, 20), 10: (0, 0), 11: (0, 23)}
        assert _time_fields(slices_both[1]) == {8: (0, 8), 9: (0, 13), 10: (0, 0), 11: (0, 23)}

        # 2. Full range 0..24 emits no time fields
        tfs_full = encode_tfs_protobuf("MEX", "GUA", "2027-02-10", "2027-02-17", "round-trip", FilterProfile())
        slices_full = _decode_slices(tfs_full)
        assert len(slices_full) == 2
        assert _time_fields(slices_full[0]) == {}
        assert _time_fields(slices_full[1]) == {}

        # 3. Lower bound only (17..24) on outbound only
        tfs_low = encode_tfs_protobuf(
            "MEX", "GUA", "2027-02-10", "2027-02-17", "round-trip",
            FilterProfile(dep_start_hour=17, dep_end_hour=24),
        )
        slices_low = _decode_slices(tfs_low)
        assert _time_fields(slices_low[0]) == {8: (0, 17), 9: (0, 23), 10: (0, 0), 11: (0, 23)}
        assert _time_fields(slices_low[1]) == {}

        # 4. Upper bound only (0..14)
        tfs_high = encode_tfs_protobuf(
            "MEX", "GUA", "2027-02-10", "2027-02-17", "round-trip",
            FilterProfile(dep_start_hour=0, dep_end_hour=14),
        )
        slices_high = _decode_slices(tfs_high)
        assert _time_fields(slices_high[0]) == {8: (0, 0), 9: (0, 13), 10: (0, 0), 11: (0, 23)}
        assert _time_fields(slices_high[1]) == {}

        # 5. Upper bound 23 (17..23) -> field 9 = 22
        tfs_23 = encode_tfs_protobuf(
            "MEX", "GUA", "2027-02-10", "2027-02-17", "round-trip",
            FilterProfile(dep_start_hour=17, dep_end_hour=23),
        )
        slices_23 = _decode_slices(tfs_23)
        assert _time_fields(slices_23[0]) == {8: (0, 17), 9: (0, 22), 10: (0, 0), 11: (0, 23)}

        # 6. One-way ignores ret_dep_* cleanly
        tfs_ow = encode_tfs_protobuf(
            "MEX", "GUA", "2027-02-10", None, "one-way",
            FilterProfile(dep_start_hour=17, dep_end_hour=21, ret_dep_start_hour=8, ret_dep_end_hour=14),
        )
        slices_ow = _decode_slices(tfs_ow)
        assert len(slices_ow) == 1
        assert _time_fields(slices_ow[0]) == {8: (0, 17), 9: (0, 20), 10: (0, 0), 11: (0, 23)}

        # 7. Backwards compatibility for legacy 0..23 DB rows & partial dict independence
        legacy_unfiltered = FilterProfile.from_dict(
            {"dep_start_hour": 0, "dep_end_hour": 23, "ret_dep_start_hour": 0, "ret_dep_end_hour": 23}
        )
        assert (legacy_unfiltered.dep_start_hour, legacy_unfiltered.dep_end_hour) == (0, 24)
        assert (legacy_unfiltered.ret_dep_start_hour, legacy_unfiltered.ret_dep_end_hour) == (0, 24)

        partial_dep = FilterProfile.from_dict({"dep_start_hour": 17, "dep_end_hour": 21})
        assert (partial_dep.dep_start_hour, partial_dep.dep_end_hour) == (17, 21)
        assert (partial_dep.ret_dep_start_hour, partial_dep.ret_dep_end_hour) == (0, 24)

        # 8. resolve_slot_google_flights_url refreshes stale URLs and preserves test stubs
        stale_url = build_google_flights_url("MEX", "GUA", "2027-02-10", "2027-02-17", "round-trip")
        refreshed_url = resolve_slot_google_flights_url(
            {
                "origin": "MEX",
                "destination_code": "GUA",
                "outbound_date": "2027-02-10",
                "return_date": "2027-02-17",
                "google_flights_url": stale_url,
                "filter_config": prof_both.to_dict(),
            }
        )
        assert refreshed_url != stale_url
        assert "tfs=" in refreshed_url
        stub_url = "https://www.google.com/travel/flights?tfs=abc&hl=es"
        assert (
            resolve_slot_google_flights_url(
                {
                    "origin": "MEX",
                    "destination_code": "GUA",
                    "outbound_date": "2027-02-10",
                    "return_date": "2027-02-17",
                    "google_flights_url": stub_url,
                    "filter_config": prof_both.to_dict(),
                }
            )
            == stub_url
        )

        # 9. Verify app.py uses Regreso instead of Llegada for the return filter
        app_src = (ROOT_DIR / "app.py").read_text(encoding="utf-8")
        assert '"Hora de llegada"' not in app_src, "app.py must not label return filter as Hora de llegada"
        assert '"Hora de regreso"' in app_src, "app.py must label return filter as Hora de regreso"
        assert "Regreso:" in app_src, "app.py banner must display Regreso pill"
        assert "ret_dep_start_hour=ret_dep_window[0]" in app_src
        assert "ret_dep_end_hour=ret_dep_window[1]" in app_src

        return "Protobuf 8/9/10/11 + 0..24 edges + legacy compat + Regreso UI OK"

    measure("35. unit_tfs_time_windows_regreso", _tfs_time_test)


def bench_36_dynamic_shard_plan_and_github_output() -> None:
    """Verify dynamic weight-based shard planning, caps, overrides, bin-packing coverage, and GITHUB_OUTPUT."""
    def _dynamic_shard_test() -> str:
        empty_plan = compute_dynamic_shard_plan([])
        assert empty_plan["total_shards"] == 0
        assert empty_plan["matrix"] == []
        assert empty_plan["active_dests"] == 0
        assert empty_plan["total_due_slots"] == 0

        zero_due_plan = compute_dynamic_shard_plan([
            ({"id": 1, "active_slot_count": 10, "gl_pool": "MX,IT,DE"}, []),
        ])
        assert zero_due_plan["total_shards"] == 0
        assert zero_due_plan["matrix"] == []

        heavy_dest = {
            "id": 101,
            "name": "Heavy_3x5_5GL",
            "active_slot_count": 10,
            "gl_pool": "MX,IT,DE,ES,US",
            "origin_airports": ["MEX", "NLU", "TLC"],
            "destination_airports": ["NRT", "HND", "KIX", "ITM", "NGO"],
        }
        assert estimate_destination_shard_weight(heavy_dest) == 61.0
        single_heavy_plan = compute_dynamic_shard_plan([(heavy_dest, [{"id": i} for i in range(10)])])
        assert single_heavy_plan["total_shards"] == 1
        assert single_heavy_plan["matrix"] == [0]
        assert single_heavy_plan["total_weight"] == 61.0

        dests_24 = [
            {
                "id": 200 + i,
                "active_slot_count": 15,
                "gl_pool": "MX,IT,DE",
                "origin": "MEX",
                "destination": "MAD",
            }
            for i in range(23)
        ] + [
            {
                "id": 223,
                "active_slot_count": 83,
                "gl": "MX",
                "origin": "MEX",
                "destination": "CUN",
            }
        ]
        dests_24_with_slots = [(d, [{"id": j} for j in range(d["active_slot_count"])]) for d in dests_24]
        plan_24 = compute_dynamic_shard_plan(dests_24_with_slots, target_weight=110.0, max_shards=12)
        assert plan_24["total_weight"] == 1118.0
        assert plan_24["total_shards"] == 11
        assert plan_24["matrix"] == list(range(11))

        extreme_dests = [
            (
                {
                    "id": 300 + i,
                    "active_slot_count": 50,
                    "gl_pool": "MX,IT,DE,ES",
                    "origin": "MEX",
                    "destination": "MAD",
                },
                [{"id": j} for j in range(50)],
            )
            for i in range(30)
        ]
        extreme_plan = compute_dynamic_shard_plan(extreme_dests, target_weight=110.0, max_shards=12)
        assert extreme_plan["total_weight"] >= 5000.0
        assert extreme_plan["total_shards"] == 12
        assert extreme_plan["matrix"] == list(range(12))

        override_5 = compute_dynamic_shard_plan(dests_24_with_slots, max_shards=12, total_shards_override=5)
        assert override_5["total_shards"] == 5
        assert override_5["matrix"] == [0, 1, 2, 3, 4]

        override_20 = compute_dynamic_shard_plan(dests_24_with_slots, max_shards=12, total_shards_override=20)
        assert override_20["total_shards"] == 12
        assert override_20["matrix"] == list(range(12))

        shards = partition_destinations_into_shards(dests_24, total_shards=plan_24["total_shards"])
        shard_ids = [[int(d["id"]) for d in bucket] for bucket in shards]
        flat_ids = [did for bucket in shard_ids for did in bucket]
        assert len(flat_ids) == len(dests_24)
        assert len(set(flat_ids)) == len(dests_24)
        assert set(flat_ids) == {int(d["id"]) for d in dests_24}

        with tempfile.TemporaryDirectory() as tmpdir:
            out_file = os.path.join(tmpdir, "github_output.txt")
            write_shard_plan_github_output(plan_24, out_file)
            with open(out_file, "r", encoding="utf-8") as fh:
                content = fh.read()
            kv = dict(line.split("=", 1) for line in content.strip().splitlines())
            assert kv["total_shards"] == "11"
            assert kv["matrix"] == "[0,1,2,3,4,5,6,7,8,9,10]"
            assert json.loads(kv["matrix"]) == list(range(11))

        return "empty=0, single_heavy=1, 24dests=11, extreme=12, overrides=5/12, github_output OK"

    measure("36. unit_dynamic_shard_plan_and_output", _dynamic_shard_test)


def bench_37_runner_soft_budget_and_signal_flush() -> None:
    """Verify soft budget expiration, SIGTERM/SIGINT handler restoration, and multi-GL should_stop."""
    def _resilience_budget_and_signal_test() -> str:
        import datetime as _dt
        import signal as _sig
        import src.runner as _runner_mod
        import src.scraper as _scraper_mod

        def _make_offer(price: float, gl_code: str = "MX") -> SlotScrapeResult:
            return SlotScrapeResult(
                cheapest_tab_price=price,
                cheapest_airline="TestAir",
                cheapest_stops="1 escala",
                cheapest_duration="12 h 00 min",
                cheapest_dep_arr="10:00 - 22:00",
                is_self_transfer=False,
                origin_airport="MEX",
                destination_airport="MAD",
                best_tab_price=price + 100.0,
                gl=gl_code,
                winning_gl=gl_code,
            )

        class _FakeSession:
            def __init__(
                self,
                proxy_url: Optional[str] = None,
                warp_proxy_url: Optional[str] = None,
            ) -> None:
                self.proxy_url = proxy_url
                self._warp_proxy_url = warp_proxy_url

            def start(self) -> "_FakeSession":
                return self

            def reset_for_new_destination(self) -> None:
                return None

            def close(self) -> None:
                return None

        def _make_pkg(slot_ids: list[int]) -> dict[str, Any]:
            return {
                "batch_started_at": _dt.datetime(2026, 4, 15, 12, 0, tzinfo=_dt.timezone.utc),
                "total_active_destinations": 1,
                "assigned_destinations": [
                    {"id": 1, "name": "Madrid", "origin": "MEX", "destination": "MAD", "gl": "MX", "gl_pool": "MX,IT,DE"}
                ],
                "due_slots": [
                    {
                        "id": sid,
                        "destination_id": 1,
                        "destination_name": "Madrid",
                        "origin": "MEX",
                        "destination": "MAD",
                        "gl": "MX",
                        "gl_pool": "MX,IT,DE",
                        "label": f"Slot-{sid}",
                        "outbound_date": "2026-10-01",
                        "return_date": "2026-10-15",
                        "google_flights_url": f"https://www.google.com/travel/flights?q=slot{sid}",
                    }
                    for sid in slot_ids
                ],
            }

        orig_runner = {
            "init_db": _runner_mod.init_db,
            "fetch_shard_due_work_package": _runner_mod.fetch_shard_due_work_package,
            "close_db_connection": _runner_mod.close_db_connection,
            "get_proxy_pool": _runner_mod.get_proxy_pool,
            "PooledPatchrightSession": _runner_mod.PooledPatchrightSession,
            "scrape_date_slot_multi_gl": _runner_mod.scrape_date_slot_multi_gl,
            "flush_shard_results_batch": _runner_mod.flush_shard_results_batch,
            "evaluate_slot_alert_triggers": _runner_mod.evaluate_slot_alert_triggers,
            "monotonic": _runner_mod.time.monotonic,
            "sleep": _runner_mod.time.sleep,
        }
        orig_scraper_fn = _scraper_mod.scrape_date_slot

        try:
            # Subcase A: soft_budget_seconds expires after slot 1 of 3
            clock_val = [1000.0]
            flushed_a: list[dict[str, Any]] = []
            scraped_urls_a: list[str] = []

            def _fake_monotonic_a() -> float:
                return clock_val[0]

            def _fake_scrape_a(**kwargs: Any) -> Optional[SlotScrapeResult]:
                scraped_urls_a.append(str(kwargs.get("url")))
                clock_val[0] += 15.0
                return _make_offer(12000.0, "MX")

            def _fake_flush_a(*, ram_results: Any, batch_started_at: Any, failed_slot_ids: Any = None) -> dict[str, Any]:
                flushed_a.append(
                    {"ram_results": list(ram_results), "failed_slot_ids": list(failed_slot_ids or [])}
                )
                return {
                    "snapshots_inserted": len(ram_results),
                    "slots_updated": len(ram_results),
                    "failed_touched": len(failed_slot_ids or []),
                    "skipped_stale": 0,
                    "stale_slot_ids": [],
                }

            _runner_mod.init_db = lambda *a, **kw: None  # type: ignore[assignment]
            _runner_mod.fetch_shard_due_work_package = lambda *a, **kw: _make_pkg([101, 102, 103])  # type: ignore[assignment]
            _runner_mod.close_db_connection = lambda *a, **kw: None  # type: ignore[assignment]
            _runner_mod.get_proxy_pool = lambda *a, **kw: [None]  # type: ignore[assignment]
            _runner_mod.PooledPatchrightSession = _FakeSession  # type: ignore[assignment,misc]
            _runner_mod.scrape_date_slot_multi_gl = _fake_scrape_a  # type: ignore[assignment]
            _runner_mod.flush_shard_results_batch = _fake_flush_a  # type: ignore[assignment]
            _runner_mod.evaluate_slot_alert_triggers = lambda *a, **kw: None  # type: ignore[assignment]
            _runner_mod.time.monotonic = _fake_monotonic_a  # type: ignore[assignment]
            _runner_mod.time.sleep = lambda *_a, **_kw: None  # type: ignore[assignment]

            summary_a = _runner_mod.run_sharded_dispatcher(
                shard_index=0,
                total_shards=1,
                soft_budget_seconds=10,
            )
            assert summary_a["interrupted"] is True, f"Expected interrupted=True, got {summary_a}"
            assert summary_a["scraped_ok"] == 1, f"Expected scraped_ok=1, got {summary_a}"
            assert summary_a["deferred"] == 2, f"Expected deferred=2, got {summary_a}"
            assert len(scraped_urls_a) == 1, f"Expected 1 scraped slot, got {scraped_urls_a}"
            assert len(flushed_a) == 1 and [r["date_slot_id"] for r in flushed_a[0]["ram_results"]] == [101], (
                f"Expected flush of slot 101 only, got {flushed_a}"
            )

            # Subcase B1: scrape_date_slot_multi_gl honors should_stop between GLs
            gl_calls: list[str] = []
            stop_flag = [False]

            def _fake_single_gl(url: str, pooled_session: Any = None, proxy_url: Any = None, date_range_label: str = "", gl: str = "MX") -> Optional[SlotScrapeResult]:
                gl_calls.append(gl)
                stop_flag[0] = True
                return _make_offer(11500.0, gl)

            _scraper_mod.scrape_date_slot = _fake_single_gl  # type: ignore[assignment]
            multi_res = _scraper_mod.scrape_date_slot_multi_gl(
                url="https://www.google.com/travel/flights?q=test",
                gl_pool=["MX", "IT", "DE"],
                pooled_session=_FakeSession(),  # type: ignore[arg-type]
                inter_gl_delay=(0.0, 0.0),
                should_stop=lambda: stop_flag[0],
            )
            assert multi_res is not None and multi_res.winning_gl == "MX", f"Expected MX partial winner, got {multi_res}"
            assert gl_calls == ["MX"], f"Expected only MX before should_stop, got {gl_calls}"

            # Subcase B2: signal handler in run_sharded_dispatcher sets stop flag, flushes, and restores handlers
            clock_val[0] = 2000.0
            flushed_b: list[dict[str, Any]] = []
            scraped_urls_b: list[str] = []
            should_stop_seen_true = [False]
            orig_sigterm = _sig.getsignal(_sig.SIGTERM)
            orig_sigint = _sig.getsignal(_sig.SIGINT)

            def _fake_scrape_b(**kwargs: Any) -> Optional[SlotScrapeResult]:
                scraped_urls_b.append(str(kwargs.get("url")))
                handler = _sig.getsignal(_sig.SIGTERM)
                assert callable(handler), "Expected SIGTERM handler installed"
                handler(_sig.SIGTERM, None)
                cb = kwargs.get("should_stop")
                if callable(cb) and cb():
                    should_stop_seen_true[0] = True
                return _make_offer(13000.0, "MX")

            def _fake_flush_b(*, ram_results: Any, batch_started_at: Any, failed_slot_ids: Any = None) -> dict[str, Any]:
                flushed_b.append(
                    {"ram_results": list(ram_results), "failed_slot_ids": list(failed_slot_ids or [])}
                )
                return {
                    "snapshots_inserted": len(ram_results),
                    "slots_updated": len(ram_results),
                    "failed_touched": len(failed_slot_ids or []),
                    "skipped_stale": 0,
                    "stale_slot_ids": [],
                }

            _runner_mod.scrape_date_slot_multi_gl = _fake_scrape_b  # type: ignore[assignment]
            _runner_mod.flush_shard_results_batch = _fake_flush_b  # type: ignore[assignment]

            summary_b = _runner_mod.run_sharded_dispatcher(
                shard_index=0,
                total_shards=1,
                soft_budget_seconds=2100,
            )
            assert summary_b["interrupted"] is True, f"Expected interrupted=True on signal, got {summary_b}"
            assert should_stop_seen_true[0] is True, "Expected should_stop() to turn True after signal"
            assert len(scraped_urls_b) == 1, f"Expected 1 slot scraped before signal exit, got {scraped_urls_b}"
            assert len(flushed_b) == 1 and [r["date_slot_id"] for r in flushed_b[0]["ram_results"]] == [101]
            assert _sig.getsignal(_sig.SIGTERM) is orig_sigterm, "SIGTERM handler not restored"
            assert _sig.getsignal(_sig.SIGINT) is orig_sigint, "SIGINT handler not restored"
        finally:
            _scraper_mod.scrape_date_slot = orig_scraper_fn  # type: ignore[assignment]
            _runner_mod.time.monotonic = orig_runner["monotonic"]  # type: ignore[assignment]
            _runner_mod.time.sleep = orig_runner["sleep"]  # type: ignore[assignment]
            for k in (
                "init_db",
                "fetch_shard_due_work_package",
                "close_db_connection",
                "get_proxy_pool",
                "PooledPatchrightSession",
                "scrape_date_slot_multi_gl",
                "flush_shard_results_batch",
                "evaluate_slot_alert_triggers",
            ):
                setattr(_runner_mod, k, orig_runner[k])

        return "soft_budget=1/3 flushed, multi_gl should_stop=MX only, SIGTERM restored & flushed"

    measure("37. unit_runner_soft_budget_signal", _resilience_budget_and_signal_test)


def bench_38_runner_destination_circuit_breaker() -> None:
    """Verify per-destination circuit breaker skips remaining slots after 3 final-route failures."""
    def _dest_circuit_breaker_test() -> str:
        import datetime as _dt
        import src.runner as _runner_mod

        class _FakeSession:
            def __init__(
                self,
                proxy_url: Optional[str] = None,
                warp_proxy_url: Optional[str] = None,
            ) -> None:
                self.proxy_url = proxy_url
                self._warp_proxy_url = warp_proxy_url

            def start(self) -> "_FakeSession":
                return self

            def reset_for_new_destination(self) -> None:
                return None

            def close(self) -> None:
                return None

        bad_slots = [
            {
                "id": 1000 + i,
                "destination_id": 10,
                "destination_name": "BadDest",
                "origin": "MEX",
                "destination": "ZZZ",
                "gl": "MX",
                "gl_pool": "MX",
                "label": f"Bad-{i}",
                "outbound_date": f"2026-11-0{i}",
                "return_date": f"2026-11-1{i}",
                "google_flights_url": f"https://www.google.com/travel/flights?q=bad{i}",
            }
            for i in range(1, 7)
        ]
        good_slots = [
            {
                "id": 2000 + i,
                "destination_id": 20,
                "destination_name": "GoodDest",
                "origin": "MEX",
                "destination": "MAD",
                "gl": "MX",
                "gl_pool": "MX",
                "label": f"Good-{i}",
                "outbound_date": f"2026-12-0{i}",
                "return_date": f"2026-12-1{i}",
                "google_flights_url": f"https://www.google.com/travel/flights?q=good{i}",
            }
            for i in range(1, 3)
        ]

        def _fake_fetch_pkg(*args: Any, **kwargs: Any) -> dict[str, Any]:
            return {
                "batch_started_at": _dt.datetime(2026, 4, 15, 12, 0, tzinfo=_dt.timezone.utc),
                "total_active_destinations": 2,
                "assigned_destinations": [
                    {"id": 10, "name": "BadDest", "origin": "MEX", "destination": "ZZZ", "gl": "MX", "gl_pool": "MX"},
                    {"id": 20, "name": "GoodDest", "origin": "MEX", "destination": "MAD", "gl": "MX", "gl_pool": "MX"},
                ],
                "due_slots": bad_slots + good_slots,
            }

        attempted_urls: list[str] = []
        flushed_payloads: list[dict[str, Any]] = []

        def _fake_scrape(**kwargs: Any) -> Optional[SlotScrapeResult]:
            url = str(kwargs.get("url"))
            attempted_urls.append(url)
            if "q=bad" in url:
                return None
            return SlotScrapeResult(
                cheapest_tab_price=14500.0,
                cheapest_airline="Iberia",
                cheapest_stops="Directo",
                cheapest_duration="10 h 30 min",
                cheapest_dep_arr="20:00 - 13:30",
                is_self_transfer=False,
                origin_airport="MEX",
                destination_airport="MAD",
                best_tab_price=14500.0,
                gl="MX",
                winning_gl="MX",
            )

        def _fake_flush(*, ram_results: Any, batch_started_at: Any, failed_slot_ids: Any = None) -> dict[str, Any]:
            flushed_payloads.append(
                {
                    "ram_ids": [int(r["date_slot_id"]) for r in ram_results],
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

        orig_attrs = {
            "init_db": _runner_mod.init_db,
            "fetch_shard_due_work_package": _runner_mod.fetch_shard_due_work_package,
            "close_db_connection": _runner_mod.close_db_connection,
            "get_proxy_pool": _runner_mod.get_proxy_pool,
            "PooledPatchrightSession": _runner_mod.PooledPatchrightSession,
            "scrape_date_slot_multi_gl": _runner_mod.scrape_date_slot_multi_gl,
            "flush_shard_results_batch": _runner_mod.flush_shard_results_batch,
            "evaluate_slot_alert_triggers": _runner_mod.evaluate_slot_alert_triggers,
            "sleep": _runner_mod.time.sleep,
        }
        try:
            _runner_mod.init_db = lambda *a, **kw: None  # type: ignore[assignment]
            _runner_mod.fetch_shard_due_work_package = _fake_fetch_pkg  # type: ignore[assignment]
            _runner_mod.close_db_connection = lambda *a, **kw: None  # type: ignore[assignment]
            _runner_mod.get_proxy_pool = lambda *a, **kw: [None]  # type: ignore[assignment]
            _runner_mod.PooledPatchrightSession = _FakeSession  # type: ignore[assignment,misc]
            _runner_mod.scrape_date_slot_multi_gl = _fake_scrape  # type: ignore[assignment]
            _runner_mod.flush_shard_results_batch = _fake_flush  # type: ignore[assignment]
            _runner_mod.evaluate_slot_alert_triggers = lambda *a, **kw: None  # type: ignore[assignment]
            _runner_mod.time.sleep = lambda *_a, **_kw: None  # type: ignore[assignment]

            summary = _runner_mod.run_sharded_dispatcher(
                shard_index=0,
                total_shards=1,
                soft_budget_seconds=0,
                max_consecutive_dest_failures=3,
            )
            bad_attempts = [u for u in attempted_urls if "q=bad" in u]
            good_attempts = [u for u in attempted_urls if "q=good" in u]
            assert len(bad_attempts) == 3, f"Expected 3 attempts on BadDest before circuit breaker, got {len(bad_attempts)}"
            assert len(good_attempts) == 2, f"Expected 2 attempts on GoodDest, got {len(good_attempts)}"
            assert summary["failed"] == 3, f"Expected failed=3, got {summary}"
            assert summary["scraped_ok"] == 2, f"Expected scraped_ok=2, got {summary}"
            assert summary["circuit_skipped"] == 3, f"Expected circuit_skipped=3, got {summary}"
            assert len(flushed_payloads) == 1
            assert flushed_payloads[0]["failed_slot_ids"] == [1001, 1002, 1003], (
                f"Expected only 3 failed_slot_ids, got {flushed_payloads[0]['failed_slot_ids']}"
            )
            assert flushed_payloads[0]["ram_ids"] == [2001, 2002], (
                f"Expected GoodDest slots flushed, got {flushed_payloads[0]['ram_ids']}"
            )
        finally:
            _runner_mod.time.sleep = orig_attrs["sleep"]  # type: ignore[assignment]
            for k in (
                "init_db",
                "fetch_shard_due_work_package",
                "close_db_connection",
                "get_proxy_pool",
                "PooledPatchrightSession",
                "scrape_date_slot_multi_gl",
                "flush_shard_results_batch",
                "evaluate_slot_alert_triggers",
            ):
                setattr(_runner_mod, k, orig_attrs[k])

        return "BadDest=3 attempts/3 skipped, GoodDest=2/2 OK & flushed"

    measure("38. unit_runner_dest_circuit_breaker", _dest_circuit_breaker_test)


def bench_39_scraper_early_price_stability() -> None:
    """Verify PriceStabilityTracker enforces min floor, hint bound, and 4s/3-hit stability window."""
    def _early_stability_test() -> str:
        from src.scraper import PriceStabilityTracker

        # Case 1: Falling price ($6,400 at t=5s -> $5,111 at t=7s) resets counter; no exit at t=9s, exits at t=11.5s
        t1 = PriceStabilityTracker(start_ts=0.0, min_elapsed_s=7.0, stable_window_s=4.0, min_stable_hits=3)
        assert t1.record(now=5.0, cheapest_price=6400.0, tab_hint_price=6400.0, offer_count=8) is False
        assert t1.record(now=7.0, cheapest_price=5111.0, tab_hint_price=5111.0, offer_count=10) is False
        assert t1.stable_hits == 1 and t1.stable_since == 7.0
        assert t1.record(now=9.0, cheapest_price=5111.0, tab_hint_price=5111.0, offer_count=10) is False
        assert t1.stable_hits == 2
        assert t1.record(now=11.5, cheapest_price=5111.0, tab_hint_price=5111.0, offer_count=10) is True
        assert t1.stable_hits == 3

        # Case 2: tab_hint cheaper than list ($6,200 vs hint $5,111) never triggers until cheapest <= tab_hint
        t2 = PriceStabilityTracker(start_ts=0.0, min_elapsed_s=7.0, stable_window_s=4.0, min_stable_hits=3)
        for ts in (2.0, 4.0, 6.0, 8.0, 10.0):
            assert t2.record(now=ts, cheapest_price=6200.0, tab_hint_price=5111.0, offer_count=12) is False
        assert t2.stable_hits == 0 and t2.stable_since is None
        assert t2.record(now=10.5, cheapest_price=5111.0, tab_hint_price=5111.0, offer_count=14) is False
        assert t2.record(now=12.5, cheapest_price=5111.0, tab_hint_price=5111.0, offer_count=14) is False
        assert t2.record(now=14.6, cheapest_price=5111.0, tab_hint_price=5111.0, offer_count=14) is True

        # Case 3: No offers or zero/None price never triggers early exit
        t3 = PriceStabilityTracker(start_ts=0.0, min_elapsed_s=7.0, stable_window_s=4.0, min_stable_hits=3)
        for ts in (5.0, 7.0, 9.0, 11.0):
            assert t3.record(now=ts, cheapest_price=0.0, tab_hint_price=5111.0, offer_count=5) is False
            assert t3.record(now=ts, cheapest_price=5111.0, tab_hint_price=5111.0, offer_count=0) is False
            assert t3.record(now=ts, cheapest_price=None, tab_hint_price=None, offer_count=0) is False

        # Case 4: Below min_elapsed_s=7.0s (identical samples at t=2, 4, 6s) waits until >= 7.0s
        t4 = PriceStabilityTracker(start_ts=0.0, min_elapsed_s=7.0, stable_window_s=4.0, min_stable_hits=3)
        assert t4.record(now=2.0, cheapest_price=5111.0, tab_hint_price=5111.0, offer_count=10) is False
        assert t4.record(now=4.0, cheapest_price=5111.0, tab_hint_price=5111.0, offer_count=10) is False
        assert t4.record(now=6.0, cheapest_price=5111.0, tab_hint_price=5111.0, offer_count=10) is False
        assert t4.stable_hits == 3
        assert t4.record(now=7.2, cheapest_price=5111.0, tab_hint_price=5111.0, offer_count=10) is True

        return "Cases 1-4 (reset, tab_hint guard, zero/empty, 7.0s floor) OK"

    measure("39. unit_scraper_early_stability", _early_stability_test)


def bench_40_warp_reconnect_and_error_diagnostics() -> None:
    """Verify WARP reconnects in-place before direct fallback and failure diagnostics classify reasons."""
    def _warp_reconnect_and_diag_test() -> str:
        from unittest.mock import patch
        import logging
        import src.scraper as scraper_mod
        from src.scraper import (
            PooledPatchrightSession,
            SlotScrapeResult,
            classify_scrape_failure_reason,
            scrape_date_slot,
        )

        # 1. Classification of failure reasons
        assert classify_scrape_failure_reason("https://www.google.com/sorry/index", "About this page") == "captcha_sorry"
        assert classify_scrape_failure_reason("https://consent.google.com/m", "Antes de ir a Google") == "consent_wall"
        assert classify_scrape_failure_reason("https://www.google.com/travel/flights", "", TimeoutError("Timeout 15000ms")) == "nav_timeout"
        assert classify_scrape_failure_reason("https://www.google.com/travel/flights", "Google Vuelos", None, cards_count=0) == "empty_dom"

        sample_ok = SlotScrapeResult(
            cheapest_tab_price=4800.0,
            cheapest_airline="Avianca",
            cheapest_stops="1 escala",
            cheapest_duration="8h 10m",
            cheapest_dep_arr="08:00 - 16:10",
            is_self_transfer=False,
            best_tab_price=5200.0,
            best_airline="Avianca",
            best_stops="1 escala",
            best_duration="8h 10m",
            gl="MX",
        )

        # 2. First WARP failure + successful _refresh_warp_tunnel() -> stays on warp
        warp_proxy = "socks5://127.0.0.1:40000"
        sess1 = PooledPatchrightSession(proxy_url=warp_proxy, headless=True)
        sess1._context = object()
        sess1._browser = object()
        calls1 = {"n": 0, "relaunch": 0, "direct": 0}

        def _fake_scrape_1(url: str, gl: Optional[str] = None, _currency_retry: bool = False):
            calls1["n"] += 1
            if calls1["n"] == 1:
                raise RuntimeError("ERR_PROXY_TUNNEL_BLOCKED: transient")
            return sample_ok

        def _fake_relaunch_1():
            calls1["relaunch"] += 1

        def _fake_direct_1():
            calls1["direct"] += 1
            sess1.proxy_url = None

        sess1._scrape_slot_once = _fake_scrape_1  # type: ignore[method-assign]
        sess1._launch_browser_and_context = _fake_relaunch_1  # type: ignore[method-assign]
        sess1._switch_to_direct_in_place = _fake_direct_1  # type: ignore[method-assign]

        with patch.object(scraper_mod, "_refresh_warp_tunnel", return_value=True):
            res1 = scrape_date_slot(
                "https://www.google.com/travel/flights?hl=es&curr=MXN",
                pooled_session=sess1,
                gl="MX",
            )
        assert res1 is not None and res1.cheapest_tab_price == 4800.0
        assert sess1.proxy_url == warp_proxy
        assert calls1["relaunch"] == 1 and calls1["direct"] == 0

        # 3. _refresh_warp_tunnel() returns False -> falls back to direct
        sess2 = PooledPatchrightSession(proxy_url=warp_proxy, headless=True)
        sess2._context = object()
        sess2._browser = object()
        calls2 = {"n": 0}

        def _fake_scrape_2(url: str, gl: Optional[str] = None, _currency_retry: bool = False):
            calls2["n"] += 1
            if calls2["n"] == 1:
                raise RuntimeError("ERR_PROXY_TUNNEL_BLOCKED: dead")
            return sample_ok

        sess2._scrape_slot_once = _fake_scrape_2  # type: ignore[method-assign]
        sess2._launch_browser_and_context = lambda: None  # type: ignore[method-assign]

        with patch.object(scraper_mod, "_refresh_warp_tunnel", return_value=False):
            res2 = scrape_date_slot(
                "https://www.google.com/travel/flights?hl=es&curr=MXN",
                pooled_session=sess2,
                gl="MX",
            )
        assert res2 is not None and res2.extraction_source == "patchright_direct_fallback"
        assert sess2.proxy_url is None

        # 4. Second consecutive failure on warp after refresh -> falls back to direct
        sess3 = PooledPatchrightSession(proxy_url=warp_proxy, headless=True)
        sess3._context = object()
        sess3._browser = object()
        calls3 = {"n": 0}

        def _fake_scrape_3(url: str, gl: Optional[str] = None, _currency_retry: bool = False):
            calls3["n"] += 1
            if calls3["n"] <= 2:
                raise RuntimeError("ERR_PROXY_TUNNEL_BLOCKED: still blocked")
            return sample_ok

        sess3._scrape_slot_once = _fake_scrape_3  # type: ignore[method-assign]
        sess3._launch_browser_and_context = lambda: None  # type: ignore[method-assign]

        with patch.object(scraper_mod, "_refresh_warp_tunnel", return_value=True):
            res3 = scrape_date_slot(
                "https://www.google.com/travel/flights?hl=es&curr=MXN",
                pooled_session=sess3,
                gl="MX",
            )
        assert res3 is not None and res3.extraction_source == "patchright_direct_fallback"
        assert sess3.proxy_url is None

        # 5. Enriched All 3 extraction layers failed log
        sess4 = PooledPatchrightSession(proxy_url=None, headless=True)
        sess4._context = object()
        sess4._browser = object()
        sess4._last_diag = {
            "final_url": "https://www.google.com/sorry/index?continue=abc",
            "title": "Unusual traffic",
            "reason": "captcha_sorry",
            "via": "direct",
        }
        sess4.scrape_slot_in_browser = lambda url, gl=None: None  # type: ignore[method-assign]

        captured_logs: list[str] = []

        class _ListHandler(logging.Handler):
            def emit(self, record: logging.LogRecord) -> None:
                captured_logs.append(self.format(record))

        handler = _ListHandler()
        scraper_logger = logging.getLogger("flightpulse.scraper")
        scraper_logger.addHandler(handler)
        try:
            with (
                patch.object(scraper_mod, "scrape_via_curl_cffi_ssr", return_value=None),
                patch.object(scraper_mod, "scrape_via_fast_flights_fallback", return_value=None),
            ):
                res4 = scrape_date_slot(
                    "https://www.google.com/travel/flights?hl=es&curr=MXN",
                    pooled_session=sess4,
                    gl="MX",
                )
            assert res4 is None
        finally:
            scraper_logger.removeHandler(handler)

        assert any(
            "All 3 extraction layers failed" in msg and "reason=captcha_sorry" in msg and "via=direct" in msg
            for msg in captured_logs
        )
        return "WARP reconnect retention + direct fallback + reason diagnostics OK"

    measure("40. unit_warp_reconnect_and_diag", _warp_reconnect_and_diag_test)


def bench_41_fail_fast_block_diagnostics_and_tier3_skip() -> None:
    """Verify Phase 5A: HTTP/RPC classification, abort_check fail-fast, WARP_FAIL_DIAG, Tier-3 skip, and context recycle."""
    def _phase5a_test() -> str:
        from unittest.mock import MagicMock, patch
        import logging
        import time
        import src.scraper as scraper_mod
        from src.scraper import (
            GOOGLE_CONSENT_COOKIES,
            HARD_BLOCK_REASONS,
            PooledPatchrightSession,
            classify_scrape_failure_reason,
            scrape_date_slot,
        )

        # 1. classify_scrape_failure_reason() for all new + existing tags
        assert classify_scrape_failure_reason("https://www.google.com/sorry/index", "About this page", http_status=429) == "captcha_sorry"
        assert classify_scrape_failure_reason("https://consent.google.com/m", "Before you continue", http_status=403) == "consent_wall"
        assert classify_scrape_failure_reason("https://www.google.com/travel/flights", "Google", http_status=429) == "http_429"
        assert classify_scrape_failure_reason("https://www.google.com/travel/flights", "Google", http_status=403) == "http_403"
        assert classify_scrape_failure_reason("https://www.google.com/travel/flights", "Google", rpc_statuses=[429]) == "rpc_429"
        assert classify_scrape_failure_reason("https://www.google.com/travel/flights", "Google", rpc_statuses=[403]) == "rpc_403"
        assert classify_scrape_failure_reason("https://www.google.com/travel/flights", "Google", cards_count=0) == "empty_dom"
        assert {"captcha_sorry", "consent_wall", "http_429", "http_403", "rpc_429", "rpc_403"} == HARD_BLOCK_REASONS

        # 2. _wait_for_direct_cheapest_settled abort_check cuts on first iteration
        sess_wait = PooledPatchrightSession(proxy_url=None, headless=True)
        sess_wait._probe_direct_cheapest_state = lambda page: {  # type: ignore[method-assign]
            "tabFound": False,
            "ariaSelected": False,
            "activeLoaders": 1,
            "cardsCount": 0,
            "cardSamples": [],
            "noCheaper": False,
        }
        fake_page = MagicMock()
        t0 = time.perf_counter()
        st1, _, _, _, _ = sess_wait._wait_for_direct_cheapest_settled(
            fake_page, t_goto=t0, max_wait_s=35.0, abort_check=lambda: "rpc_429"
        )
        assert st1 == "direct_cheapest_aborted_rpc_429"
        assert (time.perf_counter() - t0) < 1.0
        st2, _, _, _, _ = sess_wait._wait_for_direct_cheapest_settled(
            fake_page, t_goto=t0, max_wait_s=35.0, abort_check=lambda: "captcha_sorry"
        )
        assert st2 == "direct_cheapest_aborted_captcha_sorry"
        fake_page.wait_for_timeout.assert_not_called()

        # 3. scrape_date_slot logs [WARP_FAIL_DIAG] and skips Tier 3 on direct hard block
        warp_proxy = "socks5://127.0.0.1:40000"
        sess_diag = PooledPatchrightSession(proxy_url=warp_proxy, headless=True)
        sess_diag._context = object()
        sess_diag._browser = object()
        attempt_counter = {"n": 0}

        def _fake_scrape_diag(url: str, gl: Optional[str] = None, _currency_retry: bool = False):
            attempt_counter["n"] += 1
            via = "warp" if sess_diag.proxy_url is not None else "direct"
            reason = "http_429" if via == "warp" else "captcha_sorry"
            sess_diag._last_diag = {
                "final_url": "https://www.google.com/sorry/index" if reason == "captcha_sorry" else url,
                "title": "Blocked",
                "reason": reason,
                "via": via,
                "http_status": 429 if reason == "http_429" else 200,
                "rpc_statuses": [429] if reason == "http_429" else [],
                "body_hint": "Our systems have detected unusual traffic",
            }
            return None

        sess_diag._scrape_slot_once = _fake_scrape_diag  # type: ignore[method-assign]
        sess_diag._launch_browser_and_context = lambda: None  # type: ignore[method-assign]

        captured_logs: list[str] = []

        class _ListHandler(logging.Handler):
            def emit(self, record: logging.LogRecord) -> None:
                captured_logs.append(self.format(record))

        handler = _ListHandler()
        scraper_logger = logging.getLogger("flightpulse.scraper")
        scraper_logger.addHandler(handler)
        try:
            with (
                patch.object(scraper_mod, "_refresh_warp_tunnel", return_value=True),
                patch.object(scraper_mod, "scrape_via_curl_cffi_ssr") as mock_curl,
                patch.object(scraper_mod, "scrape_via_fast_flights_fallback") as mock_ff,
            ):
                res_diag = scrape_date_slot(
                    "https://www.google.com/travel/flights?hl=es&curr=MXN",
                    pooled_session=sess_diag,
                    date_range_label="2026-05-01 -> 2026-05-08",
                    gl="MX",
                )
            assert res_diag is None
            mock_curl.assert_not_called()
            mock_ff.assert_not_called()
        finally:
            scraper_logger.removeHandler(handler)

        assert attempt_counter["n"] == 3
        assert any("[WARP_FAIL_DIAG] [2026-05-01 -> 2026-05-08] attempt=1" in m for m in captured_logs)
        assert any("[WARP_FAIL_DIAG] [2026-05-01 -> 2026-05-08] attempt=2" in m for m in captured_logs)
        assert any("Skipping Tier 3 fallback on direct after hard block (gl=MX, reason=captcha_sorry)" in m for m in captured_logs)

        # 4. _recycle_context_in_place invoked after HARD_BLOCK_REASONS and injects GOOGLE_CONSENT_COOKIES
        sess_rec = PooledPatchrightSession(proxy_url=None, headless=True)
        old_ctx = MagicMock()
        new_ctx = MagicMock()
        mock_browser = MagicMock()
        mock_browser.new_context.return_value = new_ctx
        mock_page = MagicMock()
        mock_page.url = "https://www.google.com/sorry/index"
        mock_page.title.return_value = "Unusual traffic"
        mock_page.evaluate.return_value = "Our systems have detected unusual traffic"
        nav_resp = MagicMock()
        nav_resp.status = 429
        mock_page.goto.return_value = nav_resp
        old_ctx.new_page.return_value = mock_page

        sess_rec._browser = mock_browser
        sess_rec._context = old_ctx

        res_rec = sess_rec._scrape_slot_once("https://www.google.com/travel/flights?hl=es&curr=MXN", gl="MX")
        assert res_rec is None
        assert sess_rec._last_diag["reason"] == "captcha_sorry"
        assert sess_rec._last_diag["http_status"] == 429
        old_ctx.close.assert_called_once()
        mock_browser.new_context.assert_called_once()
        new_ctx.add_cookies.assert_called_once_with(GOOGLE_CONSENT_COOKIES)
        assert sess_rec._context is new_ctx

        return "Phase 5A fail-fast + diagnostics + Tier-3 skip + context recycle OK"

    measure("41. unit_phase5a_fail_fast_and_diag", _phase5a_test)


def bench_42_phase5b_cookie_warp_empty_shell_and_weight() -> None:
    """Verify Phase 5B: cookie preservation, WARP IP rotation, empty_shell early abort, and recalibrated weights."""
    def _phase5b_test() -> str:
        from unittest.mock import MagicMock, patch
        import logging
        import src.scraper as scraper_mod
        from src.scraper import (
            GOOGLE_CONSENT_COOKIES,
            PooledPatchrightSession,
            _refresh_warp_tunnel,
        )

        # 1. reset_for_new_destination() does NOT call clear_cookies() and preserves existing cookies
        sess_reset = PooledPatchrightSession(proxy_url=None, headless=True)
        ctx_reset = MagicMock()
        sess_reset._context = ctx_reset
        sess_reset.reset_for_new_destination()
        ctx_reset.clear_cookies.assert_not_called()
        ctx_reset.add_cookies.assert_called_once_with(GOOGLE_CONSENT_COOKIES)

        # 2. _switch_to_direct_in_place(preserve_cookies=True vs False)
        google_cookie = {"name": "NID", "value": "abc", "domain": ".google.com", "path": "/"}
        other_cookie = {"name": "OTHER", "value": "xyz", "domain": ".example.com", "path": "/"}

        sess_keep = PooledPatchrightSession(proxy_url="socks5://127.0.0.1:40000", headless=True)
        old_ctx_keep = MagicMock()
        old_ctx_keep.cookies.return_value = [google_cookie, other_cookie]
        new_ctx_keep = MagicMock()
        sess_keep._context = old_ctx_keep
        sess_keep._browser = MagicMock()

        def _launch_keep():
            sess_keep._context = new_ctx_keep

        sess_keep._launch_browser_and_context = _launch_keep  # type: ignore[method-assign]
        sess_keep._switch_to_direct_in_place(preserve_cookies=True)
        assert sess_keep.proxy_url is None
        assert new_ctx_keep.add_cookies.call_args_list[0].args[0] == [google_cookie]
        assert new_ctx_keep.add_cookies.call_args_list[1].args[0] == GOOGLE_CONSENT_COOKIES

        sess_drop = PooledPatchrightSession(proxy_url="socks5://127.0.0.1:40000", headless=True)
        old_ctx_drop = MagicMock()
        old_ctx_drop.cookies.return_value = [google_cookie]
        new_ctx_drop = MagicMock()
        sess_drop._context = old_ctx_drop
        sess_drop._browser = MagicMock()

        def _launch_drop():
            sess_drop._context = new_ctx_drop

        sess_drop._launch_browser_and_context = _launch_drop  # type: ignore[method-assign]
        sess_drop._switch_to_direct_in_place(preserve_cookies=False)
        old_ctx_drop.cookies.assert_not_called()
        new_ctx_drop.add_cookies.assert_not_called()

        # 3. _refresh_warp_tunnel retries once when new_ip == old_ip and logs rotation
        trace_seq = iter([
            (True, "104.28.1.1"),
            (True, "104.28.1.1"),
            (True, "104.28.2.2"),
        ])
        mono_val = {"t": 0.0}

        def _fake_mono() -> float:
            mono_val["t"] += 0.5
            return mono_val["t"]

        captured_logs: list[str] = []

        class _ListHandler(logging.Handler):
            def emit(self, record: logging.LogRecord) -> None:
                captured_logs.append(self.format(record))

        handler = _ListHandler()
        scraper_logger = logging.getLogger("flightpulse.scraper")
        scraper_logger.addHandler(handler)
        prev_level = scraper_logger.level
        scraper_logger.setLevel(logging.INFO)
        try:
            with (
                patch.object(scraper_mod.shutil, "which", side_effect=lambda cmd: f"/usr/bin/{cmd}"),
                patch.object(scraper_mod, "_probe_warp_trace", side_effect=lambda timeout_s=4.0: next(trace_seq)),
                patch.object(scraper_mod.subprocess, "run", return_value=MagicMock(returncode=0)) as mock_subproc,
                patch.object(scraper_mod.time, "sleep") as mock_sleep,
                patch.object(scraper_mod.time, "monotonic", side_effect=_fake_mono),
            ):
                ok_rot = _refresh_warp_tunnel(timeout_s=20.0)
            assert ok_rot is True
            # 2 cycles * (disconnect + connect) = 4 subprocess calls; 2 sleeps of 3.0s
            assert mock_subproc.call_count == 4
            assert mock_sleep.call_args_list == [((3.0,),), ((3.0,),)]
            assert any("[WARP_REFRESH] old_ip=104.28.1.1 new_ip=104.28.2.2 rotated=True" in m for m in captured_logs)
        finally:
            scraper_logger.setLevel(prev_level)
            scraper_logger.removeHandler(handler)

        # 4. Early abort direct_cheapest_aborted_empty_shell at >=20s when cardsCount==0 and rpc_count==0,
        #    and NO abort when rpc_count > 0
        sess_shell = PooledPatchrightSession(proxy_url=None, headless=True)
        sess_shell._probe_direct_cheapest_state = lambda page: {  # type: ignore[method-assign]
            "tabFound": False,
            "ariaSelected": False,
            "activeLoaders": 1,
            "cardsCount": 0,
            "tabHintAria": "",
            "tabHintText": "",
            "noCheaper": False,
            "noFlights": False,
            "cardSamples": [],
        }
        fake_page = MagicMock()
        # Advance clock past 20s on the 2nd perf_counter call inside the loop
        t_vals_abort = iter([0.0, 21.0, 21.5, 22.0])
        with patch.object(scraper_mod.time, "perf_counter", side_effect=lambda: next(t_vals_abort, 25.0)):
            st_abort, _, _, _, _ = sess_shell._wait_for_direct_cheapest_settled(
                fake_page,
                t_goto=0.0,
                max_wait_s=35.0,
                rpc_count_fn=lambda: 0,
            )
        assert st_abort == "direct_cheapest_aborted_empty_shell"

        t_vals_rpc = iter([0.0, 21.0, 36.0, 36.5])
        with patch.object(scraper_mod.time, "perf_counter", side_effect=lambda: next(t_vals_rpc, 40.0)):
            st_rpc, _, _, _, _ = sess_shell._wait_for_direct_cheapest_settled(
                fake_page,
                t_goto=0.0,
                max_wait_s=35.0,
                rpc_count_fn=lambda: 1,
            )
        assert st_rpc == "direct_cheapest_timeout"

        # 5. Recalibrated estimate_destination_shard_weight
        assert estimate_destination_shard_weight({"active_slot_count": 10, "gl": "MX", "origin_airports": ["MEX", "NLU"], "destination_airports": ["MAD"]}) == 10.0  # 2 pairs -> 1.00
        assert estimate_destination_shard_weight({"active_slot_count": 10, "gl": "MX", "origin_airports": ["MEX", "NLU"], "destination_airports": ["MAD", "BCN"]}) == 10.0  # 4 pairs -> 1.00
        assert estimate_destination_shard_weight({"active_slot_count": 10, "gl": "MX", "origin_airports": ["MEX", "NLU"], "destination_airports": ["LHR", "LGW", "STN", "LTN", "LCY"]}) == 11.2  # 10 pairs -> 1.12
        assert estimate_destination_shard_weight({"active_slot_count": 10, "gl": "MX", "origin_airports": ["MEX", "NLU"], "destination_airports": ["LHR", "LGW", "STN", "LTN", "LCY", "MAN", "EDI"]}) == 12.0  # 14 pairs -> 1.20
        assert estimate_destination_shard_weight({"active_slot_count": 10, "gl": "MX", "origin_airports": ["MEX", "NLU", "TLC", "GDL"], "destination_airports": ["LHR", "LGW", "STN", "LTN", "LCY"]}) == 13.0  # 20 pairs -> cap 1.30

        return "Phase 5B cookie preservation + WARP rotation + empty_shell abort + shard weight OK"

    measure("42. unit_phase5b_fixes", _phase5b_test)


def bench_43_phase5c_ipv6_bucket_and_warm_recovery() -> None:
    """Verify IPv6 /32 WARP bucket rotation and warm-session recovery pass in run_sharded_dispatcher."""
    def _phase5c_test() -> str:
        import datetime as _dt
        import logging
        from unittest.mock import MagicMock, patch
        import src.runner as _runner_mod
        import src.scraper as _scraper_mod
        from src.scraper import _refresh_warp_tunnel, _warp_ip_bucket

        # 1. _warp_ip_bucket unit checks
        assert _warp_ip_bucket("2a09:bac1:7680::1") == "2a09:bac1"
        assert _warp_ip_bucket("2a09:bac1:76c0::1") == "2a09:bac1"
        assert _warp_ip_bucket("2a09:bac5:1234::9") == "2a09:bac5"
        assert _warp_ip_bucket("104.28.14.99") == "104.28.14"
        assert _warp_ip_bucket(None) is None
        assert _warp_ip_bucket("") is None
        assert _warp_ip_bucket("not-an-ip") is None

        # 2. _refresh_warp_tunnel retries when IPv6 changes within same /32 until it leaves /32
        trace_seq = iter([
            (True, "2a09:bac1:7680::1"),
            (True, "2a09:bac1:76c0::1"),
            (True, "2a09:bac5:1234::1"),
        ])
        mono_val = {"t": 0.0}

        def _fake_mono() -> float:
            mono_val["t"] += 0.5
            return mono_val["t"]

        captured_logs: list[str] = []

        class _ListHandler(logging.Handler):
            def emit(self, record: logging.LogRecord) -> None:
                captured_logs.append(self.format(record))

        handler = _ListHandler()
        scraper_logger = logging.getLogger("flightpulse.scraper")
        scraper_logger.addHandler(handler)
        prev_level = scraper_logger.level
        scraper_logger.setLevel(logging.INFO)
        try:
            with (
                patch.object(_scraper_mod.shutil, "which", side_effect=lambda cmd: f"/usr/bin/{cmd}"),
                patch.object(_scraper_mod, "_probe_warp_trace", side_effect=lambda timeout_s=4.0: next(trace_seq)),
                patch.object(_scraper_mod.subprocess, "run", return_value=MagicMock(returncode=0)) as mock_subproc,
                patch.object(_scraper_mod.time, "sleep"),
                patch.object(_scraper_mod.time, "monotonic", side_effect=_fake_mono),
            ):
                ok_rot = _refresh_warp_tunnel(timeout_s=20.0)
            assert ok_rot is True
            assert mock_subproc.call_count == 4
            assert any(
                "[WARP_REFRESH] old_ip=2a09:bac1:7680::1 new_ip=2a09:bac5:1234::1 rotated=True bucket_changed=True" in m
                for m in captured_logs
            )
        finally:
            scraper_logger.setLevel(prev_level)
            scraper_logger.removeHandler(handler)

        # 3. [WARM_RECOVERY] pass in run_sharded_dispatcher
        def _make_offer(price: float, gl_code: str = "MX") -> SlotScrapeResult:
            return SlotScrapeResult(
                cheapest_tab_price=price,
                cheapest_airline="TestAir",
                cheapest_stops="1 escala",
                cheapest_duration="10 h 00 min",
                cheapest_dep_arr="08:00 - 18:00",
                is_self_transfer=False,
                origin_airport="MEX",
                destination_airport="MAD",
                best_tab_price=price + 200.0,
                gl=gl_code,
                winning_gl=gl_code,
            )

        class _FakeSession:
            def __init__(
                self,
                proxy_url: Optional[str] = None,
                warp_proxy_url: Optional[str] = None,
            ) -> None:
                self.proxy_url = proxy_url
                self._warp_proxy_url = warp_proxy_url

            def start(self) -> "_FakeSession":
                return self

            def reset_for_new_destination(self) -> None:
                return None

            def close(self) -> None:
                return None

        def _make_pkg(slot_ids: list[int]) -> dict[str, Any]:
            return {
                "batch_started_at": _dt.datetime(2026, 4, 15, 12, 0, tzinfo=_dt.timezone.utc),
                "total_active_destinations": 1,
                "assigned_destinations": [
                    {"id": 1, "name": "Madrid", "origin": "MEX", "destination": "MAD", "gl": "MX", "gl_pool": "MX"}
                ],
                "due_slots": [
                    {
                        "id": sid,
                        "destination_id": 1,
                        "destination_name": "Madrid",
                        "origin": "MEX",
                        "destination": "MAD",
                        "gl": "MX",
                        "gl_pool": "MX",
                        "label": f"Slot-{sid}",
                        "outbound_date": "2026-10-01",
                        "return_date": "2026-10-15",
                        "google_flights_url": f"https://www.google.com/travel/flights?q=slot{sid}",
                    }
                    for sid in slot_ids
                ],
            }

        orig_runner = {
            "init_db": _runner_mod.init_db,
            "fetch_shard_due_work_package": _runner_mod.fetch_shard_due_work_package,
            "close_db_connection": _runner_mod.close_db_connection,
            "get_proxy_pool": _runner_mod.get_proxy_pool,
            "PooledPatchrightSession": _runner_mod.PooledPatchrightSession,
            "scrape_date_slot_multi_gl": _runner_mod.scrape_date_slot_multi_gl,
            "flush_shard_results_batch": _runner_mod.flush_shard_results_batch,
            "evaluate_slot_alert_triggers": _runner_mod.evaluate_slot_alert_triggers,
            "sleep": _runner_mod.time.sleep,
        }

        runner_logs: list[str] = []

        class _RunnerListHandler(logging.Handler):
            def emit(self, record: logging.LogRecord) -> None:
                runner_logs.append(self.format(record))

        r_handler = _RunnerListHandler()
        runner_logger = logging.getLogger("flightpulse.runner")
        runner_logger.addHandler(r_handler)
        prev_r_level = runner_logger.level
        runner_logger.setLevel(logging.INFO)

        try:
            _runner_mod.init_db = lambda *a, **kw: None  # type: ignore[assignment]
            _runner_mod.close_db_connection = lambda *a, **kw: None  # type: ignore[assignment]
            _runner_mod.get_proxy_pool = lambda **kwargs: [None]  # type: ignore[assignment]
            _runner_mod.PooledPatchrightSession = _FakeSession  # type: ignore[assignment,misc]
            _runner_mod.evaluate_slot_alert_triggers = lambda **kwargs: None  # type: ignore[assignment]
            _runner_mod.time.sleep = lambda *_a, **_kw: None  # type: ignore[assignment]

            # 3a. Recovers failed slot 101 after slot 102 succeeds when budget >= 180s
            flushed_a: list[dict[str, Any]] = []
            calls_a: list[str] = []

            def _fake_scrape_a(**kwargs: Any) -> Optional[SlotScrapeResult]:
                url = str(kwargs.get("url"))
                calls_a.append(url)
                if "slot101" in url and calls_a.count(url) == 1:
                    return None
                return _make_offer(13500.0, "MX")

            def _fake_flush_a(*, ram_results: Any, batch_started_at: Any, failed_slot_ids: Any = None) -> dict[str, Any]:
                flushed_a.append(
                    {"ram_results": list(ram_results), "failed_slot_ids": list(failed_slot_ids or [])}
                )
                return {
                    "snapshots_inserted": len(ram_results),
                    "slots_updated": len(ram_results),
                    "failed_touched": len(failed_slot_ids or []),
                    "skipped_stale": 0,
                    "stale_slot_ids": [],
                }

            _runner_mod.fetch_shard_due_work_package = lambda **kwargs: _make_pkg([101, 102])  # type: ignore[assignment]
            _runner_mod.scrape_date_slot_multi_gl = _fake_scrape_a  # type: ignore[assignment]
            _runner_mod.flush_shard_results_batch = _fake_flush_a  # type: ignore[assignment]

            summary_a = run_sharded_dispatcher(max_slots=2, force_all=True, soft_budget_seconds=600)
            assert summary_a["scraped_ok"] == 2, f"Expected scraped_ok=2, got {summary_a}"
            assert summary_a["failed"] == 0, f"Expected failed=0, got {summary_a}"
            assert len(calls_a) == 3, f"Expected 3 scrape calls (2 + 1 recovery), got {len(calls_a)}"
            assert len(flushed_a) == 1
            assert flushed_a[0]["failed_slot_ids"] == []
            assert len(flushed_a[0]["ram_results"]) == 2
            assert any("[WARM_RECOVERY] Recovered slot id=101" in m for m in runner_logs)

            # 3b. Does NOT run when scraped_ok == 0
            flushed_b: list[dict[str, Any]] = []
            calls_b: list[str] = []

            def _fake_scrape_b(**kwargs: Any) -> Optional[SlotScrapeResult]:
                calls_b.append(str(kwargs.get("url")))
                return None

            def _fake_flush_b(*, ram_results: Any, batch_started_at: Any, failed_slot_ids: Any = None) -> dict[str, Any]:
                flushed_b.append(
                    {"ram_results": list(ram_results), "failed_slot_ids": list(failed_slot_ids or [])}
                )
                return {
                    "snapshots_inserted": 0,
                    "slots_updated": 0,
                    "failed_touched": len(failed_slot_ids or []),
                    "skipped_stale": 0,
                    "stale_slot_ids": [],
                }

            _runner_mod.scrape_date_slot_multi_gl = _fake_scrape_b  # type: ignore[assignment]
            _runner_mod.flush_shard_results_batch = _fake_flush_b  # type: ignore[assignment]

            summary_b = run_sharded_dispatcher(max_slots=2, force_all=True, soft_budget_seconds=600)
            assert summary_b["scraped_ok"] == 0
            assert summary_b["failed"] == 2
            assert len(calls_b) == 2, f"Should not retry when scraped_ok==0, got {len(calls_b)}"
            assert flushed_b[0]["failed_slot_ids"] == [101, 102]

            # 3c. Does NOT run when remaining budget < 180s
            flushed_c: list[dict[str, Any]] = []
            calls_c: list[str] = []

            def _fake_scrape_c(**kwargs: Any) -> Optional[SlotScrapeResult]:
                url = str(kwargs.get("url"))
                calls_c.append(url)
                if "slot101" in url:
                    return None
                return _make_offer(14000.0, "MX")

            def _fake_flush_c(*, ram_results: Any, batch_started_at: Any, failed_slot_ids: Any = None) -> dict[str, Any]:
                flushed_c.append(
                    {"ram_results": list(ram_results), "failed_slot_ids": list(failed_slot_ids or [])}
                )
                return {
                    "snapshots_inserted": len(ram_results),
                    "slots_updated": len(ram_results),
                    "failed_touched": len(failed_slot_ids or []),
                    "skipped_stale": 0,
                    "stale_slot_ids": [],
                }

            _runner_mod.scrape_date_slot_multi_gl = _fake_scrape_c  # type: ignore[assignment]
            _runner_mod.flush_shard_results_batch = _fake_flush_c  # type: ignore[assignment]

            summary_c = run_sharded_dispatcher(max_slots=2, force_all=True, soft_budget_seconds=120)
            assert summary_c["scraped_ok"] == 1
            assert summary_c["failed"] == 1
            assert len(calls_c) == 2, f"Should not retry when remaining budget < 180s, got {len(calls_c)}"
            assert flushed_c[0]["failed_slot_ids"] == [101]
        finally:
            runner_logger.setLevel(prev_r_level)
            runner_logger.removeHandler(r_handler)
            for k, v in orig_runner.items():
                if k == "sleep":
                    _runner_mod.time.sleep = v
                else:
                    setattr(_runner_mod, k, v)

        return "Phase 5C IPv6 /32 WARP rotation + warm recovery pass OK"

    measure("43. unit_phase5c_ipv6_and_warm_recovery", _phase5c_test)


def print_summary_table() -> None:
    print("\n" + "=" * 108)
    print(f"{'ACTION':<38} | {'TIME (ms)':>10} | {'SQL':>5} | {'CONNS':>5} | {'STATUS':<6} | {'DETAIL'}")
    print("-" * 108)
    for row in RESULTS:
        print(
            f"{row.action:<38} | {row.elapsed_ms:10.2f} | {row.sql_queries:5d} | "
            f"{row.db_connects:5d} | {row.status:<6} | {row.detail}"
        )
    print("=" * 108)
    print("ALL CHECKS PASSED")


def main() -> int:
    bench_1_db_connection_reuse()
    bench_2_dashboard_summary_kpi()
    bench_3_tab1_switch_destination()
    bench_4_tab1_chart_modes_and_lookback()
    bench_5_tab2_crud_duplicate_and_delete()
    bench_6_tab2_calendar_staging_and_shift()
    bench_7_tab2_auto_matrix_generator()
    bench_8_tab2_paste_urls_decoder()
    bench_9_tab3_scanner_scopes_and_logs()
    bench_10_scraper_parser_and_db_integrity()
    bench_11_full_streamlit_apptest()
    bench_12_proxy_rotation_and_circuit_breaker()
    bench_13_alert_triggers_meta_and_low()
    bench_14_compact_html_rendering()
    bench_15_proxy_redaction_and_sanitization()
    bench_16_cheapest_click_failure_tolerance()
    bench_17_min_offer_consolidation()
    bench_18_tab_hint_and_early_exit()
    bench_19_direct_cheapest_flow()
    bench_20_sort_results_by_price()
    bench_21_sort_label_guard_and_en_card()
    bench_22_post_sort_rpc_wait_and_parse()
    bench_23_normalize_flights_url_and_reservar()
    bench_24_direct_cheapest_wait_and_hidden_text()
    bench_25_sectioned_top_vs_other_extraction()
    bench_26_sharding_6_shards_and_10_destinations()
    bench_27_multi_gl_competition_and_tiebreak()
    bench_28_ram_buffer_neon_sleep_and_flush()
    bench_29_neon_retry_and_idempotent_flush()
    bench_30_currency_shield_and_line_charts()
    bench_31_bulk_date_lines_parser()
    bench_32_weighted_shard_bin_packing()
    bench_33_flush_shard_skips_stale_deleted_slots()
    bench_34_runner_escalation_skips_duplicate_direct_route()
    bench_35_tfs_time_windows_and_regreso_ui()
    bench_36_dynamic_shard_plan_and_github_output()
    bench_37_runner_soft_budget_and_signal_flush()
    bench_38_runner_destination_circuit_breaker()
    bench_39_scraper_early_price_stability()
    bench_40_warp_reconnect_and_error_diagnostics()
    bench_41_fail_fast_block_diagnostics_and_tier3_skip()
    bench_42_phase5b_cookie_warp_empty_shell_and_weight()
    bench_43_phase5c_ipv6_bucket_and_warm_recovery()
    print_summary_table()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
