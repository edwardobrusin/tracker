from __future__ import annotations

import argparse
import datetime
import json
from pathlib import Path
from typing import Any

MAX_MARKDOWN_CHARS = 40000
MAX_FAILED_SLOT_ROWS = 50
MAX_CONTROL_EVENT_ROWS = 40
MAX_OTHER_EVENT_ROWS = 30
MAX_REASON_CHARS = 140
NO_EVENTS_MESSAGE = "Sin incidentes ni warnings en esta corrida."

_PHASE_ORDER = {"scan": 0, "rescue": 1}
_SEVERITY_ORDER = {"CRITICAL": 0, "ERROR": 0, "WARNING": 1, "INFO": 2, "DEBUG": 3}
_CONTROL_EVENT_MARKERS = (
    "[CIRCUIT_BREAKER]",
    "[WARM_RECOVERY]",
    "[GRACEFUL_STOP]",
    "[WARP_CLI]",
    "[WARP_FAIL_DIAG]",
    "[WARP_REFRESH]",
    "[WARP_BOUNCE_BACK]",
    "[NEON_RETRY]",
    "switching pooled browser session",
    "WARP yielded no offers",
    "currency_mismatch",
    "multi_gl:",
)


def _is_control_event(message: str) -> bool:
    return any(marker in message for marker in _CONTROL_EVENT_MARKERS)


def _to_int(value: Any, default: int = 0) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def _to_float(value: Any, default: float = 0.0) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def _escape_cell(value: Any, max_len: int = 0) -> str:
    text = "" if value is None else str(value)
    text = text.replace("\r\n", " ").replace("\n", " ").replace("\r", " ").replace("|", "\\|").strip()
    if max_len > 0 and len(text) > max_len:
        text = text[: max_len - 3] + "..."
    return text


def _normalize_path_str(path: Path) -> str:
    return path.as_posix()


def _safe_load_json_dict(path_str: str) -> dict[str, Any] | None:
    if not path_str:
        return None
    path = Path(path_str)
    if not path.is_file():
        return None
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError, ValueError):
        return None
    if not isinstance(data, dict):
        return None
    return data


def _extract_slot_ids(payload: dict[str, Any] | None, key: str) -> list[int]:
    if not payload:
        return []
    raw = payload.get(key)
    if not isinstance(raw, list):
        return []
    result: list[int] = []
    for item in raw:
        try:
            result.append(int(item))
        except (TypeError, ValueError):
            continue
    return result


def _shard_tag(phase: str, shard_index: int) -> str:
    prefix = "R" if phase == "rescue" else "S"
    return f"{prefix}{shard_index}"


def _format_channels(telemetry: Any) -> str:
    if not isinstance(telemetry, dict) or not telemetry:
        return "-"
    parts = [f"{k}:{_to_int(v)}" for k, v in sorted(telemetry.items(), key=lambda kv: str(kv[0]))]
    return ", ".join(parts)


def _format_dates(item: dict[str, Any]) -> str:
    out_d = str(item.get("outbound_date") or "").strip()
    ret_d = str(item.get("return_date") or "").strip()
    if out_d and ret_d:
        return f"{out_d}..{ret_d}"
    return out_d or ret_d or "-"


def _format_channel(item: dict[str, Any]) -> str:
    tier = str(item.get("network_tier") or "").strip()
    channel = str(item.get("network_channel") or "").strip()
    if tier and channel:
        return f"{tier}:{channel}"
    return tier or channel or "-"


def _load_shard_reports(diagnostics_dir: str) -> tuple[list[dict[str, Any]], list[str]]:
    reports: list[dict[str, Any]] = []
    corrupt_files: list[str] = []
    base = Path(diagnostics_dir) if diagnostics_dir else None
    if base is None or not base.is_dir():
        return reports, corrupt_files

    files = sorted(base.rglob("diag_*.json"), key=lambda p: p.as_posix())
    for file_path in files:
        if not file_path.is_file():
            continue
        try:
            payload = json.loads(file_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError, ValueError):
            corrupt_files.append(_normalize_path_str(file_path))
            continue
        if not isinstance(payload, dict):
            corrupt_files.append(_normalize_path_str(file_path))
            continue
        reports.append(payload)

    reports.sort(
        key=lambda r: (
            _PHASE_ORDER.get(str(r.get("phase") or "scan").lower(), 99),
            _to_int(r.get("shard_index"), 0),
        )
    )
    return reports, corrupt_files


def _find_missing_shards(
    reports: list[dict[str, Any]],
    expected_scan_shards: int,
    expected_rescue_shards: int,
) -> list[str]:
    present_scan = {
        _to_int(r.get("shard_index"), -1)
        for r in reports
        if str(r.get("phase") or "scan").lower() == "scan"
    }
    present_rescue = {
        _to_int(r.get("shard_index"), -1)
        for r in reports
        if str(r.get("phase") or "").lower() == "rescue"
    }
    missing: list[str] = []
    for idx in range(max(0, expected_scan_shards)):
        if idx not in present_scan:
            missing.append(f"scan:{idx}")
    for idx in range(max(0, expected_rescue_shards)):
        if idx not in present_rescue:
            missing.append(f"rescue:{idx}")
    return missing


def _compute_status(
    *,
    final_missing_count: int,
    missing_after_scan_count: int,
    has_rescue_reports: bool,
    total_warnings: int,
    total_errors: int,
    total_failed: int,
    missing_shards: list[str],
    corrupt_files: list[str],
    has_interrupted: bool,
    has_unhandled_exception: bool,
) -> str:
    if final_missing_count > 0:
        return "RED_INCOMPLETE"
    if missing_after_scan_count > 0 or has_rescue_reports:
        return "GREEN_WITH_RESCUE"
    if (
        (total_warnings + total_errors) > 0
        or total_failed > 0
        or bool(missing_shards)
        or bool(corrupt_files)
        or has_interrupted
        or has_unhandled_exception
    ):
        return "GREEN_WITH_WARNINGS"
    return "GREEN_CLEAN"


def _truncate_markdown(markdown: str, limit: int = MAX_MARKDOWN_CHARS) -> str:
    if len(markdown) <= limit:
        return markdown
    notice = "\n\n... [TRUNCADO: salida excedio el limite de 40,000 caracteres]\n"
    keep = max(0, limit - len(notice))
    return markdown[:keep].rstrip() + notice


def consolidate_diagnostics(
    diagnostics_dir: str = "diagnostics",
    plan_manifest: str = "",
    missing_after_scan: str = "",
    missing_after_rescue: str = "",
    expected_scan_shards: int = 0,
    expected_rescue_shards: int = 0,
    run_url: str = "",
) -> dict[str, Any]:
    reports, corrupt_files = _load_shard_reports(diagnostics_dir)

    manifest_data = _safe_load_json_dict(plan_manifest)
    plan_started_at = str((manifest_data or {}).get("plan_started_at") or "").strip()
    planned_slot_ids = _extract_slot_ids(manifest_data, "planned_slot_ids")

    scan_missing_data = _safe_load_json_dict(missing_after_scan)
    missing_after_scan_ids = _extract_slot_ids(scan_missing_data, "missing_slot_ids")

    rescue_missing_data = _safe_load_json_dict(missing_after_rescue)
    if rescue_missing_data is not None:
        final_missing_ids = _extract_slot_ids(rescue_missing_data, "missing_slot_ids")
    else:
        final_missing_ids = list(missing_after_scan_ids)

    missing_shards = _find_missing_shards(
        reports,
        expected_scan_shards=_to_int(expected_scan_shards, 0),
        expected_rescue_shards=_to_int(expected_rescue_shards, 0),
    )

    total_warnings = 0
    total_errors = 0
    total_failed = 0
    has_interrupted = False
    has_rescue_reports = False
    unhandled_entries: list[str] = []
    max_dur_scan = 0.0
    max_dur_rescue = 0.0
    failed_rows: list[tuple[str, int, dict[str, Any]]] = []
    grouped_events: dict[tuple[str, str, str], dict[str, Any]] = {}

    for report in reports:
        phase = str(report.get("phase") or "scan").lower()
        shard_idx = _to_int(report.get("shard_index"), 0)
        elapsed = _to_float(report.get("elapsed_seconds"), 0.0)
        if phase == "rescue":
            has_rescue_reports = True
            if elapsed > max_dur_rescue:
                max_dur_rescue = elapsed
        else:
            if elapsed > max_dur_scan:
                max_dur_scan = elapsed

        total_failed += _to_int(report.get("failed"), 0)
        if bool(report.get("interrupted", False)):
            has_interrupted = True

        exc_text = report.get("unhandled_exception")
        if exc_text is not None and str(exc_text).strip():
            unhandled_entries.append(
                f"`{_shard_tag(phase, shard_idx)}`: {_escape_cell(exc_text, 240)}"
            )

        tags = report.get("tag_counts") if isinstance(report.get("tag_counts"), dict) else {}
        total_warnings += _to_int(tags.get("warnings"), 0)
        total_errors += _to_int(tags.get("errors"), 0)

        raw_failed = report.get("failed_slots")
        if isinstance(raw_failed, list):
            for item in raw_failed:
                if isinstance(item, dict):
                    failed_rows.append((phase, shard_idx, item))

        raw_events = report.get("events")
        if isinstance(raw_events, list):
            tag = _shard_tag(phase, shard_idx)
            for evt in raw_events:
                if not isinstance(evt, dict):
                    continue
                level = str(evt.get("level") or "INFO").upper().strip()
                message = _escape_cell(evt.get("message") or "", 300)
                if not message:
                    continue
                key = (phase, level, message)
                bucket = grouped_events.get(key)
                if bucket is None:
                    grouped_events[key] = {"count": 1, "shards": {tag}}
                else:
                    bucket["count"] += 1
                    bucket["shards"].add(tag)

    final_missing_count = len(final_missing_ids)
    status = _compute_status(
        final_missing_count=final_missing_count,
        missing_after_scan_count=len(missing_after_scan_ids),
        has_rescue_reports=has_rescue_reports,
        total_warnings=total_warnings,
        total_errors=total_errors,
        total_failed=total_failed,
        missing_shards=missing_shards,
        corrupt_files=corrupt_files,
        has_interrupted=has_interrupted,
        has_unhandled_exception=bool(unhandled_entries),
    )

    now_utc = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    lines: list[str] = [
        f"## Run Diagnostics [{status}]",
        "",
        f"- **Timestamp UTC:** `{now_utc}`",
    ]
    if run_url:
        lines.append(f"- **Run URL:** {run_url.strip()}")
    if plan_started_at:
        lines.append(f"- **plan_started_at:** `{plan_started_at}`")
    lines.append(
        f"- **Cobertura:** planned `{len(planned_slot_ids)}` -> post-scan missing `{len(missing_after_scan_ids)}` -> final missing `{final_missing_count}`"
    )
    lines.append(
        f"- **Duracion max por fase:** scan `{max_dur_scan:.2f}s` / rescue `{max_dur_rescue:.2f}s`"
    )

    if missing_shards or corrupt_files or unhandled_entries:
        lines.extend(["", "### Anomalias de infraestructura", ""])
        if missing_shards:
            lines.append(f"- **Shards sin reporte JSON:** {', '.join(f'`{s}`' for s in missing_shards)}")
        if corrupt_files:
            lines.append(f"- **Archivos corruptos:** {', '.join(f'`{p}`' for p in corrupt_files)}")
        if unhandled_entries:
            lines.append("- **Excepciones no manejadas:**")
            for entry in unhandled_entries:
                lines.append(f"  - {entry}")

    lines.extend(["", "### Shards", ""])
    if reports:
        lines.append(
            "| Phase | Shard | Dur(s) | Due/OK/Fail/CB/Def | Stop | WARP | HardBlk | Empty | Curr | CB | Warm | Channels |"
        )
        lines.append(
            "| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |"
        )
        for report in reports:
            phase = str(report.get("phase") or "scan").lower()
            shard_idx = _to_int(report.get("shard_index"), 0)
            dur = f"{_to_float(report.get('elapsed_seconds'), 0.0):.2f}"
            counts = (
                f"{_to_int(report.get('total_due'))}/"
                f"{_to_int(report.get('scraped_ok'))}/"
                f"{_to_int(report.get('failed'))}/"
                f"{_to_int(report.get('circuit_skipped'))}/"
                f"{_to_int(report.get('deferred'))}"
            )
            stop = _escape_cell(report.get("stop_reason") or ("interrupted" if report.get("interrupted") else "-"), 60)
            tags = report.get("tag_counts") if isinstance(report.get("tag_counts"), dict) else {}
            warp_total = (
                _to_int(tags.get("warp_cli"))
                + _to_int(tags.get("warp_fail_diag"))
                + _to_int(tags.get("warp_bounce_back"))
            )
            hard_blk = _to_int(tags.get("hard_block"))
            empty = _to_int(tags.get("empty_shell"))
            curr = _to_int(tags.get("currency_mismatch"))
            cb = _to_int(tags.get("circuit_breaker"))
            warm = _to_int(tags.get("warm_recovery"))
            channels = _escape_cell(_format_channels(report.get("tier_telemetry")), 120)
            lines.append(
                f"| {_escape_cell(phase)} | {shard_idx} | {dur} | {counts} | {stop} | "
                f"{warp_total} | {hard_blk} | {empty} | {curr} | {cb} | {warm} | {channels} |"
            )
    else:
        lines.append("Sin reportes de shards disponibles.")

    if final_missing_count > 0:
        lines.extend(["", "### Slots faltantes finales", ""])
        ids_text = ", ".join(str(x) for x in final_missing_ids)
        lines.append(f"Total: `{final_missing_count}` — IDs: `{ids_text}`")

    if failed_rows:
        lines.extend(["", "### Slots fallidos", ""])
        lines.append("| Phase | Shard | Slot | Destino | Fechas | Canal | Causa |")
        lines.append("| --- | --- | --- | --- | --- | --- | --- |")
        shown_failed = failed_rows[:MAX_FAILED_SLOT_ROWS]
        for phase, shard_idx, item in shown_failed:
            slot_id = _escape_cell(item.get("slot_id") if item.get("slot_id") is not None else "-")
            dest = _escape_cell(item.get("destination_name") or item.get("destination_id") or "-", 60)
            dates = _escape_cell(_format_dates(item), 40)
            channel = _escape_cell(_format_channel(item), 40)
            reason = _escape_cell(item.get("failure_reason") or "-", MAX_REASON_CHARS)
            lines.append(
                f"| {_escape_cell(phase)} | {shard_idx} | {slot_id} | {dest} | {dates} | {channel} | {reason} |"
            )
        if len(failed_rows) > MAX_FAILED_SLOT_ROWS:
            lines.append("")
            lines.append(
                f"_Mostrando {MAX_FAILED_SLOT_ROWS} de {len(failed_rows)} slots fallidos._"
            )

    lines.extend(["", "### Eventos consolidados", ""])
    if grouped_events:
        def _event_sort_key(kv: tuple[tuple[str, str, str], dict[str, Any]]) -> tuple[int, int, int, str]:
            return (
                _SEVERITY_ORDER.get(kv[0][1], 9),
                -kv[1]["count"],
                _PHASE_ORDER.get(kv[0][0], 9),
                kv[0][2],
            )

        control_events = sorted(
            (kv for kv in grouped_events.items() if _is_control_event(kv[0][2])),
            key=_event_sort_key,
        )
        other_events = sorted(
            (kv for kv in grouped_events.items() if not _is_control_event(kv[0][2])),
            key=_event_sort_key,
        )

        if control_events:
            lines.extend(["#### Eventos de control y red", ""])
            for (phase, level, message), info in control_events[:MAX_CONTROL_EVENT_ROWS]:
                shards = ",".join(sorted(info["shards"]))
                lines.append(f"- `[{phase.upper()}] [{level}]` (x{info['count']}, {shards}) {message}")
            if len(control_events) > MAX_CONTROL_EVENT_ROWS:
                lines.append("")
                lines.append(
                    f"_Mostrando {MAX_CONTROL_EVENT_ROWS} de {len(control_events)} grupos de eventos._"
                )

        if other_events:
            if control_events:
                lines.append("")
            lines.extend(["#### Errores de extraccion y otros", ""])
            for (phase, level, message), info in other_events[:MAX_OTHER_EVENT_ROWS]:
                shards = ",".join(sorted(info["shards"]))
                lines.append(f"- `[{phase.upper()}] [{level}]` (x{info['count']}, {shards}) {message}")
            if len(other_events) > MAX_OTHER_EVENT_ROWS:
                lines.append("")
                lines.append(
                    f"_Mostrando {MAX_OTHER_EVENT_ROWS} de {len(other_events)} grupos de eventos._"
                )
    else:
        lines.append(NO_EVENTS_MESSAGE)

    markdown = _truncate_markdown("\n".join(lines) + "\n", MAX_MARKDOWN_CHARS)
    return {
        "status": status,
        "markdown": markdown,
        "missing_shards": missing_shards,
        "corrupt_files": corrupt_files,
        "final_missing_count": final_missing_count,
    }


def write_diagnostics_markdown(
    markdown: str,
    output_md: str = "run_diagnostics.md",
    step_summary: str = "",
) -> None:
    if output_md:
        out_path = Path(output_md)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(markdown, encoding="utf-8")
    if step_summary:
        summary_path = Path(step_summary)
        summary_path.parent.mkdir(parents=True, exist_ok=True)
        with summary_path.open("a", encoding="utf-8") as fh:
            fh.write(markdown)
            if not markdown.endswith("\n"):
                fh.write("\n")


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Consolida reportes de diagnostico de shards en Markdown."
    )
    parser.add_argument("--diagnostics-dir", type=str, default="diagnostics")
    parser.add_argument("--plan-manifest", type=str, default="")
    parser.add_argument("--missing-after-scan", type=str, default="")
    parser.add_argument("--missing-after-rescue", type=str, default="")
    parser.add_argument("--expected-scan-shards", type=int, default=0)
    parser.add_argument("--expected-rescue-shards", type=int, default=0)
    parser.add_argument("--output-md", type=str, default="run_diagnostics.md")
    parser.add_argument("--step-summary", type=str, default="")
    parser.add_argument("--run-url", type=str, default="")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    result = consolidate_diagnostics(
        diagnostics_dir=args.diagnostics_dir,
        plan_manifest=args.plan_manifest,
        missing_after_scan=args.missing_after_scan,
        missing_after_rescue=args.missing_after_rescue,
        expected_scan_shards=args.expected_scan_shards,
        expected_rescue_shards=args.expected_rescue_shards,
        run_url=args.run_url,
    )
    write_diagnostics_markdown(
        result["markdown"],
        output_md=args.output_md,
        step_summary=args.step_summary,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
