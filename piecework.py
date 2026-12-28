import re
import sys
from collections import defaultdict
from collections.abc import Callable
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import inquirer
import pandas as pd
import typer
from driftwood_common.constants import BUSINESS_TIMEZONE
from driftwood_common.log_format import json_log_format
from driftwood_common.timezone import now_business, utc_to_business
from loguru import logger
from openpyxl.styles import Alignment, Font

from utils.custom_types import Appointment, Config, Services
from utils.database import (
    get_all_evaluators_info,
    get_appointment_history,
    get_appointments,
    get_report_history,
    get_self_report_writers,
    get_unpaid_archived_reports,
    load_tracked_reports,
    save_new_tracked_reports,
    update_tracking_writers,
)
from utils.google import get_punch_list, upload_file_to_drive
from utils.kimai import export_timesheets, fetch_timesheet_rows
from utils.misc import add_run_log_sink, load_config
from utils.piecework import extract_writer_initials
from utils.task_tracker import track_task

logger.remove()
logger.add(
    sys.stdout,
    format="[<dim>{time:YY-MM-DD HH:mm:ss}</dim>] <level>{level: <8}</level> | <level>{message}</level>",
    level="INFO",
)

logger.add("logs/piecework.log", format=json_log_format, rotation="500 MB")

app = typer.Typer()


def force_clients_ready(
    punch_list: pd.DataFrame, client_ids: list[int]
) -> pd.DataFrame:
    """Override the billing/review columns on existing punch list rows so the
    given clients read as billed and ready for report payment, leaving every
    other column (name, evaluator, assigned writer, etc.) untouched. For
    testing without editing the real sheet."""
    punch_list = punch_list.copy()
    target_ids = {str(cid) for cid in client_ids}
    mask = punch_list["Client ID"].isin(target_ids)

    missing = target_ids - set(punch_list.loc[mask, "Client ID"])
    if missing:
        logger.warning(
            f"Client ID(s) not found in punch list, skipping: {', '.join(sorted(missing))}"
        )

    punch_list.loc[mask, "Billed?"] = "TRUE"
    punch_list.loc[mask, "AJP Review Done/Hold for payroll"] = ""
    punch_list.loc[mask, "MCS Review Needed"] = "FALSE"

    logger.info(f"Forced {int(mask.sum())} client(s) to read as ready for payment")
    return punch_list


def _full_name(config: Config, initials: str) -> str:
    """Resolve writer initials to a full name, or an empty string if there are none."""
    return config.piecework.get_full_name(initials) if initials else ""


def get_report_clients(
    config: Config,
    force_ready_client_ids: list[int] | None = None,
    *,
    dev_mode: bool = False,
) -> tuple[pd.DataFrame | None, Config]:
    """Find clients who have reports done, and who either: haven't been ran before, or were ran on the same day.

    Returns the report clients and the config, which is replaced when the user reloads it.
    """
    while True:
        punch_list = get_punch_list(config)

        if punch_list is None:
            logger.critical("Punch list is empty")
            return None, config

        if force_ready_client_ids:
            punch_list = force_clients_ready(punch_list, force_ready_client_ids)

        billed_pending = punch_list[
            (punch_list["MCS Review Needed"] == "TRUE")
            & (punch_list["Billed?"] != "TRUE")
        ]

        if not billed_pending.empty:
            client_list = [
                f"{row['Client Name'].strip()} ({row['Client ID'].strip()})"
                for _, row in billed_pending.iterrows()
            ]
            questions = [
                inquirer.List(
                    "action",
                    message=f"These reports are awaiting review: {', '.join(client_list)}. What would you like to do?",
                    choices=[
                        ("I've reviewed them, reload the sheet", "reload"),
                        ("Skip this check and continue", "continue"),
                    ],
                ),
            ]
            answers = inquirer.prompt(questions)
            if not answers:
                logger.info("Aborting.")
                sys.exit()

            if answers["action"] == "reload":
                logger.info("Reloading punch list...")
                continue

        # Rows removed from the punch list before "AJP Review Done" was marked
        # never show up below, so they would silently go unpaid.
        if unpaid_removed := get_unpaid_archived_reports(config):
            logger.warning(
                f"Removed from the punch list before AJP Review Done was marked, so they will NOT be paid: {', '.join(unpaid_removed)}. Pay them by hand."
            )

        report_done = punch_list[
            (punch_list["Billed?"] == "TRUE")
            & (punch_list["AJP Review Done/Hold for payroll"] != "TRUE")
            & (
                (punch_list["For"] != "ADHD")
                | (
                    (punch_list["For"] == "ADHD")
                    & (punch_list["Evaluator"].str.lower() == "ap")
                )
            )
        ].copy()

        if report_done.empty:
            logger.info("No clients found that have reports done")
            return None, config

        logger.debug(report_done)

        tracked_reports = load_tracked_reports(config)
        today_str = now_business(config.business_timezone).strftime("%Y-%m-%d")

        logger.info(f"Loaded report history: {len(tracked_reports)}")

        is_tracked_today = report_done["Client ID"].astype(str).isin(tracked_reports)
        matches_today = (
            report_done["Client ID"].astype(str).map(tracked_reports) == today_str
        )

        new_reports = report_done[~is_tracked_today | matches_today].copy()

        if new_reports.empty:
            logger.info("No new reports found")
            return None, config

        new_client_ids = [
            int(cid)  # type: ignore[arg-type]
            for cid in new_reports["Client ID"]
            if str(cid) not in tracked_reports
        ]
        if not dev_mode:
            save_new_tracked_reports(config, new_client_ids, today_str)
        for cid in new_client_ids:
            tracked_reports[str(cid)] = today_str

        result = new_reports[
            [
                "Client Name",
                "Client ID",
                "Assigned to OR added to report writing folder",
            ]
        ].rename(
            columns={"Assigned to OR added to report writing folder": "Assigned To"}
        )

        result["Initials"] = result["Assigned To"].apply(extract_writer_initials)
        result["Writer Name"] = ""

        # Auto-fill writer from most recent 96136 evaluator when punchlist is blank
        # and that evaluator has writesOwnReports enabled.
        unassigned_mask = result["Initials"].isna() | (result["Initials"] == "")
        self_writers = get_self_report_writers(
            config,
            [int(cid) for cid in result.loc[unassigned_mask, "Client ID"]],  # type: ignore[arg-type]
        )
        for idx in result[unassigned_mask].index:
            client_id = int(result.loc[idx, "Client ID"])  # type: ignore[arg-type]
            writer = self_writers.get(client_id)
            if writer:
                result.loc[idx, "Writer Name"] = writer
                logger.info(
                    f"Auto-assigned report writer '{writer}' for client {client_id} (writes own reports)"
                )

        # Only prompt for clients still unresolved after auto-fill
        still_unassigned = unassigned_mask & (result["Writer Name"] == "")

        if still_unassigned.any():
            unassigned_rows = result[still_unassigned]
            unassigned_clients = [
                f"{row['Client Name'].strip()} ({row['Client ID'].strip()})"
                for _, row in unassigned_rows.iterrows()
            ]

            logger.error(
                f"Found {len(unassigned_clients)} clients with no valid report writer initials."
            )

            questions = [
                inquirer.List(
                    "action",
                    message=f"Missing writers for: {', '.join(unassigned_clients)}. What would you like to do?",
                    choices=[
                        ("I've made changes, refetch the sheet", "refetch"),
                        ("Continue, ignore these clients", "continue"),
                    ],
                ),
            ]
            answers = inquirer.prompt(questions)
            if not answers:
                logger.info("Aborting.")
                sys.exit()

            if answers["action"] == "refetch":
                logger.info("Refetching punch list...")
                continue

            # Drop missing writers if continuing
            result = result[~still_unassigned]

        if result.empty:
            logger.error(
                "No valid reports found after filtering out unassigned clients"
            )
            return None, config

        # Only resolve from initials for rows not already auto-filled via writesOwnReports
        needs_lookup = result["Writer Name"] == ""
        result.loc[needs_lookup, "Writer Name"] = result.loc[
            needs_lookup, "Initials"
        ].apply(lambda initials, cfg=config: _full_name(cfg, initials))

        # Warn if any writer names could not be resolved
        unresolved = result[result["Writer Name"] == ""]
        if not unresolved.empty:
            logger.warning(
                f"Could not resolve worker names for {len(unresolved)} report(s). Initials: {', '.join(unresolved['Initials'].unique())}. To fix this error, update the configuration."
            )
            questions = [
                inquirer.List(
                    "action",
                    message="Continue?",
                    choices=[
                        ("I've fixed the initials, refetch the sheet", "refetch"),
                        (
                            "I've updated the configuration, reload it and refetch the sheet",
                            "reload_config",
                        ),
                        ("Continue and ignore these reports", "continue"),
                        ("Abort", "abort"),
                    ],
                )
            ]
            answers = inquirer.prompt(questions)
            if not answers or answers["action"] == "abort":
                logger.info("Aborting.")
                sys.exit()

            if answers["action"] == "reload_config":
                logger.info("Reloading configuration...")
                _, config = load_config()
                logger.info("Refetching punch list...")
                continue

            if answers["action"] == "refetch":
                logger.info("Refetching punch list...")
                continue

            result = result[result["Writer Name"] != ""]

        if result.empty:
            logger.error(
                "No valid reports found after filtering out unassigned clients"
            )
            return None, config

        writer_emails = {}
        for _, row in result.iterrows():
            writer_name = row["Writer Name"]
            writer_email = config.piecework.payroll_emails.get(writer_name)
            if writer_email:
                writer_emails[int(row["Client ID"])] = str(writer_email)  # type: ignore[arg-type]
            else:
                logger.warning(f"No payroll email found for writer: {writer_name}")
        if dev_mode:
            logger.info(
                f"Dev mode: skipping {len(writer_emails)} writer email update(s)"
            )
        else:
            update_tracking_writers(config, writer_emails)

        result = result.drop(columns=["Initials", "Assigned To"])
        logger.debug(result)
        logger.info(f"Found {len(result)} new reports")

        return result, config


def get_date_range() -> tuple[date, date] | None:
    """Prompt the user to select a date range (last week or week before)."""
    today = now_business(BUSINESS_TIMEZONE).date()
    days_since_last_sunday = (today.weekday() + 1) % 7
    most_recent_sunday = today - timedelta(days=days_since_last_sunday)
    last_full_week_sunday = most_recent_sunday - timedelta(days=7)
    last_full_week_saturday = last_full_week_sunday + timedelta(days=6)

    week_before_sunday = last_full_week_sunday - timedelta(days=7)
    week_before_saturday = week_before_sunday + timedelta(days=6)

    questions = [
        inquirer.List(
            "date_range",
            message="Select the date range for the report",
            choices=[
                (
                    f"Last week ({last_full_week_sunday.strftime('%m-%d')} to {last_full_week_saturday.strftime('%m-%d')})",
                    (last_full_week_sunday, last_full_week_saturday),
                ),
                (
                    f"Week before last ({week_before_sunday.strftime('%m-%d')} to {week_before_saturday.strftime('%m-%d')})",
                    (week_before_sunday, week_before_saturday),
                ),
            ],
        ),
    ]
    answers = inquirer.prompt(questions)
    if answers:
        date_range = answers["date_range"]
        logger.info(f"Selected range: {date_range[0]} to {date_range[1]}")
        return date_range
    logger.warning("No date range selected. Exiting.")
    return None


def _worker_and_type(
    appointment: Appointment, evaluators: dict[int, dict]
) -> tuple[str, str]:
    """Return the evaluator name and piecework type for an appointment that has
    an NPI and daEval. An ADHD DA is paid as its own ADHDDA type."""
    npi = appointment.get("evaluatorNpi")
    evaluator_info = evaluators.get(npi)  # type: ignore[arg-type]
    evaluator_name = (
        str(evaluator_info["providerName"])
        if evaluator_info and evaluator_info.get("providerName")
        else f"Unknown Evaluator (NPI: {npi})"
    )
    da_eval = appointment.get("daEval")
    if da_eval == "DA" and appointment.get("asdAdhd") == "ADHD":
        return evaluator_name, "ADHDDA"
    return evaluator_name, str(da_eval)


def get_work_counts(
    appointments: list[Appointment],
    evaluators: dict[int, dict],
    report_clients: pd.DataFrame | None = None,
) -> dict[str, dict[str, int]]:
    """Aggregates appointment counts by evaluator by type.

    Returns a dict mapping evaluator name to appointment type counts.
    """
    counts: dict[int | str, dict[str, int]] = defaultdict(lambda: defaultdict(int))
    worker_names: dict[int | str, str] = {}

    for appointment in appointments:
        if appointment.get("cancelled"):
            continue

        npi = appointment.get("evaluatorNpi")
        da_eval = appointment.get("daEval")

        if not npi or not da_eval:
            logger.warning(
                f"Skipping appointment with missing NPI or daEval: {appointment.get('id', 'N/A')}"
            )
            continue

        worker_names[npi], app_type = _worker_and_type(appointment, evaluators)
        counts[npi][app_type] += 1

    if report_clients is not None and not report_clients.empty:
        for _, row in report_clients.iterrows():
            writer_name = row.get("Writer Name", "")
            if writer_name:
                existing_npi = next(
                    (npi for npi, name in worker_names.items() if name == writer_name),
                    None,
                )

                if existing_npi is not None:
                    counts[existing_npi]["REPORT"] = (
                        counts[existing_npi].get("REPORT", 0) + 1
                    )
                else:
                    worker_names[writer_name] = writer_name
                    counts[writer_name]["REPORT"] = (
                        counts[writer_name].get("REPORT", 0) + 1
                    )

    total_work_count = sum(sum(counts.values()) for counts in counts.values())
    logger.info(f"Total work piece count: {total_work_count}")

    return {
        worker_names.get(key, f"Unknown Worker (Key: {key})"): dict(da_eval_counts)
        for key, da_eval_counts in counts.items()
    }


def prepare_summary_data(
    work_counts: dict[str, dict[str, int]], config: Config
) -> list[dict]:
    """Prepares the aggregated appointment counts for the Summary Counts DataFrame.

    The evaluator name appears on its own row, followed by rows with type/count data.
    """
    summary_rows = []

    for worker_name, app_counts in sorted(work_counts.items()):
        summary_rows.append(
            {
                "NAME": worker_name,
                "TYPE": "",
                "COUNT": "",
                "UNIT": "",
                "COST": "",
                "TOTAL PAY": "",
            }
        )

        sorted_app_types = sorted(app_counts.keys())
        evaluator_total = 0.00

        for app_type in sorted_app_types:
            count = app_counts[app_type]
            unit_cost = config.piecework.get_unit_cost(worker_name, app_type)
            total_cost = count * unit_cost
            evaluator_total += total_cost
            summary_rows.append(
                {
                    "NAME": "",
                    "TYPE": app_type,
                    "COUNT": count,
                    "UNIT": unit_cost,
                    "COST": total_cost,
                    "TOTAL PAY": "",
                }
            )

        summary_rows.append(
            {
                "NAME": "",
                "TYPE": "",
                "COUNT": "",
                "UNIT": "",
                "COST": "",
                "TOTAL PAY": evaluator_total,
            }
        )

        summary_rows.append(
            {
                "NAME": "",
                "TYPE": "",
                "COUNT": "",
                "UNIT": "",
                "COST": "",
                "TOTAL PAY": "",
            }
        )

    return summary_rows


def prepare_detail_data(
    appointments: list[Appointment],
    evaluators: dict[int, dict],
    report_clients: pd.DataFrame | None,
) -> tuple[dict[str, list[dict[str, Any]]], list[dict[str, Any]]]:
    """Prepares detail data.

    Returns a dict mapping worker names to their detail rows, and all rows combined.
    """
    worker_details: dict[str, list[dict[str, Any]]] = defaultdict(list)

    for appointment in appointments:
        if appointment.get("cancelled"):
            continue

        if appointment.get("evaluatorNpi") and appointment.get("daEval"):
            evaluator_name, app_type = _worker_and_type(appointment, evaluators)
            row = {
                "WORKER": evaluator_name,
                "CLIENT": appointment.get("clientName", "N/A"),
                "START TIME": appointment.get("startTime").strftime(
                    "%Y-%m-%d %I:%M %p"
                ),
                "TYPE": app_type,
            }
            worker_details[evaluator_name].append(row)

    if report_clients is not None and not report_clients.empty:
        for _, row in report_clients.iterrows():
            writer_name = row.get("Writer Name", "")
            client_name = row.get("Client Name", "")
            if writer_name:
                new_row = {
                    "WORKER": writer_name,
                    "CLIENT": client_name,
                    "START TIME": "N/A",
                    "TYPE": "REPORT",
                }
                worker_details[writer_name].append(new_row)

    combined_detail_rows = []

    for worker, details_list in worker_details.items():
        sorted_details = sorted(
            details_list, key=lambda k: (k["WORKER"], k["START TIME"])
        )
        worker_details[worker] = sorted_details
        combined_detail_rows.extend(sorted_details)

    return worker_details, combined_detail_rows


def _autofit_columns(sheet) -> None:
    for column in sheet.columns:
        max_length = max(
            (len(str(cell.value)) for cell in column if cell.value),
            default=0,
        )
        sheet.column_dimensions[column[0].column_letter].width = min(max_length + 5, 50)


def generate_main_report(
    summary_data: list[dict],
    detail_data: list[dict],
    start_date: date,
    end_date: date,
    config: Config,
    *,
    dev_mode: bool = False,
):
    """Generates a single Excel file with two sheets: Summary and Detail."""
    piecework_output_folder = Path("piecework_output")
    piecework_output_folder.mkdir(parents=True, exist_ok=True)

    filename = (
        piecework_output_folder
        / f"piecework_{start_date.strftime('%y-%m-%d')}_{end_date.strftime('%y-%m-%d')}.xlsx"
    )

    df_summary = pd.DataFrame(summary_data)
    df_detail = pd.DataFrame(detail_data)

    file_generated = False

    try:
        with pd.ExcelWriter(filename, engine="openpyxl") as writer:
            df_summary.to_excel(writer, sheet_name="Summary Counts", index=False)
            df_detail.to_excel(writer, sheet_name="Details", index=False)

            summary_sheet = writer.sheets["Summary Counts"]

            currency_format = '"$"#,##0.00'

            for row_idx, row in enumerate(
                summary_data, start=2
            ):  # start=2 to skip header
                if row.get("UNIT"):
                    summary_sheet.cell(
                        row=row_idx, column=4
                    ).number_format = currency_format

                if row.get("COST"):
                    summary_sheet.cell(
                        row=row_idx, column=5
                    ).number_format = currency_format

                if row.get("TOTAL PAY"):
                    summary_sheet.cell(
                        row=row_idx, column=6
                    ).number_format = currency_format

            last_row = len(df_summary) + 1  # +1 for header row

            summary_sheet.cell(row=last_row + 2, column=1, value="GRAND TOTAL")

            formula = f"=SUM(F2:F{last_row})"

            grand_total_cell = summary_sheet.cell(row=last_row + 2, column=6)
            grand_total_cell.value = formula
            grand_total_cell.number_format = currency_format
            grand_total_cell.font = Font(bold=True)
            grand_total_cell.alignment = Alignment(horizontal="right")

            label_cell = summary_sheet.cell(row=last_row + 2, column=1)
            label_cell.font = Font(bold=True)

            _autofit_columns(summary_sheet)

            detail_sheet = writer.sheets["Details"]
            _autofit_columns(detail_sheet)

        logger.success(f"Wrote Excel file: {filename}")
        file_generated = True

    except Exception:
        logger.exception(f"An error occurred while writing the Excel file {filename}.")

    if file_generated and not dev_mode:
        upload_file_to_drive(filename, config.payroll_folder_id)


def generate_individual_detail_reports(
    worker_details: dict[str, list[dict[str, Any]]],
    start_date: date,
    end_date: date,
    config: Config,
    *,
    dev_mode: bool = False,
    progress_callback: Callable[[int, int], None] | None = None,
):
    """Generates a separate Excel file for each worker's detail data."""
    base_output_folder = Path("piecework_output")

    total_workers = len(worker_details)
    for done, (worker_name, detail_data) in enumerate(worker_details.items(), start=1):
        if progress_callback:
            progress_callback(done, total_workers)
        if not detail_data:
            continue

        safe_worker_name = re.sub(r'[\\/:*?"<>|]', "", worker_name).strip()
        worker_folder = base_output_folder / safe_worker_name
        worker_folder.mkdir(parents=True, exist_ok=True)
        filename = (
            worker_folder
            / f"{safe_worker_name}_{start_date.strftime('%y-%m-%d')}_{end_date.strftime('%y-%m-%d')}.xlsx"
        )
        df_detail = pd.DataFrame(detail_data)

        try:
            with pd.ExcelWriter(filename, engine="openpyxl") as writer:
                df_detail.to_excel(writer, sheet_name="Details", index=False)

                _autofit_columns(writer.sheets["Details"])

            logger.info(f"Wrote individual detail file locally for: {worker_name}")
            if not dev_mode:
                file_link, _folder_link = upload_file_to_drive(
                    filename, config.payroll_folder_id, safe_worker_name
                )

                if not file_link:
                    logger.error(f"Failed to upload {filename} to Google Drive.")
                    continue

        except Exception:
            logger.exception(
                f"An error occurred while writing the individual Excel file for {worker_name}."
            )


def export_kimai_timesheets(
    services: Services,
    config: Config,
    start_date: date,
    end_date: date,
    *,
    dev_mode: bool,
) -> None:
    """Best-effort Kimai timesheet export for the piecework range: writes it to
    piecework_output/ and, outside dev mode, uploads it to the payroll folder.
    Never raises: a Kimai failure must not stop the piecework run."""
    kimai = services.kimai
    if not (kimai and kimai.url and kimai.token):
        logger.info("No Kimai configuration found, skipping Kimai export")
        return

    try:
        export_path = export_timesheets(
            kimai, start_date, end_date, Path("piecework_output")
        )
    except Exception:
        logger.exception("Kimai export failed")
        return

    if export_path and not dev_mode:
        upload_file_to_drive(export_path, config.payroll_folder_id)


def _name_key(name: str) -> str:
    """Normalize a person's name so the same person matches across the
    evaluator list, the piecework config and Kimai."""
    return " ".join(name.split()).casefold()


def history_people(
    evaluators: dict[int, dict], config: Config, kimai_users: list[str]
) -> list[str]:
    """Every person with a name in any work source: evaluators, report
    writers in the piecework config, and Kimai users. Sorted, one entry per
    person."""
    names = [
        str(info["providerName"])
        for info in evaluators.values()
        if info.get("providerName")
    ]
    names += list(config.piecework.payroll_emails)
    names += list(config.piecework.name_map.values())
    names += kimai_users

    people: dict[str, str] = {}
    for name in names:
        if name.strip():
            people.setdefault(_name_key(name), name.strip())
    return sorted(people.values(), key=_name_key)


def build_piece_history(
    appointments: list[Appointment],
    evaluators: dict[int, dict],
    reports: list[dict],
    payroll_emails: dict[str, str],
    business_timezone: str,
) -> dict[str, list[dict[str, Any]]]:
    """Group every appointment and tracked report by the normalized name of
    the person who did it.

    Appointment dates are in business time. Report dates are the payroll run
    that paid the report. Reports with no recorded writer are left out.
    """
    history: dict[str, list[dict[str, Any]]] = defaultdict(list)

    for appointment in appointments:
        if appointment.get("cancelled"):
            continue
        if not appointment.get("evaluatorNpi") or not appointment.get("daEval"):
            continue
        evaluator_name, app_type = _worker_and_type(appointment, evaluators)
        start = utc_to_business(appointment["startTime"], business_timezone)
        history[_name_key(evaluator_name)].append(
            {
                "DATE": start.strftime("%Y-%m-%d"),
                "TIME": start.strftime("%I:%M %p"),
                "CLIENT": appointment.get("clientName") or "N/A",
                "TYPE": app_type,
            }
        )

    writers_by_email = {
        str(email).casefold(): name for name, email in payroll_emails.items()
    }
    unattributed = 0
    for report in reports:
        email = report.get("writerEmail")
        writer = writers_by_email.get(str(email).casefold()) if email else None
        if not writer:
            unattributed += 1
            continue
        history[_name_key(writer)].append(
            {
                "DATE": str(report["trackedDate"]),
                "TIME": "",
                "CLIENT": report.get("clientName") or "N/A",
                "TYPE": "REPORT",
            }
        )
    if unattributed:
        logger.warning(
            f"{unattributed} tracked report(s) have no writer that matches a "
            "payroll email, so they are not in any history export"
        )

    for rows in history.values():
        rows.sort(key=lambda row: (row["DATE"], row["TIME"]))
    return dict(history)


def summarize_history(
    pieces: list[dict[str, Any]], kimai: pd.DataFrame
) -> pd.DataFrame:
    """One row per month with the count of each piece type and the Kimai
    hours logged, followed by a TOTAL row."""
    columns = []
    if pieces:
        df_pieces = pd.DataFrame(pieces)
        columns.append(
            pd.crosstab(df_pieces["DATE"].str[:7], df_pieces["TYPE"]).rename_axis(
                index=None, columns=None
            )
        )
    if not kimai.empty:
        columns.append(
            kimai.groupby(kimai["Date"].str[:7])["Hours"]
            .sum()
            .rename("KIMAI HOURS")
            .rename_axis(None)
        )
    if not columns:
        return pd.DataFrame()

    summary = pd.concat(columns, axis=1).fillna(0).sort_index()
    count_columns = [col for col in summary.columns if col != "KIMAI HOURS"]
    summary[count_columns] = summary[count_columns].astype(int)
    summary.loc["TOTAL"] = summary.sum()
    if "KIMAI HOURS" in summary.columns:
        summary["KIMAI HOURS"] = summary["KIMAI HOURS"].round(2)
    return summary.rename_axis("MONTH").reset_index()


def write_history_file(
    person: str,
    pieces: list[dict[str, Any]],
    kimai: pd.DataFrame,
    output_folder: Path,
) -> Path:
    """Write one person's full work history to an Excel file: a monthly
    summary, every appointment and report, and their Kimai timesheets."""
    output_folder.mkdir(parents=True, exist_ok=True)
    safe_name = re.sub(r'[\\/:*?"<>|]', "", person).strip()
    today = now_business(BUSINESS_TIMEZONE).strftime("%y-%m-%d")
    filename = output_folder / f"{safe_name}_history_{today}.xlsx"

    with pd.ExcelWriter(filename, engine="openpyxl") as writer:
        summarize_history(pieces, kimai).to_excel(
            writer, sheet_name="Summary", index=False
        )
        _autofit_columns(writer.sheets["Summary"])
        if pieces:
            pd.DataFrame(pieces).to_excel(
                writer, sheet_name="Appointments & Reports", index=False
            )
            _autofit_columns(writer.sheets["Appointments & Reports"])
        if not kimai.empty:
            kimai.drop(columns=["User"]).to_excel(
                writer, sheet_name="Kimai", index=False
            )
            _autofit_columns(writer.sheets["Kimai"])
    return filename


def fetch_kimai_history(services: Services) -> pd.DataFrame:
    """All Kimai timesheet entries ever logged, or an empty DataFrame when
    Kimai isn't configured or can't be reached."""
    kimai = services.kimai
    if not (kimai and kimai.url and kimai.token):
        logger.info("No Kimai configuration found, history will not include Kimai")
        return pd.DataFrame()
    try:
        rows = fetch_timesheet_rows(kimai)
    except Exception:
        logger.exception("Kimai history fetch failed")
        rows = None
    if rows is None:
        logger.error("Could not fetch Kimai timesheets, history will not include Kimai")
        return pd.DataFrame()
    return rows


def export_work_history(services: Services, config: Config) -> None:
    """Prompt for one or more people and write each one's full work history
    (appointments, paid reports and Kimai timesheets) to piecework_output/history/."""
    evaluators = get_all_evaluators_info(config)
    kimai = fetch_kimai_history(services)
    kimai_users = sorted(kimai["User"].unique()) if not kimai.empty else []

    people = history_people(evaluators, config, kimai_users)
    if not people:
        logger.error("No people found to export history for")
        return

    answers = inquirer.prompt(
        [
            inquirer.Checkbox(
                "people",
                message="Select the people to export work history for (space to select, enter to confirm)",
                choices=people,
            )
        ]
    )
    if not answers or not answers["people"]:
        logger.info("No one selected. Exiting.")
        return
    selected: list[str] = answers["people"]
    selected_keys = {_name_key(name) for name in selected}

    npis = [
        npi
        for npi, info in evaluators.items()
        if info.get("providerName")
        and _name_key(str(info["providerName"])) in selected_keys
    ]
    pieces_by_person = build_piece_history(
        get_appointment_history(config, npis),
        evaluators,
        get_report_history(config),
        dict(config.piecework.payroll_emails),
        config.business_timezone,
    )
    kimai_keys = kimai["User"].map(_name_key) if not kimai.empty else None

    output_folder = Path("piecework_output") / "history"
    for person in selected:
        key = _name_key(person)
        pieces = pieces_by_person.get(key, [])
        person_kimai = (
            kimai[kimai_keys == key] if kimai_keys is not None else pd.DataFrame()
        )
        if not pieces and person_kimai.empty:
            logger.warning(f"No work history found for {person}")
            continue
        filename = write_history_file(person, pieces, person_kimai, output_folder)
        logger.success(
            f"Wrote history for {person}: {len(pieces)} appointment(s) and "
            f"report(s), {len(person_kimai)} Kimai entries -> {filename}"
        )


@app.command()
def main(
    dev: bool = typer.Option(
        False,
        "--dev",
        help="Run in dev mode (do not upload to Google Drive)",
    ),
    force_ready_clients: str = typer.Option(
        "",
        "--force-ready-clients",
        help=(
            "Comma-separated client IDs to force through as billed and ready "
            "for report payment, overriding just the billing/review columns "
            "on their existing punch list rows (name, evaluator, assigned "
            "writer, etc. are left as-is). For testing without editing the "
            "real sheet."
        ),
    ),
    history: bool = typer.Option(
        False,
        "--history",
        help=(
            "Instead of the weekly payroll run, export the full work history "
            "(appointments, paid reports and Kimai timesheets) for one or more "
            "people you pick. Writes to piecework_output/history/ and changes "
            "nothing in the database or on Drive."
        ),
    ),
):
    """Main function to run piecework."""
    dev_mode = dev
    force_ready_client_ids = [
        int(cid.strip()) for cid in force_ready_clients.split(",") if cid.strip()
    ]

    services, config = load_config()

    if history:
        export_work_history(services, config)
        return

    date_range = get_date_range()

    if not date_range:
        return

    start_date, end_date = date_range

    export_kimai_timesheets(services, config, start_date, end_date, dev_mode=dev_mode)

    evaluators = get_all_evaluators_info(config)
    if not evaluators:
        logger.error("Could not load evaluator information. Aborting.")
        return

    appointments = get_appointments(config, start_date, end_date)
    if not appointments:
        logger.info("No appointments found for the selected range.")
        appointments = []

    try:
        report_clients, config = get_report_clients(
            config,
            force_ready_client_ids=force_ready_client_ids,
            dev_mode=dev_mode,
        )
    except Exception:
        logger.exception("Failed to fetch report clients.")
        report_clients = None

    if not appointments and (report_clients is None or report_clients.empty):
        logger.info("No appointments or report writing entries found.")
        return

    appointment_counts = get_work_counts(appointments, evaluators, report_clients)
    summary_data = prepare_summary_data(appointment_counts, config)
    worker_details, combined_detail_data = prepare_detail_data(
        appointments, evaluators, report_clients
    )

    if not summary_data and not combined_detail_data:
        logger.info("No valid appointments found to include in the report.")
        return

    with track_task(
        config,
        "piecework_report",
        "Generating piecework report",
        dev_mode=dev_mode,
    ) as task:
        if task is None:
            logger.info(
                "Skipping run: a previous piecework report run is still in progress."
            )
            return

        generate_main_report(
            summary_data,
            combined_detail_data,
            start_date,
            end_date,
            config,
            dev_mode=dev_mode,
        )
        generate_individual_detail_reports(
            worker_details,
            start_date,
            end_date,
            config,
            dev_mode=dev_mode,
            progress_callback=task.progress,
        )


if __name__ == "__main__":
    add_run_log_sink("piecework")
    app()
