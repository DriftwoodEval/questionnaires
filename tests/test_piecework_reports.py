"""Tests for the pure aggregation/formatting functions in the piecework.py script.

No business logic below is mocked.
"""

from datetime import date, datetime

import pandas as pd
import pytest

from utils.custom_types import PieceworkConfig, PieceworkCosts


@pytest.fixture(scope="module")
def piecework_module():
    import piecework  # noqa: PLC0415

    return piecework


def make_appointment(
    *,
    evaluator_npi: int | None = 111,
    da_eval: str | None = "EVAL",
    asd_adhd=None,
    cancelled=False,
    client_name="Client A",
    start_time=datetime(2024, 1, 1, 10, 0),
):
    return {
        "id": "1",
        "evaluatorNpi": evaluator_npi,
        "clientName": client_name,
        "startTime": start_time,
        "daEval": da_eval,
        "asdAdhd": asd_adhd,
        "cancelled": cancelled,
        "placeholder": False,
        "locationKey": "main",
        "calendarEventId": "cal-1",
    }


EVALUATORS = {111: {"providerName": "Dr. A"}, 222: {"providerName": "Dr. B"}}


class TestGetWorkCounts:
    @pytest.mark.parametrize(
        ("appointments", "report_clients", "expected"),
        [
            (
                [
                    make_appointment(evaluator_npi=111, da_eval="EVAL"),
                    make_appointment(evaluator_npi=111, da_eval="EVAL"),
                    make_appointment(evaluator_npi=222, da_eval="DA"),
                ],
                None,
                {"Dr. A": {"EVAL": 2}, "Dr. B": {"DA": 1}},
            ),
            (
                [make_appointment(evaluator_npi=111, da_eval="EVAL", cancelled=True)],
                None,
                {},
            ),
            (
                [make_appointment(evaluator_npi=111, da_eval="DA", asd_adhd="ADHD")],
                None,
                {"Dr. A": {"ADHDDA": 1}},
            ),
            (
                [
                    make_appointment(evaluator_npi=None, da_eval="EVAL"),
                    make_appointment(evaluator_npi=111, da_eval=None),
                ],
                None,
                {},
            ),
            (
                [make_appointment(evaluator_npi=999, da_eval="EVAL")],
                None,
                {"Unknown Evaluator (NPI: 999)": {"EVAL": 1}},
            ),
            (
                [make_appointment(evaluator_npi=111, da_eval="EVAL")],
                pd.DataFrame([{"Writer Name": "Dr. A"}]),
                {"Dr. A": {"EVAL": 1, "REPORT": 1}},
            ),
            (
                [],
                pd.DataFrame([{"Writer Name": "Freelancer"}]),
                {"Freelancer": {"REPORT": 1}},
            ),
        ],
        ids=[
            "counts_by_evaluator_and_type",
            "cancelled_appointments_excluded",
            "da_with_adhd_diagnosis_counted_separately",
            "missing_npi_or_daeval_skipped",
            "unknown_evaluator_gets_placeholder_name",
            "report_clients_add_report_counts_to_existing_evaluator",
            "report_clients_with_unknown_writer_creates_new_entry",
        ],
    )
    def test_get_work_counts(
        self, piecework_module, appointments, report_clients, expected
    ):
        counts = piecework_module.get_work_counts(
            appointments, EVALUATORS, report_clients
        )
        assert counts == expected


class TestPrepareSummaryData:
    def test_builds_name_type_and_total_rows(self, piecework_module, config_factory):
        config = config_factory(
            piecework=PieceworkConfig(
                costs={"default": PieceworkCosts(DA=10.0, EVAL=20.0)},
                name_map={},
                payroll_emails={},
            )
        )
        work_counts = {"Dr. A": {"DA": 2, "EVAL": 1}}
        rows = piecework_module.prepare_summary_data(work_counts, config)

        assert rows[0] == {
            "NAME": "Dr. A",
            "TYPE": "",
            "COUNT": "",
            "UNIT": "",
            "COST": "",
            "TOTAL PAY": "",
        }
        assert rows[1]["TYPE"] == "DA"
        assert rows[1]["COUNT"] == 2
        assert rows[1]["UNIT"] == 10.0
        assert rows[1]["COST"] == 20.0
        assert rows[2]["TYPE"] == "EVAL"
        assert rows[2]["COST"] == 20.0
        assert rows[3]["TOTAL PAY"] == 40.0
        assert rows[4] == {
            "NAME": "",
            "TYPE": "",
            "COUNT": "",
            "UNIT": "",
            "COST": "",
            "TOTAL PAY": "",
        }

    def test_workers_sorted_alphabetically(self, piecework_module, config_factory):
        config = config_factory(
            piecework=PieceworkConfig(
                costs={"default": PieceworkCosts(DA=10.0)},
                name_map={},
                payroll_emails={},
            )
        )
        work_counts = {"Zed": {"DA": 1}, "Alice": {"DA": 1}}
        rows = piecework_module.prepare_summary_data(work_counts, config)
        name_rows = [r["NAME"] for r in rows if r["NAME"]]
        assert name_rows == ["Alice", "Zed"]


class TestPrepareDetailData:
    def test_builds_rows_per_worker(self, piecework_module):
        appointments = [
            make_appointment(
                evaluator_npi=111,
                da_eval="EVAL",
                client_name="Client A",
                start_time=datetime(2024, 1, 2, 9, 0),
            ),
        ]
        details, combined = piecework_module.prepare_detail_data(
            appointments, EVALUATORS, None
        )
        assert details["Dr. A"] == [
            {
                "WORKER": "Dr. A",
                "CLIENT": "Client A",
                "START TIME": "2024-01-02 09:00 AM",
                "TYPE": "EVAL",
            }
        ]
        assert combined == details["Dr. A"]

    def test_cancelled_appointments_excluded(self, piecework_module):
        appointments = [make_appointment(cancelled=True)]
        _details, combined = piecework_module.prepare_detail_data(
            appointments, EVALUATORS, None
        )
        assert combined == []

    def test_report_clients_add_report_rows(self, piecework_module):
        report_clients = pd.DataFrame(
            [{"Writer Name": "Dr. A", "Client Name": "Client B"}]
        )
        details, _combined = piecework_module.prepare_detail_data(
            [], EVALUATORS, report_clients
        )
        assert details["Dr. A"] == [
            {
                "WORKER": "Dr. A",
                "CLIENT": "Client B",
                "START TIME": "N/A",
                "TYPE": "REPORT",
            }
        ]

    def test_details_sorted_by_start_time_within_worker(self, piecework_module):
        appointments = [
            make_appointment(client_name="Later", start_time=datetime(2024, 1, 5)),
            make_appointment(client_name="Earlier", start_time=datetime(2024, 1, 1)),
        ]
        details, _combined = piecework_module.prepare_detail_data(
            appointments, EVALUATORS, None
        )
        clients_in_order = [row["CLIENT"] for row in details["Dr. A"]]
        assert clients_in_order == ["Earlier", "Later"]


class TestHistoryPeople:
    def test_merges_sources_case_insensitively(self, piecework_module, config_factory):
        config = config_factory(
            piecework=PieceworkConfig(
                costs={},
                name_map={"ZW": "Zed Writer"},
                payroll_emails={"dr. a": "a@example.com"},
            )
        )
        people = piecework_module.history_people(
            EVALUATORS, config, ["Kimai Only", "zed  writer"]
        )
        assert people == ["Dr. A", "Dr. B", "Kimai Only", "Zed Writer"]


class TestBuildPieceHistory:
    def test_groups_appointments_and_reports_by_person(self, piecework_module):
        appointments = [
            make_appointment(
                evaluator_npi=111,
                da_eval="DA",
                client_name="Client A",
                # 15:00 UTC is 10:00 in New York in January.
                start_time=datetime(2024, 1, 2, 15, 0),
            ),
            make_appointment(evaluator_npi=111, cancelled=True),
        ]
        reports = [
            {
                "clientId": 1,
                "clientName": "Client B",
                "trackedDate": date(2024, 1, 1),
                "writerEmail": "A@example.com",
            },
            {
                "clientId": 2,
                "clientName": "Client C",
                "trackedDate": date(2024, 1, 3),
                "writerEmail": None,
            },
        ]
        history = piecework_module.build_piece_history(
            appointments,
            EVALUATORS,
            reports,
            {"Dr. A": "a@example.com"},
            "America/New_York",
        )
        assert history == {
            "dr. a": [
                {
                    "DATE": "2024-01-01",
                    "TIME": "",
                    "CLIENT": "Client B",
                    "TYPE": "REPORT",
                },
                {
                    "DATE": "2024-01-02",
                    "TIME": "10:00 AM",
                    "CLIENT": "Client A",
                    "TYPE": "DA",
                },
            ]
        }


class TestSummarizeHistory:
    def test_counts_and_hours_by_month_with_total(self, piecework_module):
        pieces = [
            {"DATE": "2024-01-02", "TIME": "", "CLIENT": "A", "TYPE": "DA"},
            {"DATE": "2024-01-20", "TIME": "", "CLIENT": "B", "TYPE": "DA"},
            {"DATE": "2024-03-01", "TIME": "", "CLIENT": "C", "TYPE": "REPORT"},
        ]
        kimai = pd.DataFrame(
            [
                {"Date": "2024-02-05", "Hours": 1.5},
                {"Date": "2024-02-06", "Hours": 2.25},
            ]
        )
        summary = piecework_module.summarize_history(pieces, kimai)
        assert summary.to_dict("records") == [
            {"MONTH": "2024-01", "DA": 2, "REPORT": 0, "KIMAI HOURS": 0.0},
            {"MONTH": "2024-02", "DA": 0, "REPORT": 0, "KIMAI HOURS": 3.75},
            {"MONTH": "2024-03", "DA": 0, "REPORT": 1, "KIMAI HOURS": 0.0},
            {"MONTH": "TOTAL", "DA": 2, "REPORT": 1, "KIMAI HOURS": 3.75},
        ]

    def test_empty_history_is_empty(self, piecework_module):
        assert piecework_module.summarize_history([], pd.DataFrame()).empty
