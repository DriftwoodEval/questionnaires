import pytest

from utils.custom_types import RecordsContact
from utils.records import (
    RecordsRequestError,
    classify_failure,
    normalize_district,
    resolve_school_contact,
)


class TestNormalizeDistrict:
    @pytest.mark.parametrize(
        ("name", "expected"),
        [
            (None, ""),
            ("", ""),
            ("Charleston County School District", "charleston"),
            ("Berkeley County", "berkeley"),
            ("Berkley County", "berkeley"),
            ("Berkley County School District", "berkeley"),
            ("  Dorchester   School District  ", "dorchester"),
        ],
    )
    def test_normalize_district(self, name, expected):
        assert normalize_district(name) == expected


class TestResolveSchoolContact:
    @pytest.mark.parametrize(
        ("query", "expected_name"),
        [
            ("Charleston", "charleston"),
            ("ccsd", "charleston"),
            ("berkeley", None),
        ],
    )
    def test_resolve_school_contact(self, query, expected_name):
        contacts = {
            "charleston": RecordsContact(email="a@example.com", aliases=["CCSD"]),
        }
        name, contact = resolve_school_contact(query, contacts)
        assert name == expected_name
        assert contact is contacts.get(expected_name)


class TestClassifyFailure:
    @pytest.mark.parametrize(
        ("error", "expected"),
        [
            (Exception("portal not opened"), ("portal not opened", False)),
            (Exception("docs not signed"), ("docs not signed", False)),
            (
                RecordsRequestError("District does not match the DB"),
                ("District does not match the DB", True),
            ),
            (Exception("driver crashed"), ("Unhandled error for Jane Doe", True)),
        ],
    )
    def test_classify_failure(self, error, expected):
        assert classify_failure(error, "Jane Doe") == expected
