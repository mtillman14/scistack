"""``PathInput.never_matches``: a location its files can never be at, told
without the disk. The 6MWT GaitRite loader said "can't tell if there is a file
here" at task=ROM on a Mac without the lab drive (2026-12-26)."""

import pytest

from scifor import PathInput


def _why(template="{subject}/{task}/{trial}.csv", key_regex=None, aliases=None, **location):
    pi = PathInput(template, name="GR", root_folder="Y:\\Lab", key_regex=key_regex, aliases=aliases)
    return pi.never_matches(location)


def test_a_literal_pattern_names_the_value():
    assert _why(key_regex={"task": "6MWT"}, subject="S1", task="ROM") == "GR only covers task=6MWT"
    assert _why(key_regex={"task": "6MWT"}, subject="S1", task="6MWT") is None


def test_a_pattern_is_quoted_as_it_is():
    assert _why(key_regex={"subject": r"S\d{2}"}, subject="P01") == r"GR only covers subject matching S\d{2}"


@pytest.mark.parametrize("location", [{}, {"task": None}, {"session": "A"}])
def test_unknown_keys_rule_nothing_out(location):
    assert _why(key_regex={"task": "6MWT"}, **location) is None


def test_no_pattern_rules_nothing_out():
    assert _why(subject="S1", task="ROM") is None


def test_a_number_may_have_leading_zeros_on_disk():
    assert _why(key_regex={"trial": r"\d{3}"}, trial="1") is None
    assert _why(key_regex={"trial": r"\d{3}"}, trial=1) is None
    assert _why(key_regex={"trial": r"\d{3}"}, trial="1.5") is None
    assert _why(key_regex={"trial": r"\d{3}"}, trial="slow") is not None


def test_an_aliased_value_matches_by_its_spelling():
    kw = {"key_regex": {"task": r"\d{2}"}, "aliases": {"task": {"BL": ["Baseline"]}}}
    assert _why(task="BL", **kw) is None
    assert _why(task="POST", **kw) is not None
