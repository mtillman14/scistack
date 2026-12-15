"""Surrounding whitespace is not part of a name (user, 2026-12-15).

scistack-debug.log 2026-12-15: one subject's spreadsheet headed a column
``" ROM - Left"``, so ROM_df held ``"ROM - Left"`` AND ``" ROM - Left"``,
each NaN where the other was filled, and a bar plot drew three columns for
two. The rules live in ``sciduckdb.codec``: ``schema_str`` (a key value),
``trimmed_names`` (column names on a save) and ``differing_by_whitespace``
(what a reader of stored names warns about).
"""

import logging

from sciduckdb import differing_by_whitespace, schema_str, trimmed_names


def test_a_key_value_is_spelled_without_surrounding_whitespace():
    assert schema_str(" Hip ") == "Hip"
    assert schema_str("Hip Passive") == "Hip Passive", "inner whitespace is the value"
    assert schema_str("\tE01\n") == "E01"
    assert schema_str(1.0) == "1" and schema_str(3) == "3"


def test_a_value_of_only_whitespace_is_left_alone():
    assert schema_str("  ") == "  ", "trimming it would make it the empty value"


def test_trimming_a_key_value_is_said_once(caplog):
    with caplog.at_level(logging.WARNING, logger="sciduck"):
        schema_str(" said-once-value")
        schema_str(" said-once-value")
    said = [r for r in caplog.records if "said-once-value" in r.getMessage()]
    assert len(said) == 1 and "[whitespace]" in said[0].getMessage()


def test_column_names_are_trimmed():
    renames, kept = trimmed_names(["group", " ROM - Left", "ROM - Right ", 3])
    assert renames == {" ROM - Left": "ROM - Left", "ROM - Right ": "ROM - Right"}
    assert kept == []


def test_a_name_that_would_collide_is_kept_and_reported():
    """Two columns of one table cannot become one."""
    renames, kept = trimmed_names(["ROM - Left", " ROM - Left", "  "])
    assert renames == {}
    assert kept == [(" ROM - Left", "ROM - Left"), ("  ", "")]
    # Two untrimmed spellings of one name: the first is trimmed, the second kept.
    renames, kept = trimmed_names([" a", "a "])
    assert renames == {" a": "a"} and kept == [("a ", "a")]


def test_names_alike_but_for_whitespace_are_found():
    assert differing_by_whitespace(["ROM - Left", "ROM - Right", " ROM - Left"]) == [["ROM - Left", " ROM - Left"]]
    assert differing_by_whitespace(["a", "b", "a"]) == [], "the same name twice is not a difference"
    assert differing_by_whitespace([]) == []
