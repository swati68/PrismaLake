"""Unit tests for Member 2 text preprocessing and skill extraction."""

import math

import pytest

from stages.features.core import (
    SKILL_ALIASES,
    TextFeatures,
    clean_text,
    extract_features,
    find_skill_counts,
    split_sentences,
)


def test_clean_text_lowercases_skips_missing_and_keeps_lines():
    assert clean_text("Java  Dev", None, float("nan"), "  SQL\tExpert ") == "java dev\nsql expert"


def test_symbols_survive_for_csharp_cpp_dotnet():
    counts = find_skill_counts(clean_text("I use C#, C++ and .NET Core daily."))
    assert {"c#", "c++", ".net"} <= set(counts)


def test_whole_word_matching_avoids_false_hits():
    counts = find_skill_counts(clean_text("I like javascript and mysql. Let's go to the rest."))
    assert "java" not in counts
    assert "sql" not in counts
    assert "javascript" in counts and "mysql" in counts
    assert "golang" not in counts and "rest api" not in counts


def test_longest_alias_wins():
    counts = find_skill_counts(clean_text("Built apps in React Native."))
    assert "react native" in counts
    assert "react" not in counts


def test_version_numbers_do_not_split_sentences():
    assert split_sentences("1c 8.2, 8.3 programming. reports") == [
        "1c 8.2, 8.3 programming.",
        "reports",
    ]


def test_real_style_candidate_example():
    text = (
        "1 am an 1C developer. I deployed an 1C to typographical factory in Ukraine. "
        "I took part in planning, designing and supporting systems of 1C. "
        "I create modules for exchange data between 1C and web services using HTTP "
        "or Rest API. I use XML and JSON files for exchange data between 1C. "
        "I enjoy mentoring junior colleagues."
    )
    f = extract_features("1C developer", text, None)
    assert f.skills == ["1c", "json", "rest api", "xml"]
    assert 0.0 < f.unmapped_text_ratio < 1.0
    assert 0.0 < f.extraction_confidence <= 1.0


def test_job_list_lines_are_sentences():
    f = extract_features("DevOps", "Requirements:\nDocker\nKubernetes\nTeam spirit", None)
    assert f.skills == ["docker", "kubernetes"]
    # Words: devops(1) requirements:(1) docker(1) kubernetes(1) team spirit(2)
    # Unmapped words = 1 + 1 + 2 = 4 of 6
    assert f.unmapped_text_ratio == pytest.approx(4 / 6)


def test_fixture_style_row():
    f = extract_features(
        "Synthetic profile 1",
        "Synthetic profile 1. Experience with sql. Career context retained.",
        "sql",
    )
    assert f.skills == ["sql"]
    assert f.text_length == 13
    # Only "experience with sql." (3 words) and "sql" (1 word) are mapped
    assert f.unmapped_text_ratio == pytest.approx(9 / 13)
    # 1 skill found, confirmed by the skills field: 0.5*(1/5) + 0.5*1
    assert f.extraction_confidence == pytest.approx(0.6)


@pytest.mark.parametrize(
    "title, body, skills", [(None, None, None), ("", "", ""), (" ", "\n", None)]
)
def test_empty_text_gives_documented_defaults(title, body, skills):
    assert extract_features(title, body, skills) == TextFeatures()


def test_no_skills_found():
    f = extract_features(None, "I enjoy hiking and reading.", None)
    assert f.skills == []
    assert f.extraction_confidence == 0.0
    assert f.unmapped_text_ratio == 1.0
    assert f.text_length == 5


def test_outputs_are_bounded_and_deterministic():
    f1 = extract_features("Python dev", "Python, Docker, AWS. Docker again.", "python")
    f2 = extract_features("Python dev", "Python, Docker, AWS. Docker again.", "python")
    assert f1 == f2
    assert 0.0 <= f1.extraction_confidence <= 1.0
    assert 0.0 <= f1.unmapped_text_ratio <= 1.0
    assert not math.isnan(f1.extraction_confidence)


def test_every_alias_maps_to_its_own_skill():
    for skill, aliases in SKILL_ALIASES.items():
        for alias in aliases:
            counts = find_skill_counts(clean_text(f"experience with {alias} here"))
            assert skill in counts, (skill, alias)


def test_ratio_uses_same_word_unit_as_text_length():
    f = extract_features(None, "Python developer. I love long walks on the beach.", None)
    unmapped_words = round(f.unmapped_text_ratio * f.text_length)
    assert f.text_length == 9
    assert unmapped_words == 7
