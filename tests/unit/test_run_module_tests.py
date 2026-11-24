from scripts.run_module_tests import find_module_test_dirs


def make_test_dir(root, relative, has_tests=True):
    directory = root / relative
    directory.mkdir(parents=True)
    if has_tests:
        (directory / "test_example.py").write_text("")
    return directory


def test_finds_stage_and_analysis_tests_and_skips_empty_dirs(tmp_path):
    publish = make_test_dir(tmp_path, "stages/publish/tests")
    analysis = make_test_dir(tmp_path, "analysis/tests")
    make_test_dir(tmp_path, "stages/match/tests", has_tests=False)

    assert find_module_test_dirs(tmp_path) == sorted([publish, analysis])


def test_returns_nothing_before_any_module_has_tests(tmp_path):
    make_test_dir(tmp_path, "stages/ingest/tests", has_tests=False)

    assert find_module_test_dirs(tmp_path) == []
