import pytest

from job_processing_demo.cli import main


def test_cli_runs_configured_producers_and_consumers(capsys: pytest.CaptureFixture[str]) -> None:
    exit_code = main(["--producers", "2", "--consumers", "2"])

    captured = capsys.readouterr()

    assert exit_code == 0
    assert captured.out.count("producer-1 message-1") == 1
    assert captured.out.count("producer-2 message-1") == 1
    assert "processed=2" in captured.out
    assert "remaining=0" in captured.out


def test_cli_does_not_print_produced_jobs_without_consumers(
    capsys: pytest.CaptureFixture[str],
) -> None:
    exit_code = main(["--producers", "1", "--consumers", "0"])

    captured = capsys.readouterr()

    assert exit_code == 0
    assert "producer-1 message-1" not in captured.out
    assert "processed=0" in captured.out
    assert "remaining=1" in captured.out


def test_cli_can_process_immediate_scheduled_jobs(capsys: pytest.CaptureFixture[str]) -> None:
    exit_code = main(["--producers", "1", "--consumers", "1", "--enable-scheduling", "true"])

    captured = capsys.readouterr()

    assert exit_code == 0
    assert captured.out.count("producer-1 message-1") == 1
    assert "processed=1" in captured.out
    assert "remaining=0" in captured.out
    assert "scheduled_remaining=0" in captured.out
