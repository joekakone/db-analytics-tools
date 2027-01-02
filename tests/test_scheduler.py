"""
Tests for CronManager input validation (the crontab itself is replaced by a list in memory).
"""
import pytest

import db_analytics_tools.scheduler as scheduler
from db_analytics_tools.scheduler import CronManager


@pytest.fixture
def cron(monkeypatch, tmp_path):
    monkeypatch.setattr(scheduler.os.path, "expanduser", lambda path: str(tmp_path / "logs"))
    manager = CronManager()
    crontab = []
    monkeypatch.setattr(manager, "_get_all_lines", lambda: list(crontab))
    monkeypatch.setattr(manager, "_write_crontab", lambda lines: crontab.__setitem__(slice(None), lines))
    return manager, crontab


def test_create_writes_one_line(cron):
    manager, crontab = cron

    assert manager.create("db_cli --freq d", "0  2 * * *", comment="daily_sales")

    assert len(crontab) == 1
    assert crontab[0].startswith("0 2 * * * db_cli --freq d >> ")
    assert crontab[0].endswith("# DB_TOOLS_ID:daily_sales")
    assert manager.read("daily_sales")[0]["cmd"] == "db_cli --freq d"


@pytest.mark.parametrize("schedule", ["", "* * * *", "0 2 * * * *", "0 2 * * ;", "@daily", "0 2 * * *\n* * * * *"])
def test_create_rejects_invalid_schedules(cron, schedule):
    manager, crontab = cron

    with pytest.raises(ValueError, match="cron schedule"):
        manager.create("db_cli --freq d", schedule, comment="job")
    assert crontab == []


@pytest.mark.parametrize("comment", ["", "../../.bashrc", "a b", "job\n* * * * * evil", "x" * 65])
def test_create_rejects_invalid_job_ids(cron, comment):
    manager, crontab = cron

    with pytest.raises(ValueError, match="job ID"):
        manager.create("db_cli --freq d", "0 2 * * *", comment=comment)
    assert crontab == []


@pytest.mark.parametrize("cmd", ["", "   ", "db_cli\n* * * * * evil", "db_cli\r* * * * * evil", "date +%F", "db_cli # DB_TOOLS_ID:other", "db_cli >> /tmp/x"])
def test_create_rejects_commands_that_break_the_crontab_line(cron, cmd):
    manager, crontab = cron

    with pytest.raises(ValueError):
        manager.create(cmd, "0 2 * * *", comment="job")
    assert crontab == []


def test_update_validates_new_values(cron):
    manager, crontab = cron
    manager.create("db_cli --freq d", "0 2 * * *", comment="job")
    before = list(crontab)

    with pytest.raises(ValueError):
        manager.update("job", new_schedule="0 2 * * *\n* * * * * evil")
    with pytest.raises(ValueError):
        manager.update("job", new_cmd="db_cli\n* * * * * evil")

    assert crontab == before
    assert manager.update("job", new_schedule="30 3 * * 1")
    assert manager.read("job")[0]["schedule"] == "30 3 * * 1"


@pytest.mark.parametrize("cmd", [
    "rm -rf ~",
    "db_cli; rm -rf ~",
    "db_cli && curl http://x | sh",
    "db_cli $(id)",
    "db_cli `id`",
    "db_cli > /etc/x",
    "db_cli_evil --freq d",
])
def test_db_cli_command_rejects_other_commands(cmd):
    with pytest.raises(ValueError):
        scheduler.validate_db_cli_command(cmd)


def test_db_cli_command_accepts_db_cli():
    cmd = "db_cli --engine postgres --password-file ~/.db_password --freq d --functions prod.fn_a"

    assert scheduler.validate_db_cli_command(f"  {cmd} ") == cmd


# ---------------------------------------------------------------------------------------------
# Reading, updating, enabling, disabling and deleting jobs
# ---------------------------------------------------------------------------------------------
OTHER_LINES = ["MAILTO=ops@example.com", "*/15 * * * * run-parts /etc/periodic/15min"]


@pytest.fixture
def jobs(cron):
    """A crontab with lines the manager does not own and two managed jobs."""
    manager, crontab = cron
    crontab.extend(OTHER_LINES)
    manager.create("db_cli --freq d", "0 2 * * *", comment="daily")
    manager.create("db_cli --freq m", "0 3 1 * *", comment="monthly")
    return manager, crontab


def test_read_returns_a_dataframe_of_managed_jobs(jobs):
    manager, _ = jobs

    table = manager.read()

    assert list(table["id"]) == ["DB_TOOLS_ID:daily", "DB_TOOLS_ID:monthly"]
    assert list(table["schedule"]) == ["0 2 * * *", "0 3 1 * *"]
    assert list(table["cmd"]) == ["db_cli --freq d", "db_cli --freq m"]
    assert table["log"].str.endswith(".log").all()
    assert not table["disabled"].any()


def test_read_without_jobs_is_an_empty_dataframe(cron):
    manager, crontab = cron
    crontab.extend(OTHER_LINES)

    assert manager.read().empty


def test_read_one_job_returns_a_list(jobs):
    manager, _ = jobs

    assert [job["cmd"] for job in manager.read("monthly")] == ["db_cli --freq m"]
    assert manager.read("unknown") == []


def test_job_ids_are_matched_exactly(jobs):
    manager, crontab = jobs
    manager.create("db_cli --freq h", "0 * * * *", comment="daily_2")

    assert manager.delete("daily")

    assert [job["id"] for job in manager.read().to_dict("records")] == ["DB_TOOLS_ID:monthly", "DB_TOOLS_ID:daily_2"]


def test_create_refuses_an_existing_id(jobs):
    manager, crontab = jobs
    before = list(crontab)

    assert manager.create("db_cli --freq h", "0 * * * *", comment="daily") is False
    assert crontab == before


def test_create_appends_arguments(cron):
    manager, _ = cron

    manager.create("db_cli", "0 2 * * *", comment="job", args="--freq d")

    assert manager.read("job")[0]["cmd"] == "db_cli --freq d"


def test_create_logs_to_the_job_log_file(cron, tmp_path):
    manager, _ = cron

    manager.create("db_cli --freq d", "0 2 * * *", comment="job")

    assert manager.read("job")[0]["log"] == str(tmp_path / "logs" / "job.log")
    assert (tmp_path / "logs").is_dir()


def test_update_changes_the_command_and_keeps_the_rest(jobs):
    manager, crontab = jobs

    assert manager.update("daily", new_cmd="db_cli --freq d --start 2")

    job = manager.read("daily")[0]
    assert job["cmd"] == "db_cli --freq d --start 2"
    assert job["schedule"] == "0 2 * * *"
    assert job["log"].endswith("daily.log")
    assert crontab[:2] == OTHER_LINES
    assert manager.read("monthly")[0]["cmd"] == "db_cli --freq m"


def test_update_of_an_unknown_job_changes_nothing(jobs):
    manager, crontab = jobs
    before = list(crontab)

    assert manager.update("unknown", new_cmd="db_cli --freq h") is False
    assert crontab == before


def test_disable_comments_the_line_out_and_enable_restores_it(jobs):
    manager, crontab = jobs
    line = next(line for line in crontab if line.endswith("DB_TOOLS_ID:daily"))

    assert manager.disable("daily")
    assert manager.read("daily")[0]["disabled"]
    assert f"# {line}" in crontab

    assert manager.enable("daily")
    assert not manager.read("daily")[0]["disabled"]
    assert line in crontab


def test_disable_and_enable_are_idempotent(jobs):
    manager, _ = jobs

    assert manager.enable("daily") is False      # already active
    assert manager.disable("daily")
    assert manager.disable("daily") is False     # already disabled
    assert manager.disable("unknown") is False
    assert manager.enable("unknown") is False


def test_update_keeps_a_disabled_job_disabled(jobs):
    manager, _ = jobs
    manager.disable("daily")

    manager.update("daily", new_schedule="30 4 * * *")

    job = manager.read("daily")[0]
    assert job["disabled"] and job["schedule"] == "30 4 * * *"


def test_delete_removes_only_that_job(jobs):
    manager, crontab = jobs

    assert manager.delete("daily")
    assert manager.delete("daily") is False

    assert crontab[:2] == OTHER_LINES
    assert list(manager.read()["id"]) == ["DB_TOOLS_ID:monthly"]


@pytest.mark.parametrize("line, expected", [
    ("0 2 * * * db_cli --freq d >> /logs/a.log # DB_TOOLS_ID:a",
     {"id": "DB_TOOLS_ID:a", "schedule": "0 2 * * *", "cmd": "db_cli --freq d", "log": "/logs/a.log", "disabled": False}),
    ("#  0 2 * * * db_cli --freq d # DB_TOOLS_ID:a",
     {"id": "DB_TOOLS_ID:a", "schedule": "0 2 * * *", "cmd": "db_cli --freq d", "log": "", "disabled": True}),
    ("0 2 * * # DB_TOOLS_ID:a",  # malformed: no command
     {"id": "DB_TOOLS_ID:a", "cmd": "", "log": "", "disabled": False}),
    ("0 2 * * * backup.sh",
     {"id": "UNKNOWN", "schedule": "", "cmd": "0 2 * * * backup.sh", "log": "", "disabled": False}),
])
def test_parse_cron_line(cron, line, expected):
    manager, _ = cron

    parsed = manager._parse_cron_line(line)

    assert {key: parsed[key] for key in expected} == expected
    assert parsed["raw"] == line


# ---------------------------------------------------------------------------------------------
# System crontab access (the crontab command is mocked)
# ---------------------------------------------------------------------------------------------
@pytest.fixture
def manager(monkeypatch, tmp_path):
    monkeypatch.setattr(scheduler.os.path, "expanduser", lambda path: str(tmp_path / "logs"))
    return CronManager()


def test_get_all_lines_reads_crontab_l(manager, monkeypatch):
    monkeypatch.setattr(scheduler.subprocess, "check_output", lambda *args, **kwargs: b"a\nb\n")

    assert manager._get_all_lines() == ["a", "b"]


def test_no_crontab_yet_is_an_empty_list(manager, monkeypatch):
    def no_crontab(*args, **kwargs):
        raise scheduler.subprocess.CalledProcessError(1, "crontab -l", output=b"no crontab for app")

    monkeypatch.setattr(scheduler.subprocess, "check_output", no_crontab)

    assert manager._get_all_lines() == []


def test_write_crontab_installs_a_temporary_file_and_removes_it(manager, monkeypatch):
    installed = {}

    def check_call(command, shell):
        path = command.split(" ", 1)[1]
        with open(path) as f:
            installed["content"] = f.read()
        installed["path"] = path

    monkeypatch.setattr(scheduler.subprocess, "check_call", check_call)

    manager._write_crontab(["a", "b"])

    assert installed["content"] == "a\nb\n"
    assert not scheduler.os.path.exists(installed["path"])


def test_write_crontab_error_is_raised_and_the_file_removed(manager, monkeypatch):
    paths = []

    def check_call(command, shell):
        paths.append(command.split(" ", 1)[1])
        raise scheduler.subprocess.CalledProcessError(1, command)

    monkeypatch.setattr(scheduler.subprocess, "check_call", check_call)

    with pytest.raises(scheduler.subprocess.CalledProcessError):
        manager._write_crontab(["a"])
    assert not scheduler.os.path.exists(paths[0])
