import json
import os
import subprocess
import sys

import pytest


def cli(home, *args, stdin=None, check=True, env_var="AGENT_CRON_HOME", env_extra=None):
    env = {**os.environ, env_var: str(home), **(env_extra or {})}
    p = subprocess.run([sys.executable, "-m", "agent_cron", *args], input=stdin, capture_output=True, text=True,
                       env=env)
    if check and p.returncode != 0:
        raise AssertionError(f"{args} failed: {p.stderr}")
    return p


def js(home, *args, **kw):
    return json.loads(cli(home, *args, **kw).stdout)


def test_status_on_a_missing_store_creates_nothing(tmp_path):
    home = tmp_path / "nothing-here"
    snap = js(home, "status", "--json")
    assert snap["schema"] == "agent-cron.status/1"
    assert snap["store"]["exists"] is False and snap["delivery"]["available"] is False
    assert not home.exists()


def test_legacy_claude_cron_home_env_still_works(tmp_path):
    home = tmp_path / "legacy-home"
    out = cli(home, "home", env_var="CLAUDE_CRON_HOME").stdout.strip()
    assert out == str(home)


def test_add_upsert_is_idempotent_and_status_hides_prompts(tmp_path):
    home = tmp_path / "home"
    args = ["add", "--group", "ops", "--name", "nightly-report", "--cron", "41 * * * *", "--tz", "UTC",
            "--note", "hourly", "--meta", '{"project": "ops"}', "--upsert", "--json", "--prompt-stdin"]
    first = js(home, *args, stdin="Write the report.\nThen stamp it.\n")
    assert first["action"] == "created" and first["job"]["revision"] == 1
    again = js(home, *args, stdin="Write the report.\nThen stamp it.\n")
    assert again["action"] == "unchanged" and again["job"]["id"] == first["job"]["id"]
    changed = js(home, *args, stdin="Write the report, v2.\n")
    assert changed["action"] == "updated" and changed["job"]["revision"] == 2

    jobs = js(home, "list", "--json")["jobs"]
    assert len(jobs) == 1 and jobs[0]["meta"] == {"project": "ops"} and jobs[0]["catchup"] == "skip"

    snap = js(home, "status", "--json")
    (job,) = snap["jobs"]
    assert "prompt" not in job and job["prompt_chars"] == len("Write the report, v2.\n")
    assert job["last_run"] is None and snap["groups"][0]["name"] == "ops"
    with_prompts = js(home, "status", "--json", "--prompts")
    assert with_prompts["jobs"][0]["prompt"] == "Write the report, v2.\n"


def test_pause_resume_remove_and_errors(tmp_path):
    home = tmp_path / "home"
    cli(home, "add", "--group", "g", "--name", "n", "--cron", "0 9 * * *", "--tz", "UTC", "--prompt", "p")
    assert "pause" in cli(home, "pause", "g/n").stdout
    assert js(home, "list", "--json")["jobs"][0]["enabled"] is False
    cli(home, "resume", "g/n")
    dup = cli(home, "add", "--group", "g", "--name", "n", "--cron", "0 9 * * *", "--prompt", "p", check=False)
    assert dup.returncode == 1 and "already exists" in dup.stderr
    bad = cli(home, "add", "--group", "g", "--name", "m", "--cron", "0 9 * *", "--prompt", "p", check=False)
    assert bad.returncode == 1 and "five fields" in bad.stderr
    cli(home, "remove", "g/n")
    assert js(home, "list", "--json")["jobs"] == []
    assert js(home, "history", "--json")["runs"] == []


@pytest.mark.parametrize("args", [["--version"], ["version"], ["home"]])
def test_small_commands(tmp_path, args):
    out = cli(tmp_path / "h", *args).stdout
    assert out.strip()
