from metaflow.cmd import configure_cmd


def _use_config_file(monkeypatch, path):
    monkeypatch.setattr(configure_cmd, "get_config_path", lambda profile: str(path))


def test_no_existing_config_returns_true_without_prompting(monkeypatch, tmp_path):
    _use_config_file(monkeypatch, tmp_path / "missing.json")

    def fail_if_called(*args, **kwargs):
        raise AssertionError("confirm should not be called when no config exists")

    monkeypatch.setattr(configure_cmd.click, "confirm", fail_if_called)
    assert configure_cmd.confirm_overwrite_config("test") is True


def test_existing_config_user_says_yes_returns_true(monkeypatch, tmp_path, capsys):
    existing = tmp_path / "config.json"
    existing.write_text("{}")
    _use_config_file(monkeypatch, existing)
    monkeypatch.setattr(configure_cmd.click, "confirm", lambda *a, **k: True)

    assert configure_cmd.confirm_overwrite_config("test") is True
    assert "--profile" not in capsys.readouterr().out


def test_existing_config_user_says_no_returns_false_and_shows_hint(
    monkeypatch, tmp_path, capsys
):
    existing = tmp_path / "config.json"
    existing.write_text("{}")
    _use_config_file(monkeypatch, existing)
    monkeypatch.setattr(configure_cmd.click, "confirm", lambda *a, **k: False)

    assert configure_cmd.confirm_overwrite_config("test") is False
    out = capsys.readouterr().out
    assert "--profile" in out
    assert "METAFLOW_PROFILE" in out