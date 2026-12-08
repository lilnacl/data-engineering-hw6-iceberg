def test_rustfs_environment_preserves_unicode_and_removes_invalid_bytes():
    from src.storage import utf8_environment
    result = utf8_environment({"PATH": "/bin", "VALID": "Кириллица", "BROKEN": "bad\udcb2"})
    assert result == {"PATH": "/bin", "VALID": "Кириллица"}
