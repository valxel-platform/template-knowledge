"""The platform's managed files (flags.py, errors.py) as this component uses them."""

from openfeature.provider.in_memory_provider import InMemoryFlag, InMemoryProvider

from knowledge import errors, flags


def test_a_variant_flag_reads_its_string_and_falls_back_to_the_default():
    flags.use_provider(InMemoryProvider({"p.f.v": InMemoryFlag("b", {"a": "first", "b": "second"})}))
    try:
        assert flags.variant("p.f.v", "first", user="u") == "second"
        assert flags.variant("p.f.missing", "first") == "first"
    finally:
        flags.use_provider(InMemoryProvider({}))


def test_errors_read_the_components_environment_and_flush(monkeypatch):
    import sentry_sdk

    seen: dict = {}
    monkeypatch.setattr(sentry_sdk, "init", lambda **kw: seen.update(kw))
    monkeypatch.setattr(sentry_sdk, "set_tag", lambda *a: None)
    env = {"SENTRY_DSN": "https://k@example.invalid/1", errors._prefix() + "ENVIRONMENT": "staging"}
    assert errors.start_errors(env) is True
    assert seen["environment"] == "staging" and seen["send_default_pii"] is False
    errors.flush()
