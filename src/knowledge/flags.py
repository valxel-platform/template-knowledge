# Managed by the Valxel SDLC (config/repos.yaml roles.<role>.managed_files): every copy is kept exact.
# Change it in valxel-platform/agentic-sdlc, not here.
"""Feature flags through OpenFeature.

The Valxel SDLC tool gives each feature a flag (a key like `emr.emr-feat-3.referral-triage`) in
the product's Flipt when its design is approved: on in dev and staging, off in production until
the feature is released. Put the feature's new behavior behind it:

    from . import flags

    if flags.enabled("emr.emr-feat-3.referral-triage", user=caller):
        ...  # the new behavior
    else:
        ...  # today's behavior

Pass `user` as whatever a gradual release should split on (a person, a clinic, an account): each
keeps the same answer. A job or worker wraps each item in `valxel.cohorts.item()`.

Flags are read from the product's Flipt over OFREP (the OpenFeature Remote Evaluation
Protocol). With no flag server configured every flag reads as its default, so a new feature stays
off. Tests can swap in an in-memory provider with `use_provider`.

Each answer is reused for `flags_cache_s` (30 s) per flag, caller and attributes, and a call to
Flipt waits at most `flags_timeout_s` (250 ms): flags never add a network round trip to most
units of work, and a slow Flipt costs one at most a quarter of a second (it then reads the default).
"""

from __future__ import annotations

import logging
import threading
import time
from collections import OrderedDict
from typing import Any

from openfeature import api
from openfeature.evaluation_context import EvaluationContext
from openfeature.provider import FeatureProvider
from valxel import cohorts

from .settings import Settings

log = logging.getLogger(__name__)

_CACHE_MAX = 10_000


class _Answers:
    """Recent answers, per flag, caller and attributes, for a few seconds (bounded, oldest out)."""

    def __init__(self) -> None:
        self.ttl = 0.0
        self.items: OrderedDict[tuple[Any, ...], tuple[bool, float]] = OrderedDict()
        self.lock = threading.Lock()

    def get(self, key: tuple[Any, ...]) -> Any:
        if self.ttl <= 0:
            return None
        with self.lock:
            hit = self.items.get(key)
            if hit is None or hit[1] < time.monotonic():
                return None
            return hit[0]

    def put(self, key: tuple[Any, ...], value: Any) -> None:
        if self.ttl <= 0:
            return
        with self.lock:
            self.items[key] = (value, time.monotonic() + self.ttl)
            self.items.move_to_end(key)
            while len(self.items) > _CACHE_MAX:
                self.items.popitem(last=False)

    def clear(self) -> None:
        with self.lock:
            self.items.clear()


_answers = _Answers()


def configure(settings: Settings) -> None:
    """Point OpenFeature at the product's Flipt, or leave flags at their defaults."""
    if not settings.flags_url:
        prefix = str(Settings.model_config.get("env_prefix") or "")
        log.info("%sFLAGS_URL is not set: every feature flag reads as its default (off)", prefix)
        return
    from openfeature.contrib.provider.ofrep import OFREPProvider

    headers = {}
    if settings.flags_environment:
        headers["x-flipt-environment"] = settings.flags_environment
    if settings.flags_namespace:
        headers["x-flipt-namespace"] = settings.flags_namespace
    if settings.flags_token:
        headers["Authorization"] = f"Bearer {settings.flags_token}"
    use_provider(
        OFREPProvider(
            settings.flags_url,
            headers_factory=lambda: dict(headers),
            timeout=settings.flags_timeout_s,
        ),
        cache_s=settings.flags_cache_s,
    )


def use_provider(provider: FeatureProvider, *, cache_s: float = 0.0) -> None:
    """Use this provider; reuse its answers for `cache_s` seconds (0: ask it every time)."""
    _answers.clear()
    _answers.ttl = cache_s
    api.set_provider(provider)


def variant(key: str, default: str, *, user: str = "", **attributes: Any) -> str:
    """A variant flag's value (a string) for this caller; any error gives `default`. Cached like
    `enabled`. Prompt and model variants use it (variants.py)."""
    cached_key = ("variant", key, default, user, tuple(sorted((k, repr(v)) for k, v in attributes.items())))
    got = _answers.get(cached_key)
    if got is None:
        context = EvaluationContext(targeting_key=user or None, attributes=attributes)
        got = str(api.get_client().get_string_value(key, default, context) or default)
        _answers.put(cached_key, got)
    return str(got)


def enabled(key: str, default: bool = False, *, user: str = "", **attributes: Any) -> bool:
    """The flag's value for this caller. Any error (server down, unknown flag) gives `default`.
    Pass the user: a gradual release turns a feature on for a share of users, and each keeps the
    same answer. The request counts toward the flag's on or off side (`cohorts`)."""
    cached_key = (key, default, user, tuple(sorted((k, repr(v)) for k, v in attributes.items())))
    cached = _answers.get(cached_key)
    if cached is None:
        context = EvaluationContext(targeting_key=user or None, attributes=attributes)
        cached = bool(api.get_client().get_boolean_value(key, default, context))
        _answers.put(cached_key, cached)
    on = bool(cached)
    cohorts.seen(key, on)
    return on
