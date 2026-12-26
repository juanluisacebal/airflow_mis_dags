"""The router: tries the routes of an alias in order, inside the free limits. Free of Airflow."""

from __future__ import annotations

import logging
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from zoneinfo import ZoneInfo

from ai_router import providers
from ai_router.config import KIND_TYPES, split_route, validate
from ai_router.providers import ProviderError

log = logging.getLogger(__name__)

BUSY_S = 60  # a busy route rests this long unless the provider says otherwise
UNKNOWN_UNITS = 1000  # units assumed for a model without a figure, when its provider has a daily allowance


class RouterError(RuntimeError):
    """No route can do this call and waiting will not help (keys, configuration, invalid request)."""


class Unavailable(Exception):
    """Every route is out of quota or busy: try again in a later run.

    `retry_at` (UTC) is when the first one should be back; `daily`, that it is because of the daily quota."""

    def __init__(self, msg: str, retry_at: datetime, daily: bool = False):
        super().__init__(msg)
        self.retry_at, self.daily = retry_at, daily


@dataclass
class Result:
    route: str  # pass it back as run(..., route=result.route) to keep one style across the images of a job
    text: str = ""
    image: bytes = b""
    units: float = 0  # units of the provider spent (Cloudflare neurons)
    measured: bool = False  # True: units come from the provider; False: from the configuration

    @property
    def model(self) -> str:
        return split_route(self.route)[1]

    def json(self):
        return providers.parse_json(self.text)


class Router:
    """`get_key(variable name)` returns a key; `load()`/`save(dict)` keep the usage between runs;
    `record(alias, route, result, seconds, units)` is told of every call, also the refused ones."""

    def __init__(
        self,
        cfg: dict,
        get_key: Callable[[str], str],
        load: Callable[[], dict],
        save: Callable[[dict], None],
        now: Callable[[], datetime] = lambda: datetime.now(UTC),
        sleep: Callable[[float], None] = time.sleep,
        record: Callable[[str, str, str, float, float], None] = lambda *_: None,
    ):
        self.cfg = validate(cfg)
        self.get_key, self.load, self.save, self.now, self.sleep = get_key, load, save, now, sleep
        self.record = record

    def run(self, alias: str, prompt: str, *, route: str = "", **params) -> Result:
        """Answer from the first route that can give it. `route` ("provider/model") uses only that one, even if
        it is not in the alias."""
        spec = self.cfg["aliases"].get(alias)
        if spec is None:
            raise RouterError(f"Unknown alias {alias!r}. Known: {', '.join(self.cfg['aliases'])}")
        if route and not self._does(route, spec["type"]):
            raise RouterError(f"{route!r} is not «provider/model» with a provider of {spec['type']}")
        routes = [route] if route else list(spec["routes"])
        busy_wait, retries = spec.get("busy_wait_s", 0), spec.get("busy_retries", 0)
        waited = 0.0
        skipped: dict[str, str] = {}  # routes that cannot do this call, however long it waits
        while True:
            waits: list[tuple[datetime, bool]] = []  # (when the route is back, whether it is its daily quota)
            for r in routes:
                provider = split_route(r)[0]
                if r in skipped or provider in skipped:
                    continue
                if reason := self._not_allowed(provider):
                    skipped[provider] = reason
                    log.warning("%s: %s skipped: %s", alias, provider, reason)
                    continue
                reset = self._day(provider)[1]
                if until := self._blocked_until(r):
                    waits.append((until, until >= reset))
                    continue
                while True:
                    try:
                        return self._call(alias, spec["type"], r, prompt, params)
                    except ProviderError as exc:
                        log.warning("%s: %s failed (%s): %s", alias, r, exc.reason, exc)
                        if exc.reason == "busy" and retries > 0:
                            retries -= 1  # for the whole call: one busy model must not add up to hours
                            log.info("%s: waiting %.0f s before asking %s again", alias, busy_wait, r)
                            self.sleep(busy_wait)
                            waited += busy_wait
                            continue
                        if exc.reason in ("auth", "bad"):
                            skipped[provider if exc.reason == "auth" else r] = str(exc)
                        else:
                            waits.append((self._rest(r, exc, busy_wait), exc.reason == "daily"))
                        break
            if not waits:
                raise RouterError(f"{alias}: no usable route. " + "; ".join(f"{k}: {v}" for k, v in skipped.items()))
            first, daily = min(waits)
            pause = max((first - self.now()).total_seconds(), 1)
            if waited + pause > spec.get("max_wait_s", 90):
                raise Unavailable(f"{alias}: no route available until {first:%Y-%m-%d %H:%M} UTC", first, daily)
            log.info("%s: every route is busy, waiting %.0f s", alias, pause)
            self.sleep(pause)
            waited += pause

    def out_today(self, kind: str) -> dict[str, str]:
        """{model: ISO time of its reset} of the models of a type that are out of daily quota."""
        out = {}
        for route in {r for a in self.cfg["aliases"].values() if a["type"] == kind for r in a["routes"]}:
            provider, model = split_route(route)
            until = self._blocked_until(route)
            if until and until >= self._day(provider)[1]:
                out[model] = until.isoformat(timespec="seconds")
        return dict(sorted(out.items()))

    def _does(self, route: str, kind: str) -> bool:
        provider, model = split_route(route)
        p = self.cfg["providers"].get(provider)
        return bool(p and model) and KIND_TYPES[p["kind"]] == kind

    # --- one call ---------------------------------------------------------------------------------------

    def _call(self, alias: str, kind: str, route: str, prompt: str, params: dict) -> Result:
        provider, model = split_route(route)
        p = self.cfg["providers"][provider]
        opts = (p.get("models") or {}).get(model) or {}
        units = self._units(p, opts)
        self._count(route, requests=1, units=units)  # before the call: a killed task has spent it too
        start = time.monotonic()
        try:
            key = self.get_key(p["key_variable"])
            out, used = providers.KINDS[p["kind"]](p["base_url"], key, model, opts, prompt, **params)
        except ProviderError as exc:
            self.record(alias, route, exc.reason, time.monotonic() - start, units if exc.sent else 0)
            if not exc.sent:
                self._count(route, requests=-1, units=-units)
            raise
        if units and used is not None and used != units:
            self._count(route, units=used - units)
        seconds = time.monotonic() - start
        log.info("%s made with %s in %.1f s", alias, route, seconds)
        self.record(alias, route, "ok", seconds, units if used is None else used)
        spent = {"units": units if used is None else used, "measured": used is not None}
        return Result(route, text=out, **spent) if kind == "text" else Result(route, image=out, **spent)

    def _not_allowed(self, provider: str) -> str:
        p = self.cfg["providers"][provider]
        if p.get("free") is not True and p.get("allow_paid") is not True:
            return "paid provider without allow_paid"
        return "" if self.get_key(p["key_variable"]) else f"Variable {p['key_variable']} is empty"

    @staticmethod
    def _units(p: dict, opts: dict) -> float:
        return opts.get("units", UNKNOWN_UNITS) if p.get("units_per_day") is not None else 0

    # --- quota ------------------------------------------------------------------------------------------
    # Usage: {"day": {name: {"date", "requests", "units"}}, "minute": {name: [times]}, "rest": {route: time}},
    # where name is a provider or a route. Two tasks at once may lose a count (the Variable has no lock): the
    # provider's own 429 then stops the route.

    def _day(self, provider: str) -> tuple[str, datetime]:
        """(today, next reset in UTC) in the time zone of the provider's quota."""
        tz = ZoneInfo(self.cfg["providers"][provider].get("reset_tz", "UTC"))
        today = self.now().astimezone(tz).date()
        reset = datetime.combine(today + timedelta(days=1), datetime.min.time(), tz)
        return today.isoformat(), reset.astimezone(UTC)

    def _limits(self, route: str) -> list[tuple[str, dict]]:
        provider, model = split_route(route)
        p = self.cfg["providers"][provider]
        return [(provider, p), (route, (p.get("models") or {}).get(model) or {})]

    def _blocked_until(self, route: str) -> datetime | None:
        now, usage = self.now(), self.load()
        today, reset = self._day(split_route(route)[0])
        blocks = []
        rest = (usage.get("rest") or {}).get(route)
        if rest and datetime.fromisoformat(rest) > now:
            blocks.append(datetime.fromisoformat(rest))
        (_, p), (_, opts) = limits = self._limits(route)
        for name, lim in limits:
            day = (usage.get("day") or {}).get(name) or {}
            day = day if day.get("date") == today else {}
            if lim.get("rpd") is not None and day.get("requests", 0) >= lim["rpd"]:
                blocks.append(reset)
            if lim is p and p.get("units_per_day") is not None:
                if day.get("units", 0) + self._units(p, opts) > p["units_per_day"]:
                    blocks.append(reset)
            if lim.get("rpm") is not None:
                last = self._last_minute(usage, name)
                if len(last) >= lim["rpm"]:
                    # With rpm 0 the route is off: look again after a minute.
                    oldest = last[-int(lim["rpm"])] if lim["rpm"] >= 1 else now
                    blocks.append(oldest + timedelta(seconds=60))
        return max(blocks, default=None)

    def _last_minute(self, usage: dict, name: str) -> list[datetime]:
        since = self.now() - timedelta(seconds=60)
        times = [datetime.fromisoformat(t) for t in (usage.get("minute") or {}).get(name, [])]
        return [t for t in times if t > since]

    def _count(self, route: str, requests: int = 0, units: float = 0) -> None:
        usage = self.load()
        today, _ = self._day(split_route(route)[0])
        for name, lim in self._limits(route):
            days = usage.setdefault("day", {})
            day = days.get(name) or {}
            if day.get("date") != today:
                day = {"date": today, "requests": 0, "units": 0}
            day["requests"] = max(day["requests"] + requests, 0)
            day["units"] = round(max(day["units"] + units, 0), 1)
            days[name] = day
            if requests > 0 and lim.get("rpm") is not None:
                times = [*self._last_minute(usage, name), self.now()]
                usage.setdefault("minute", {})[name] = [t.isoformat() for t in times]
        self.save(usage)

    def _rest(self, route: str, exc: ProviderError, busy_wait: float) -> datetime:
        """Leave a route out for a while (busy, per-minute limit) or until its daily quota resets."""
        now = self.now()
        until = self._day(split_route(route)[0])[1]
        if exc.reason != "daily":
            seconds = max(BUSY_S, busy_wait) if exc.reason == "busy" else BUSY_S
            until = now + timedelta(seconds=exc.retry_after or seconds)
        usage = self.load()
        rest = {r: t for r, t in (usage.get("rest") or {}).items() if datetime.fromisoformat(t) > now}
        usage["rest"] = {**rest, route: until.isoformat()}
        self.save(usage)
        return until
