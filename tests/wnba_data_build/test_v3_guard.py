"""The fail-loud wiring of the v3 event order: per-game fallback, prefetch, exemption, joins, raw reads.

Each test drives the production entry point (``cli.main`` / ``build_season`` / the reshaper / the repair)
and fails when its wiring is removed: sdv-py's real ``_v3_inputs`` emits the warnings (its release reads are
replaced by in-memory frames), and the join tests model polars' documented "no order guarantee" join.
"""

from __future__ import annotations

import datetime as dt
import warnings
from pathlib import Path

import polars as pl
import pytest
from sportsdataverse.basketball import espn_v3_placement as vp
from sportsdataverse.errors import V3PlacementWarning
from wnba_data_build import build, cli, event_order, ingest, reshapers, v3_guard
from wnba_data_build.build import BuildError, build_season

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "event_order"
SEASON = 2026
#: The latest game date the stand-in v3 release holds.
LATEST = dt.date(2026, 8, 1)


def _v3id(n: int) -> str:
    return f"10226{n:05d}"


@pytest.fixture(autouse=True)
def _clean_caches():
    for cache in (vp._crosswalk_season, vp._v3_season):
        cache.cache_clear()
    yield
    for cache in (vp._crosswalk_season, vp._v3_season):
        cache.cache_clear()


@pytest.fixture
def order_on(monkeypatch):
    monkeypatch.setenv(event_order.ENV, "1")


# --- stand-ins for the two release reads ---------------------------------------------------------


class _Releases:
    """In-memory crosswalk + v3 release; counts the reads sdv-py makes."""

    def __init__(self, xw: dict[int, tuple[str | None, dt.date]], v3_games: list[str]):
        self.xw = pl.DataFrame(
            {
                "espn_game_id": [str(g) for g in xw],
                "wnba_game_id": [v for v, _ in xw.values()],
                "game_date": [d for _, d in xw.values()],
            },
            schema={"espn_game_id": pl.String, "wnba_game_id": pl.String, "game_date": pl.Date},
        )
        self.v3 = pl.DataFrame(
            {
                "game_id": [g for g in v3_games for _ in range(3)],
                "action_number": [1, 2, 3] * len(v3_games),
            },
            schema={"game_id": pl.String, "action_number": pl.Int64},
        )
        self.reads = {"xw": 0, "v3": 0}

    def install(self, monkeypatch, *, v3_missing: bool = False):
        def read_xw(league, season):
            self.reads["xw"] += 1
            return self.xw

        def read_v3(league, season):
            self.reads["v3"] += 1
            return self.v3.clear() if v3_missing else self.v3

        monkeypatch.setattr(vp._crosswalk_season, "_read", read_xw)
        monkeypatch.setattr(vp._v3_season, "_read", read_v3)
        return self


def _placing_reshaper(final, *, season, game_id):
    """A pbp reshape that asks sdv-py for the game's v3 inputs, as ``helper_wnba_play_by_play`` does."""
    v3, _ = vp._v3_inputs("wnba", season, game_id)
    return pl.DataFrame(
        {
            "game_id": [game_id],
            "season": [season],
            "game_play_number": [1],
            "order_index": [0],
            "score_source": ["rebuilt"],
            "order_source": ["v3_placement" if v3 is not None else "espn_array+R1/R2"],
        }
    )


@pytest.fixture
def pbp_standin(monkeypatch):
    monkeypatch.setitem(reshapers.RESHAPERS, "pbp", _placing_reshaper)
    monkeypatch.setitem(reshapers.SEASON_POSTPROCESS, "pbp", lambda out, base: out)


def _raw(tmp_path: Path, starts: dict[int, str]) -> Path:
    sched = tmp_path / "raw" / "wnba" / "schedules" / "parquet"
    sched.mkdir(parents=True)
    pl.DataFrame(
        {"game_id": list(starts), "game_json": [True] * len(starts), "date": list(starts.values())}
    ).write_parquet(sched / f"wnba_schedule_{SEASON}.parquet")
    final = tmp_path / "raw" / "wnba" / "json" / "final"
    final.mkdir(parents=True)
    for gid in starts:
        (final / f"{gid}.json").write_text("{}", encoding="utf-8")
    return tmp_path / "raw"


def _cli(tmp_path: Path, raw: Path, *extra: str) -> int:
    return cli.main(
        ["--dataset", "pbp", "-s", str(SEASON), "-e", str(SEASON), "--base", str(tmp_path / "o")]
        + ["--raw-root", str(raw), *extra]
    )


# --- the exemption boundary ----------------------------------------------------------------------


def test_exemption_is_the_latest_date_or_later_for_games_without_v3_rows():
    day = dt.timedelta(days=1)
    rel = _Releases(
        {
            1: (_v3id(1), LATEST),
            2: (_v3id(2), LATEST),
            3: (_v3id(3), LATEST + day),
            4: (None, LATEST - day),
        },
        [_v3id(1)],
    )
    # game 5 is not in the crosswalk: its date comes from the raw schedule start (US/Eastern date)
    sched = pl.DataFrame(
        {"game_id": [5, 6, 7], "start": ["2026-08-02T01:30Z", "2026-08-02T05:30Z", None]}
    ).with_columns(pl.col("start").str.to_datetime(time_zone="UTC"))
    assert v3_guard.latest_v3_date(rel.xw, rel.v3) == LATEST
    latest, exempt = v3_guard.exempt_games([1, 2, 3, 4, 5, 6, 7], rel.xw, rel.v3, sched)
    # 2 is on the latest date but the release holds none of its rows (exempt); 5 starts in the evening ET of
    # the latest date (exempt); 6 is after midnight ET (exempt); 4 is before the latest date (a real gap);
    # 7 has no date (not exempt)
    assert (latest, exempt) == (LATEST, [2, 3, 5, 6])


def test_no_v3_rows_exempts_nothing():
    rel = _Releases({1: (_v3id(1), LATEST)}, [])
    assert v3_guard.exempt_games([1], rel.xw, rel.v3, pl.DataFrame()) == (None, [])


def test_the_exemption_filter_matches_both_sdv_py_messages(monkeypatch):
    # 8 has a crosswalk row but no v3 rows; 9 has no crosswalk row: the two messages sdv-py emits
    rel = _Releases({1: (_v3id(1), LATEST), 8: (_v3id(8), LATEST)}, [_v3id(1)]).install(monkeypatch)
    v3_guard.fail_on_fallback()
    for gid in (8, 9):
        with pytest.raises(V3PlacementWarning, match=rf"ESPN (game )?{gid}\b"):
            vp._v3_inputs("wnba", SEASON, gid)
    v3_guard.allow_fallback_for(SEASON, [8, 9])
    for gid in (8, 9):
        with pytest.warns(V3PlacementWarning, match=rf"ESPN (game )?{gid}\b"):
            assert vp._v3_inputs("wnba", SEASON, gid) == (None, None)
    # an id that only shares a prefix is not exempt, nor is another season
    with pytest.raises(V3PlacementWarning):
        vp._v3_inputs("wnba", SEASON, 98)
    assert rel.reads["xw"] >= 1


# --- per-game fallback fails the run (cli.main) --------------------------------------------------


def test_a_game_that_falls_back_fails_the_run(monkeypatch, order_on, pbp_standin, tmp_path):
    rel = _Releases(
        {g: (_v3id(g), LATEST) for g in (1, 2, 3, 4)}
        | {5: (_v3id(5), LATEST - dt.timedelta(days=1))},
        [_v3id(g) for g in (1, 2, 3, 4)],
    ).install(monkeypatch)
    raw = _raw(tmp_path, {g: "2026-08-01T00:30Z" for g in (1, 2, 3, 4, 5)})
    assert _cli(tmp_path, raw) == 1  # game 5 (dated before the latest v3 date) has no v3 rows
    assert not (tmp_path / "o").exists()
    # the season's releases were read once, before the pool, though five games asked
    assert rel.reads == {"xw": 1, "v3": 1}


def test_the_failed_game_is_named(monkeypatch, order_on, pbp_standin, tmp_path):
    _Releases(
        {
            1: (_v3id(1), LATEST),
            2: (_v3id(2), LATEST),
            5: (_v3id(5), LATEST - dt.timedelta(days=1)),
        },
        [_v3id(1), _v3id(2)],
    ).install(monkeypatch)
    raw = _raw(tmp_path, {g: "2026-08-01T00:30Z" for g in (1, 2, 5)})
    v3_guard.fail_on_fallback()
    with pytest.raises(BuildError, match=r"1 failed reshape\(s\) of 3.*5 \(V3PlacementWarning"):
        build_season("pbp", SEASON, base=tmp_path / "o", raw_root=raw)


def test_a_game_after_the_latest_v3_date_falls_back_and_passes(
    monkeypatch, order_on, pbp_standin, tmp_path
):
    day = dt.timedelta(days=1)
    _Releases(
        {1: (_v3id(1), LATEST), 2: (_v3id(2), LATEST), 6: (_v3id(6), LATEST + day)},
        [_v3id(1), _v3id(2)],
    ).install(monkeypatch)
    # 7 is not in the crosswalk yet; its schedule start is 01:30 ET on Aug 2
    raw = _raw(
        tmp_path, {1: "2026-08-01T00:30Z", 2: "2026-08-01T00:30Z", 6: FUT, 7: "2026-08-02T05:30Z"}
    )
    with pytest.warns(V3PlacementWarning):
        assert _cli(tmp_path, raw) == 0
    out = pl.read_parquet(next((tmp_path / "o").rglob("play_by_play_2026.parquet")))
    got = dict(zip(out["game_id"].to_list(), out["order_source"].to_list()))
    assert got == {
        1: "v3_placement",
        2: "v3_placement",
        6: "espn_array+R1/R2",
        7: "espn_array+R1/R2",
    }


def test_allow_v3_fallback_lets_every_game_fall_back(monkeypatch, order_on, pbp_standin, tmp_path):
    _Releases({1: (_v3id(1), LATEST), 5: (_v3id(5), LATEST)}, [_v3id(1)]).install(monkeypatch)
    raw = _raw(tmp_path, {1: "2026-08-01T00:30Z", 5: "2026-08-01T00:30Z"})
    with pytest.warns(V3PlacementWarning, match="ESPN 5"):
        assert _cli(tmp_path, raw, "--allow-v3-fallback") == 0


def test_without_the_switch_no_game_asks_for_v3(monkeypatch, pbp_standin, tmp_path):
    monkeypatch.delenv(event_order.ENV, raising=False)
    rel = _Releases({1: (_v3id(1), LATEST)}, [_v3id(1)]).install(monkeypatch)
    monkeypatch.setitem(
        reshapers.RESHAPERS, "pbp", lambda final, **kw: pl.DataFrame({"game_id": [1]})
    )
    raw = _raw(tmp_path, {1: "2026-08-01T00:30Z"})
    with warnings.catch_warnings():
        warnings.simplefilter("error")  # nothing may warn either
        assert _cli(tmp_path, raw) == 0
    assert rel.reads == {"xw": 0, "v3": 0}


# --- build_season("pbp") reaches the season-level v3 check ---------------------------------------


def test_build_season_pbp_reaches_the_v3_check(monkeypatch, order_on, pbp_standin, tmp_path):
    # the v3 release is missing for the season: every game falls back. Without the error filter (as with
    # --allow-v3-fallback the per-game check is off), the season-level check still fails the season.
    _Releases({1: (_v3id(1), LATEST), 2: (_v3id(2), LATEST)}, [_v3id(1)]).install(
        monkeypatch, v3_missing=True
    )
    raw = _raw(tmp_path, {1: "2026-08-01T00:30Z", 2: "2026-08-01T00:30Z"})
    with pytest.warns(V3PlacementWarning):
        with pytest.raises(BuildError, match="no game placed by the v3 order"):
            build_season("pbp", SEASON, base=tmp_path / "o", raw_root=raw)
    assert not (tmp_path / "o").exists()
    with pytest.warns(V3PlacementWarning):
        out = build_season("pbp", SEASON, base=tmp_path / "o", raw_root=raw, allow_v3_fallback=True)
    assert out.height == 2


# --- joins on a large placed frame keep the row order --------------------------------------------


@pytest.fixture
def unordered_joins(monkeypatch):
    """``DataFrame.join`` as polars documents it without ``maintain_order``: no order guarantee.

    polars 2.0's in-memory left join happens to keep the left order today; this stand-in returns the
    rows shuffled unless the caller asks for ``maintain_order="left"``, so the test fails if a join on the
    placed order stops asking.
    """
    real = pl.DataFrame.join

    def join(self, other, *args, **kwargs):
        out = real(self, other, *args, **kwargs)
        if kwargs.get("maintain_order") in ("left", "left_right"):
            return out
        return out.sample(fraction=1.0, shuffle=True, seed=7)

    monkeypatch.setattr(pl.DataFrame, "join", join)


def _big_placed(n_games: int = 400) -> pl.DataFrame:
    g = pl.read_parquet(FIXTURES / "wnba_pbp_401856909_placed.parquet")
    return pl.concat(
        [
            g.with_columns(pl.lit(401_000_000 + k, g.schema["game_id"]).alias("game_id"))
            for k in range(n_games)
        ]
    )


def _monotone(df: pl.DataFrame) -> bool:
    return bool(
        df.select((pl.col("order_index").diff().over("game_id").fill_null(1) > 0).all()).item()
    )


def test_name_join_keeps_the_placed_order_on_a_large_frame(order_on, unordered_joins, monkeypatch):
    big = _big_placed()
    assert big.height > 150_000 and _monotone(big)
    ids = sorted(set(big["athlete_id_1"].drop_nulls().to_list()))
    final = {
        "boxscore": {
            "players": [
                {
                    "statistics": [
                        {
                            "athletes": [
                                {"athlete": {"id": str(i), "displayName": f"P{i}"}} for i in ids
                            ]
                        }
                    ]
                }
            ]
        }
    }
    monkeypatch.setattr(reshapers, "helper_wnba_play_by_play", lambda final, **kw: big)
    out = reshapers.pbp_reshaper(final, season=SEASON, game_id=1)
    assert out.height == big.height
    assert _monotone(out)
    assert out["id"].equals(big["id"])


# --- raw reads: only a 404 is missing ------------------------------------------------------------


class _Resp:
    def __init__(self, status: int, body: bytes = b"{}", headers: dict | None = None):
        self.status_code, self.content, self.headers = status, body, headers or {}


def _requests(monkeypatch, seq):
    import requests

    calls = []

    def get(url, headers=None, timeout=None):
        calls.append(url)
        item = seq.pop(0)
        if isinstance(item, Exception):
            raise item
        return item

    monkeypatch.setattr(requests, "get", get)
    sleeps: list[float] = []
    monkeypatch.setattr(ingest.time, "sleep", sleeps.append)
    return calls, sleeps


def test_http_retries_429_and_5xx_then_succeeds(monkeypatch):
    calls, sleeps = _requests(
        monkeypatch, [_Resp(503), _Resp(429, headers={"Retry-After": "30"}), _Resp(200, b"ok")]
    )
    assert ingest._http_get_bytes("https://x/y") == b"ok"
    assert len(calls) == 3
    assert sleeps == [2.0, 30.0]  # exponential from 2 s; a longer Retry-After wins


def test_http_retries_timeouts_then_raises(monkeypatch):
    import requests

    monkeypatch.setenv("WEHOOP_WNBA_HTTP_RETRIES", "2")
    calls, sleeps = _requests(monkeypatch, [requests.Timeout("t")] * 3)
    with pytest.raises(ingest.RawFetchError, match="failed after 3 attempt"):
        ingest._http_get_bytes("https://x/y")
    assert len(calls) == 3 and sleeps == [2.0, 4.0]


def test_http_404_is_missing_and_403_raises_at_once(monkeypatch):
    calls, _ = _requests(monkeypatch, [_Resp(404), _Resp(403)])
    assert ingest._http_get_bytes("https://x/y") is None
    with pytest.raises(ingest.RawFetchError, match="HTTP 403"):
        ingest._http_get_bytes("https://x/y")
    assert len(calls) == 2


def test_a_failed_raw_read_fails_the_season(monkeypatch, tmp_path):
    monkeypatch.setitem(reshapers.SEASON_POSTPROCESS, "team_box", lambda out, base: out)
    monkeypatch.setitem(
        reshapers.RESHAPERS, "team_box", lambda final, **kw: pl.DataFrame({"game_id": [1]})
    )
    raw = _raw(tmp_path, {1: FUT, 2: FUT})

    def read_final(gid, *, raw_root=None, subdir="json/final"):
        if gid == 2:
            raise ingest.RawFetchError("GET .../2.json: HTTP 502")
        return {}

    monkeypatch.setattr(ingest, "read_final", read_final)
    with pytest.raises(BuildError, match=r"1 failed reshape\(s\) of 2.*2 \(RawFetchError"):
        build_season("team_box", SEASON, base=tmp_path / "o", raw_root=raw)
    assert not (tmp_path / "o").exists()


FUT = "2099-08-01T00:30Z"


# --- round 2: the exemption is bounded and covers a partly-loaded last day -----------------------


def _lag_releases():
    day = dt.timedelta(days=1)
    return _Releases(
        {
            1: (_v3id(1), LATEST),  # held by the release
            2: (_v3id(2), LATEST),  # the latest date, no v3 rows yet
            3: (_v3id(3), LATEST + 3 * day),  # at the default lag
            4: (_v3id(4), LATEST + 4 * day),  # past it: a real gap
            5: (_v3id(5), LATEST - day),  # before the latest date: a real gap
        },
        [_v3id(1)],
    )


def test_the_exemption_has_a_maximum_lag(monkeypatch):
    rel = _lag_releases()
    ids = [1, 2, 3, 4, 5]
    monkeypatch.delenv(v3_guard.MAX_LAG_ENV, raising=False)
    assert v3_guard.exempt_games(ids, rel.xw, rel.v3, pl.DataFrame()) == (LATEST, [2, 3])
    monkeypatch.setenv(v3_guard.MAX_LAG_ENV, "1")
    assert v3_guard.exempt_games(ids, rel.xw, rel.v3, pl.DataFrame())[1] == [2]
    monkeypatch.setenv(v3_guard.MAX_LAG_ENV, "not a number")  # falls back to the default of 3
    assert v3_guard.exempt_games(ids, rel.xw, rel.v3, pl.DataFrame())[1] == [2, 3]
    assert v3_guard.exempt_games(ids, rel.xw, rel.v3, pl.DataFrame(), max_lag=0)[1] == [2]


def test_a_game_with_v3_rows_is_never_exempt():
    rel = _lag_releases()
    assert 1 not in v3_guard.exempt_games([1], rel.xw, rel.v3, pl.DataFrame())[1]


def test_a_same_day_game_without_v3_rows_passes_the_run(
    monkeypatch, order_on, pbp_standin, tmp_path
):
    _Releases({1: (_v3id(1), LATEST), 2: (_v3id(2), LATEST)}, [_v3id(1)]).install(monkeypatch)
    raw = _raw(tmp_path, {1: "2026-08-01T00:30Z", 2: "2026-08-01T00:30Z"})
    with pytest.warns(V3PlacementWarning, match="ESPN 2"):
        assert _cli(tmp_path, raw) == 0


def test_a_game_past_the_lag_fails_the_run(monkeypatch, order_on, pbp_standin, tmp_path):
    day = dt.timedelta(days=1)
    _Releases({1: (_v3id(1), LATEST), 4: (_v3id(4), LATEST + 4 * day)}, [_v3id(1)]).install(
        monkeypatch
    )
    raw = _raw(tmp_path, {1: "2026-08-01T00:30Z", 4: "2026-08-01T00:30Z"})
    assert _cli(tmp_path, raw) == 1
    assert not (tmp_path / "o").exists()


# --- round 2: raw reads retry every transport failure and the rate limit -------------------------


def test_http_retries_a_truncated_or_undecodable_body(monkeypatch):
    import requests

    calls, sleeps = _requests(
        monkeypatch,
        [
            requests.exceptions.ChunkedEncodingError("short"),
            requests.exceptions.ContentDecodingError("gzip"),
            _Resp(200, b"ok"),
        ],
    )
    assert ingest._http_get_bytes("https://x/y") == b"ok"
    assert len(calls) == 3 and sleeps == [2.0, 4.0]


def test_http_does_not_retry_a_malformed_request(monkeypatch):
    import requests

    calls, sleeps = _requests(monkeypatch, [requests.exceptions.InvalidURL("bad")])
    with pytest.raises(requests.exceptions.InvalidURL):
        ingest._http_get_bytes("https://x/y")
    assert len(calls) == 1 and sleeps == []


def test_http_caps_retry_after(monkeypatch):
    calls, sleeps = _requests(
        monkeypatch, [_Resp(429, headers={"Retry-After": "86400"}), _Resp(200, b"ok")]
    )
    assert ingest._http_get_bytes("https://x/y") == b"ok"
    assert sleeps == [ingest._MAX_RETRY_WAIT] == [120.0]


def test_http_waits_out_a_rate_limited_403(monkeypatch):
    now = 1_000_000.0
    reset = {"X-RateLimit-Remaining": "0", "X-RateLimit-Reset": str(int(now) + 45)}
    calls, sleeps = _requests(
        monkeypatch,
        [
            _Resp(403, headers=reset),
            _Resp(403, b'{"message": "API rate limit exceeded for 1.2.3.4"}'),
            _Resp(200, b"ok"),
        ],
    )
    monkeypatch.setattr(ingest.time, "time", lambda: now)
    assert ingest._http_get_bytes("https://api.github.com/x") == b"ok"
    assert len(calls) == 3
    assert sleeps == [45.0, 4.0]  # to the reset; then no reset header: the exponential backoff


def test_http_caps_the_rate_limit_reset_wait(monkeypatch):
    now = 1_000_000.0
    reset = {"X-RateLimit-Remaining": "0", "X-RateLimit-Reset": str(int(now) + 3600)}
    calls, sleeps = _requests(monkeypatch, [_Resp(403, headers=reset), _Resp(200, b"ok")])
    monkeypatch.setattr(ingest.time, "time", lambda: now)
    assert ingest._http_get_bytes("https://api.github.com/x") == b"ok"
    assert sleeps == [ingest._MAX_RETRY_WAIT]


def test_http_honours_retry_after_on_a_rate_limited_403(monkeypatch):
    # GitHub's secondary limit: a 403 with Retry-After and no X-RateLimit-Reset
    calls, sleeps = _requests(
        monkeypatch,
        [
            _Resp(403, headers={"X-RateLimit-Remaining": "0", "Retry-After": "60"}),
            _Resp(403, headers={"X-RateLimit-Remaining": "0", "Retry-After": "86400"}),
            _Resp(200, b"ok"),
        ],
    )
    assert ingest._http_get_bytes("https://api.github.com/x") == b"ok"
    assert sleeps == [60.0, ingest._MAX_RETRY_WAIT]  # the delay GitHub asks for, capped


def test_http_a_403_that_is_not_the_rate_limit_raises_at_once(monkeypatch):
    calls, sleeps = _requests(
        monkeypatch,
        [_Resp(403, b'{"message": "Resource not accessible"}', {"X-RateLimit-Remaining": "4999"})],
    )
    with pytest.raises(ingest.RawFetchError, match="HTTP 403"):
        ingest._http_get_bytes("https://api.github.com/x")
    assert len(calls) == 1 and sleeps == []


def test_cli_restores_the_warning_filters_after_a_strict_run(monkeypatch, order_on, tmp_path):
    # fail_on_fallback installs an error filter for the run; a second in-process call must not inherit it
    def boom(*a, **k):
        raise BuildError("stop")

    monkeypatch.setattr(cli, "build_season", boom)
    before = list(warnings.filters)
    assert (
        cli.main(
            ["--dataset", "pbp", "-s", str(SEASON), "-e", str(SEASON), "--base", str(tmp_path)]
        )
        == 1
    )
    assert warnings.filters == before


def _two_games(sources):
    g = pl.read_parquet(FIXTURES / "wnba_pbp_401856909_placed.parquet")
    other = g.with_columns(pl.col("game_id") + 1)
    return pl.concat(
        [
            g.with_columns(pl.lit(sources[0]).alias("order_source")),
            other.with_columns(pl.lit(sources[1]).alias("order_source")),
        ]
    )


def test_v3_check_fails_a_rebuilt_game_that_fell_back_silently_beside_a_placed_one():
    # sdv-py falls back without a V3PlacementWarning when under 95% of a game's rows align
    g = _two_games(["v3_placement", "espn_array"])
    with pytest.raises(BuildError, match="1 of 2 rebuilt-score game.*not placed"):
        build._check_v3_placement(g, SEASON, allow_fallback=False)
    build._check_v3_placement(g, SEASON, allow_fallback=True)
    build._check_v3_placement(g, SEASON, allow_fallback=False, exempt=[int(g["game_id"].max())])


def test_v3_check_skips_an_exempt_game_when_the_other_keeps_espn_scores():
    # game B (exempt: no v3 rows yet) is rebuilt and unplaced; game A keeps its ESPN scores
    g = _two_games(["espn_array", "espn_array"]).with_columns(
        pl.when(pl.col("game_id") == pl.col("game_id").max())
        .then(pl.lit("rebuilt"))
        .otherwise(pl.lit("espn"))
        .alias("score_source")
    )
    with pytest.raises(BuildError, match="no game placed"):
        build._check_v3_placement(g, SEASON, allow_fallback=False)
    build._check_v3_placement(g, SEASON, allow_fallback=False, exempt=[int(g["game_id"].max())])


def test_a_game_that_reshapes_to_no_rows_is_named_in_the_log(monkeypatch, tmp_path):
    monkeypatch.delenv(event_order.ENV, raising=False)
    warned = []
    monkeypatch.setattr(build.log, "warning", lambda msg, *a: warned.append(msg % a))

    def reshaper(final, *, season, game_id):
        if game_id == 2:
            return pl.DataFrame()
        return pl.DataFrame({"game_id": [game_id], "season": [season], "game_play_number": [1]})

    monkeypatch.setitem(reshapers.RESHAPERS, "pbp", reshaper)
    monkeypatch.setitem(reshapers.SEASON_POSTPROCESS, "pbp", lambda out, base: out)
    raw = _raw(tmp_path, {1: "2026-12-01T00:30Z", 2: "2026-12-01T00:30Z"})
    out = build_season("pbp", SEASON, base=tmp_path / "o", raw_root=raw)
    assert out["game_id"].to_list() == [1]
    # the exact id, and only that id (a substring check on "2" matches the count, season or any id)
    assert [m for m in warned if "reshaped to no rows" in m] == [
        f"pbp {SEASON}: 1 game(s) reshaped to no rows and are left out of the season: 2"
    ], warned


def test_the_empty_game_warning_caps_the_listed_ids(monkeypatch, tmp_path):
    monkeypatch.delenv(event_order.ENV, raising=False)
    warned = []
    monkeypatch.setattr(build.log, "warning", lambda msg, *a: warned.append(msg % a))

    def reshaper(final, *, season, game_id):
        if game_id > 1:
            return pl.DataFrame()
        return pl.DataFrame({"game_id": [game_id], "season": [season], "game_play_number": [1]})

    monkeypatch.setitem(reshapers.RESHAPERS, "pbp", reshaper)
    monkeypatch.setitem(reshapers.SEASON_POSTPROCESS, "pbp", lambda out, base: out)
    extra = 2
    n_empty = build._SHOW_FAILED + extra
    raw = _raw(
        tmp_path, {g: "2026-12-01T00:30Z" for g in range(1, n_empty + 2)}
    )  # game 1 has rows, the rest do not
    build_season("pbp", SEASON, base=tmp_path / "o", raw_root=raw)
    (msg,) = [m for m in warned if "reshaped to no rows" in m]
    shown = msg.split("season: ")[1]
    assert f"{n_empty} game(s)" in msg and shown.endswith(f"(+{extra} more)"), msg
    assert len(shown.split(" (+")[0].split(", ")) == build._SHOW_FAILED


def test_v3_check_accepts_a_season_whose_games_all_keep_espn_scores():
    # sdv-py places only rebuilt-score games (espn_v3_placement: a scores-kept game stays in array order by
    # design), so a season with no rebuilt game has nothing to place and is not a missing-release signal
    g = _two_games(["espn_array", "espn_array"]).with_columns(pl.lit("espn").alias("score_source"))
    build._check_v3_placement(g, SEASON, allow_fallback=False)


@pytest.mark.parametrize(
    ("xw_has", "v3_has", "reason"),
    [
        (False, False, "no %s in the crosswalk" % v3_guard.V3_ID),
        (True, False, "no rows in the v3 release"),
        (True, True, "under 95% of its rows aligned with the v3 rows"),
    ],
)
def test_each_fallback_game_is_logged_with_its_season_and_reason(
    monkeypatch, xw_has, v3_has, reason
):
    # owner 2026-12-11: with --allow-v3-fallback, every game that keeps the R1/R2 order is logged by id
    g = _two_games(["v3_placement", "espn_array"])
    placed, fell = int(g["game_id"].min()), int(g["game_id"].max())
    day = dt.date(2026, 12, 1)
    xw = {placed: (_v3id(1), day)} | ({fell: (_v3id(2), day)} if xw_has else {})
    _Releases(xw, [_v3id(1)] + ([_v3id(2)] if v3_has else [])).install(monkeypatch)
    warned = []
    monkeypatch.setattr(build.log, "warning", lambda msg, *a: warned.append(msg % a))
    build._check_v3_placement(g, SEASON, allow_fallback=True)
    assert [m for m in warned if "v3 fallback" in m] == [
        f"pbp {SEASON}: v3 fallback game_id={fell} season={SEASON} reason={reason}"
    ], warned
