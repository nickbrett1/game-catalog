"""IGDB enrichment asset tests (mocked client): igdb_matches (external_games
for digital, name search for physical), game_metadata (paced, resumable),
catalog_views read model."""

from __future__ import annotations

import json
import tempfile

from dagster import build_op_context

from mailroom.db import connect, init_db, upsert_owned_game
from mailroom.verticals.game_catalog import assets


class _StubIgdb:
    def __init__(
        self,
        external: dict | None = None,
        search: dict | None = None,
        details: dict | None = None,
        time_to_beat: dict | None = None,
    ):
        self.external = external or {}
        self.search = search or {}
        self.details = details or {}
        self.time_to_beat = time_to_beat or {}

    def game_by_external_psn_uid(self, uid: str) -> int | None:
        return self.external.get(uid)

    def search_game(self, name: str) -> list[dict]:
        for key, games in self.search.items():
            if key in name:
                return games
        return []

    def game_details(self, game_id: int) -> dict:
        return self.details.get(game_id, {})

    def game_time_to_beats(self, game_ids: list[int]) -> dict[int, dict]:
        return {gid: self.time_to_beat[gid] for gid in game_ids if gid in self.time_to_beat}


def _seed_game(conn, title, platform="playstation 5", psn_content_id=None, igdb_id=None, source="psn_receipt", ownership_class="purchased"):
    upsert_owned_game(
        conn,
        {
            "title": title,
            "normalized_title": assets.normalize_title(title),
            "platform": platform,
            "format": "digital" if psn_content_id else "physical",
            "ownership_class": ownership_class,
            "retailer": None,
            "order_number": None,
            "item_id": None,
            "condition": None,
            "psn_content_id": psn_content_id,
            "igdb_id": igdb_id,
            "acquisition_date": None,
            "price": None,
            "source": source,
            "source_ref": f"t:{title}",
            "status": "owned",
            "is_owned": 1,
            "provenance": f"{source}:{title}",
        },
    )


def _ctx(db, stub, config=None):
    return build_op_context(resources={"db_url": db, "igdb": stub}, config=config)


def test_igdb_search_term_strips_noise():
    assert assets.igdb_search_term("Cyberpunk 2077 - PlayStation 4") == "cyberpunk 2077"
    assert assets.igdb_search_term("SEALED Wildermyth for Sony PlayStation 5 (PS5) w/ Monster") == "wildermyth"
    assert assets.igdb_search_term("Persona 5 Royal - PlayStation 5") == "persona 5 royal"
    assert assets.igdb_search_term("ABZÛ - PlayStation 4") == "abzu"  # accents kept
    # PopMarket's 'Steelbook Edition for Playstation 5' must reduce to the game
    # name — IGDB has no steelbook entry, so the whole suffix is noise.
    assert (
        assets.igdb_search_term("Shin Megami Tensei V: Vengeance Steelbook Edition for Playstation 5")
        == "shin megami tensei v: vengeance"
    )


def test_igdb_search_terms_fallbacks():
    terms = assets.igdb_search_terms("DIRT5")
    assert "dirt 5" in terms  # digit-split recovers the space
    terms = assets.igdb_search_terms("God of War III Remastered Standard Edition - PlayStation 4")
    assert terms[0] == "god war iii"  # stripped (edition phrases removed whole)
    assert "god of war iii remastered standard edition - playstation 4" in terms  # raw fallback
    assert "god war 3" in terms  # roman -> digits variant
    terms = assets.igdb_search_terms("CoffeeTalk")
    assert terms[0] == "coffeetalk"


def test_igdb_matches_prefers_platform_among_same_name_results():
    """Resident Evil 4 case: three same-name entries (2005/2011/2023) — the
    PS5 copy must match the 2023 remake (132181), not the HD (20065)."""
    db = tempfile.mktemp(suffix=".db")
    conn = connect(f"sqlite:///{db}")
    init_db(conn)
    _seed_game(conn, "Resident Evil 4 - PS5", platform="ps5")
    conn.close()

    stub = _StubIgdb(
        search={
            "resident evil 4": [
                {"id": 145201, "name": "Resident Evil 4 and Resident Evil Code: Veronica X Bundle", "platforms": [48, 167]},
                {"id": 20065, "name": "Resident Evil 4", "platforms": [9, 12]},  # HD (PS3)
                {"id": 132181, "name": "Resident Evil 4", "platforms": [48, 167]},  # 2023 remake (PS5)
                {"id": 145191, "name": "Resident Evil 4", "platforms": [8]},  # 2005 original (PS2)
            ]
        }
    )
    assets.igdb_matches(_ctx(f"sqlite:///{db}", stub))
    conn = connect(f"sqlite:///{db}")
    row = conn.execute("SELECT * FROM owned_games").fetchone()
    assert row["igdb_id"] == 132181, "must pick the PS5-platform same-name entry"
    conn.close()


def test_igdb_matches_prefers_exact_name_over_first_result():
    """Elden Ring case: IGDB search ranks Nightreign first — the exact-name
    result must win (the 2022 original, 119133)."""
    db = tempfile.mktemp(suffix=".db")
    conn = connect(f"sqlite:///{db}")
    init_db(conn)
    _seed_game(conn, "ELDEN RING™", platform="playstation 5")
    conn.close()

    stub = _StubIgdb(
        search={
            "elden ring": [
                {"id": 325591, "name": "Elden Ring Nightreign"},
                {"id": 119133, "name": "Elden Ring"},
            ]
        }
    )
    assets.igdb_matches(_ctx(f"sqlite:///{db}", stub))
    conn = connect(f"sqlite:///{db}")
    row = conn.execute("SELECT * FROM owned_games").fetchone()
    assert row["igdb_id"] == 119133, "must pick the exact-name Elden Ring, not Nightreign"
    m = conn.execute("SELECT matched_title FROM igdb_matches").fetchone()
    assert m["matched_title"] == "Elden Ring"
    conn.close()


def test_igdb_matches_recheck_config_rematches_all():
    """recheck config clears igdb_id and re-matches — heals wrong picks
    (a row matched to igdb 999 re-resolves to the exact-name result)."""
    db = tempfile.mktemp(suffix=".db")
    conn = connect(f"sqlite:///{db}")
    init_db(conn)
    _seed_game(conn, "Elden Ring", platform="playstation 5", igdb_id=325591)  # wrong (Nightreign)
    conn.close()

    stub = _StubIgdb(
        search={
            "elden ring": [
                {"id": 325591, "name": "Elden Ring Nightreign", "platforms": [167]},
                {"id": 119133, "name": "Elden Ring", "platforms": [48, 167]},
            ]
        }
    )
    assets.igdb_matches(build_op_context(resources={"db_url": f"sqlite:///{db}", "igdb": stub}, config={"recheck": True}))
    conn = connect(f"sqlite:///{db}")
    row = conn.execute("SELECT * FROM owned_games").fetchone()
    assert row["igdb_id"] == 119133, "recheck must re-resolve to the exact-name Elden Ring"
    conn.close()


def test_igdb_matches_recheck_scoped_to_subset():
    """`only` config scopes a recheck to a subset of rows: rows outside the
    scope keep their (wrong) igdb_id, only the targeted rows are re-matched."""
    db = tempfile.mktemp(suffix=".db")
    conn = connect(f"sqlite:///{db}")
    init_db(conn)
    _seed_game(conn, "Elden Ring", platform="playstation 5", igdb_id=325591)  # wrong (Nightreign)
    _seed_game(conn, "God of War", platform="playstation 5", igdb_id=999)  # wrong, but NOT in scope
    conn.close()

    stub = _StubIgdb(
        search={
            "elden ring": [
                {"id": 325591, "name": "Elden Ring Nightreign", "platforms": [167]},
                {"id": 119133, "name": "Elden Ring", "platforms": [48, 167]},
            ]
        }
    )
    assets.igdb_matches(
        build_op_context(
            resources={"db_url": f"sqlite:///{db}", "igdb": stub},
            config={"recheck": True, "only": ["elden ring"]},
        )
    )
    conn = connect(f"sqlite:///{db}")
    rows = {r["title"]: r["igdb_id"] for r in conn.execute("SELECT title, igdb_id FROM owned_games")}
    assert rows["Elden Ring"] == 119133, "scoped row must be re-matched to the exact-name Elden Ring"
    assert rows["God of War"] == 999, "out-of-scope row must be left untouched"
    conn.close()


def test_igdb_matches_falls_back_when_stripped_term_misses():
    db = tempfile.mktemp(suffix=".db")
    conn = connect(f"sqlite:///{db}")
    init_db(conn)
    _seed_game(conn, "DIRT5", platform="playstation 4")
    conn.close()

    # stripped term "dirt5" matches nothing; digit-split "dirt 5" does
    stub = _StubIgdb(search={"dirt 5": [{"id": 18623, "name": "DIRT 5"}]})
    assets.igdb_matches(_ctx(f"sqlite:///{db}", stub))
    conn = connect(f"sqlite:///{db}")
    row = conn.execute("SELECT * FROM owned_games").fetchone()
    assert row["igdb_id"] == 18623
    conn.close()


def test_igdb_search_term_strips_hits_branding():
    """'Hits' (PlayStation Hits re-release branding) is stripped so the search
    term drops the branding; the internal ':' is retained (matching the rest
    of the pipeline — token matching strips punctuation downstream)."""
    assert assets.igdb_search_term("Uncharted: Nathan Drake Collection Hits - PlayStation 4") == "uncharted: nathan drake collection"
    assert assets._igdb_norm("Uncharted: Nathan Drake Collection Hits") == "uncharted: nathan drake collection"


def test_igdb_matches_hits_branding_title():
    """A 'Hits' re-release title matches its plain IGDB entry (forward token
    containment handles the IGDB 'The' that the title omits)."""
    db = tempfile.mktemp(suffix=".db")
    conn = connect(f"sqlite:///{db}")
    init_db(conn)
    _seed_game(conn, "Uncharted: Nathan Drake Collection Hits - PlayStation 4", platform="playstation 4")
    conn.close()

    stub = _StubIgdb(search={"uncharted: nathan drake collection": [{"id": 35316, "name": "Uncharted: The Nathan Drake Collection", "platforms": [48]}]})
    assets.igdb_matches(_ctx(f"sqlite:///{db}", stub))
    conn = connect(f"sqlite:///{db}")
    row = conn.execute("SELECT * FROM owned_games").fetchone()
    assert row["igdb_id"] == 35316
    conn.close()


def test_igdb_matches_digital_via_external_and_physical_via_search():
    db = tempfile.mktemp(suffix=".db")
    conn = connect(f"sqlite:///{db}")
    init_db(conn)
    _seed_game(conn, "God of War", psn_content_id="UP9000-CUSA07408_00-00000000GODOFWAR")
    _seed_game(conn, "Cyberpunk 2077 - PlayStation 4", platform="playstation 4")
    _seed_game(conn, "Some Obscure Disc Game - PlayStation 5")
    conn.close()

    stub = _StubIgdb(
        external={"UP9000-CUSA07408_00-00000000GODOFWAR": 1942},
        search={"cyberpunk 2077": [{"id": 41494, "name": "Cyberpunk 2077"}]},
    )
    assets.igdb_matches(_ctx(f"sqlite:///{db}", stub))

    conn = connect(f"sqlite:///{db}")
    rows = {r["title"]: r for r in conn.execute("SELECT * FROM owned_games").fetchall()}
    assert rows["God of War"]["igdb_id"] == 1942
    assert rows["Cyberpunk 2077 - PlayStation 4"]["igdb_id"] == 41494
    assert rows["Some Obscure Disc Game - PlayStation 5"]["igdb_id"] is None
    m = conn.execute("SELECT confidence, matched_title FROM igdb_matches WHERE owned_game_id = ?", (rows["God of War"]["id"],)).fetchone()
    assert m["confidence"] == "high"
    conn.close()


def test_game_metadata_paced_resumable_and_catalog_view():
    db = tempfile.mktemp(suffix=".db")
    conn = connect(f"sqlite:///{db}")
    init_db(conn)
    _seed_game(conn, "God of War", igdb_id=1942)
    _seed_game(conn, "Cyberpunk 2077", igdb_id=41494)
    conn.close()

    stub = _StubIgdb(details={1942: {"id": 1942, "name": "God of War", "total_rating": 90.0}})
    assets.game_metadata(_ctx(f"sqlite:///{db}", stub))
    assets.catalog_views(_ctx(f"sqlite:///{db}", stub))

    conn = connect(f"sqlite:///{db}")
    payload = conn.execute("SELECT payload FROM game_metadata WHERE igdb_id = 1942").fetchone()["payload"]
    assert json.loads(payload)["total_rating"] == 90.0
    # resumable: 41494 has no details -> not stored; re-run doesn't refetch 1942
    assets.game_metadata(_ctx(f"sqlite:///{db}", stub))
    assert conn.execute("SELECT COUNT(*) n FROM game_metadata").fetchone()["n"] == 1
    # catalog view joins metadata
    row = conn.execute("SELECT game_id, title, igdb_id, igdb_payload FROM catalog_views WHERE title = 'God of War'").fetchone()
    assert row is not None
    assert row["igdb_payload"] is not None
    conn.close()


def test_game_metadata_refreshes_missing_and_stale_ratings():
    """A payload is fetched once and then skipped, so a game matched before
    IGDB rated it keeps a NULL rating forever and a rated one freezes at its
    match-day score. The two opt-in sweeps (refresh_missing_ratings /
    refresh_stale_days) are what the monthly metadata_refresh job runs."""
    db = tempfile.mktemp(suffix=".db")
    conn = connect(f"sqlite:///{db}")
    init_db(conn)
    _seed_game(conn, "Grand Theft Auto V", igdb_id=1029)
    conn.close()

    def stored_rating():
        c = connect(f"sqlite:///{db}")
        try:
            row = c.execute(
                "SELECT payload FROM game_metadata WHERE igdb_id = 1029"
            ).fetchone()
            return json.loads(row["payload"]).get("total_rating")
        finally:
            c.close()

    base = {"id": 1029, "name": "Grand Theft Auto V",
            "platforms": [{"id": 167, "name": "PlayStation 5"}]}
    # matched at launch, before IGDB had a score
    assets.game_metadata(_ctx(f"sqlite:///{db}", _StubIgdb(details={1029: dict(base)})))
    assert stored_rating() is None

    rated = {**base, "total_rating": 92.0}
    # the default pass is resumable: the cached unrated payload is not revisited
    assets.game_metadata(_ctx(f"sqlite:///{db}", _StubIgdb(details={1029: rated})))
    assert stored_rating() is None

    # ...until the sweep asks for it
    assets.game_metadata(
        _ctx(
            f"sqlite:///{db}",
            _StubIgdb(details={1029: rated}),
            config={"refresh_missing_ratings": True},
        )
    )
    assert stored_rating() == 92.0

    # community score has moved on; only a stale payload is re-fetched
    newer = {**base, "total_rating": 95.5}
    assets.game_metadata(
        _ctx(
            f"sqlite:///{db}",
            _StubIgdb(details={1029: newer}),
            config={"refresh_stale_days": 30},
        )
    )
    assert stored_rating() == 92.0  # just fetched, not stale yet

    c = connect(f"sqlite:///{db}")
    c.execute("UPDATE game_metadata SET fetched_at = datetime('now', '-120 days')")
    c.commit()
    c.close()
    assets.game_metadata(
        _ctx(
            f"sqlite:///{db}",
            _StubIgdb(details={1029: newer}),
            config={"refresh_stale_days": 30},
        )
    )
    assert stored_rating() == 95.5

    # read models are views over game_metadata: the new score is live at once
    assets.catalog_views(_ctx(f"sqlite:///{db}", _StubIgdb(details={1029: newer})))
    c = connect(f"sqlite:///{db}")
    assert c.execute(
        "SELECT rating FROM catalog_views WHERE igdb_id = 1029"
    ).fetchone()["rating"] == 95.5
    c.close()


def test_game_metadata_surfaces_time_to_beat_on_both_views():
    """The batched TTB fetch stores seconds under the payload's `time_to_beat`
    key and both read models expose all three columns; a game IGDB has no data
    for gets NULL (the key is still present, marking the attempt)."""
    db = tempfile.mktemp(suffix=".db")
    conn = connect(f"sqlite:///{db}")
    init_db(conn)
    _seed_game(conn, "God of War", igdb_id=1942)
    _seed_game(conn, "Obscure Game", igdb_id=4242)
    conn.close()

    stub = _StubIgdb(
        details={1942: {"id": 1942, "name": "God of War"},
                 4242: {"id": 4242, "name": "Obscure Game"}},
        time_to_beat={1942: {"hastily": 25200, "normally": 72000, "completely": 180000}},
    )
    assets.game_metadata(_ctx(f"sqlite:///{db}", stub))
    assets.catalog_views(_ctx(f"sqlite:///{db}", stub))
    # catalog_games reads the canonical `games` table, built from owned_games.
    assets.catalog_games(build_op_context(resources={"db_url": f"sqlite:///{db}"}))

    conn = connect(f"sqlite:///{db}")
    for view in ("catalog_views", "catalog_games"):
        row = conn.execute(
            f"SELECT time_to_beat_hastily, time_to_beat_normally, "
            f"time_to_beat_completely FROM {view} WHERE igdb_id = 1942"
        ).fetchone()
        assert row is not None, f"{view} must expose the matched game"
        assert row["time_to_beat_normally"] == 72000, f"{view} must surface seconds"
        assert row["time_to_beat_hastily"] == 25200
        assert row["time_to_beat_completely"] == 180000
        # no TTB data for 4242 -> NULL, but the key is present (attempted)
        row = conn.execute(
            f"SELECT time_to_beat_normally FROM {view} WHERE igdb_id = 4242"
        ).fetchone()
        assert row["time_to_beat_normally"] is None
    assert json.loads(
        conn.execute("SELECT payload FROM game_metadata WHERE igdb_id = 4242").fetchone()["payload"]
    )["time_to_beat"] is None
    conn.close()


def test_game_metadata_backfills_generic_platform_and_marks_psvr2():
    """A generic 'playstation' owned row backfills to the concrete PS5 when the
    matched IGDB entry's platforms are unambiguous, and the view flags PSVR2
    (platform id 390) without changing the platform (PSVR2 runs on PS5)."""
    db = tempfile.mktemp(suffix=".db")
    conn = connect(f"sqlite:///{db}")
    init_db(conn)
    _seed_game(conn, "Some VR Game", platform="playstation", igdb_id=777001)
    conn.close()

    stub = _StubIgdb(details={777001: {"id": 777001, "name": "Some VR Game",
                                       "platforms": [{"id": 167, "name": "PlayStation 5"},
                                                     {"id": 390, "name": "PlayStation VR2"}]}})
    assets.game_metadata(_ctx(f"sqlite:///{db}", stub))
    assets.catalog_views(_ctx(f"sqlite:///{db}", stub))

    conn = connect(f"sqlite:///{db}")
    row = conn.execute("SELECT platform FROM owned_games").fetchone()
    assert row["platform"] == "playstation 5", "generic row must backfill to PS5 (167 present)"
    view = conn.execute("SELECT is_psvr2 FROM catalog_views").fetchone()
    assert view["is_psvr2"] == 1, "platform 390 (PSVR2) must flag is_psvr2"
    conn.close()


def test_game_metadata_backfills_generic_platform_to_ps4():
    db = tempfile.mktemp(suffix=".db")
    conn = connect(f"sqlite:///{db}")
    init_db(conn)
    _seed_game(conn, "Some PS4 Game", platform="ps", igdb_id=777002)
    conn.close()

    stub = _StubIgdb(details={777002: {"id": 777002, "name": "Some PS4 Game",
                                       "platforms": [{"id": 48, "name": "PlayStation 4"}]}})
    assets.game_metadata(_ctx(f"sqlite:///{db}", stub))
    conn = connect(f"sqlite:///{db}")
    row = conn.execute("SELECT platform FROM owned_games").fetchone()
    assert row["platform"] == "playstation 4"
    conn.close()


def test_game_metadata_backfill_leaves_crossgen_ambiguous():
    """A cross-gen game (both PS4 AND PS5) has no single concrete platform —
    the generic row is left alone rather than guessed."""
    db = tempfile.mktemp(suffix=".db")
    conn = connect(f"sqlite:///{db}")
    init_db(conn)
    _seed_game(conn, "Cross Gen Game", platform="playstation", igdb_id=777003)
    conn.close()

    stub = _StubIgdb(details={777003: {"id": 777003, "name": "Cross Gen Game",
                                       "platforms": [{"id": 48, "name": "PlayStation 4"},
                                                     {"id": 167, "name": "PlayStation 5"}]}})
    assets.game_metadata(_ctx(f"sqlite:///{db}", stub))
    conn = connect(f"sqlite:///{db}")
    row = conn.execute("SELECT platform FROM owned_games").fetchone()
    assert row["platform"] == "playstation", "cross-gen must stay generic (ambiguous)"
    conn.close()


def test_owned_games_receipts_path_supplies_ownership_class():
    """Regression: the receipts path of owned_games must supply ownership_class
    (latent bug from the schema change — ProgrammingError otherwise)."""
    db = tempfile.mktemp(suffix=".db")
    conn = connect(f"sqlite:///{db}")
    init_db(conn)
    conn.execute(
        """INSERT INTO classified_game_items (source, order_number, item_key, title, platform, classification, reason)
           VALUES ('gamestop', 'o1', 'o1:game', 'Cyberpunk 2077 - PlayStation 4', 'playstation 4', 'playstation_game', 'platform match')"""
    )
    conn.commit()
    conn.close()

    assets.owned_games(_ctx(f"sqlite:///{db}", _StubIgdb()))
    conn = connect(f"sqlite:///{db}")
    row = conn.execute("SELECT format, ownership_class FROM owned_games").fetchone()
    assert row["format"] == "physical"
    assert row["ownership_class"] == "purchased"
    conn.close()


def test_owned_games_classifies_zero_price_psn_receipt_as_psplus_claim():
    """PSN Store emails with a $0.00 line item are PS+ claims (Hot Wheels
    Unleashed 10/04/2022, Witcher 3 Complete Edition 12/14/2022) — NOT
    purchases. A paid PSN item stays purchased; the price is threaded through."""
    db = tempfile.mktemp(suffix=".db")
    conn = connect(f"sqlite:///{db}")
    init_db(conn)
    for order, title, price in [
        ("369813850135", "HOT WHEELS UNLEASHED™ (Game)", "$0.00"),
        ("384720390939", "The Witcher 3: Wild Hunt – Complete Edition (Game)", "$0.00"),
        ("787094772850142", "Armello™ (Game)", "$7.49"),
    ]:
        item_key = f"{order}:0"
        conn.execute(
            """INSERT INTO parsed_purchases(source, order_number, item_key, purchased_at, title, platform, price)
               VALUES ('psn_receipt', ?, ?, '2022-10-04', ?, 'playstation', ?)""",
            (order, item_key, title, price),
        )
        conn.execute(
            """INSERT INTO classified_game_items(source, order_number, item_key, title, platform, classification, reason)
               VALUES ('psn_receipt', ?, ?, ?, 'playstation', 'playstation_game', 'PSN receipt (platform implicit)')""",
            (order, item_key, title),
        )
    conn.commit()
    conn.close()

    assets.owned_games(_ctx(f"sqlite:///{db}", _StubIgdb()))
    conn = connect(f"sqlite:///{db}")
    rows = {r["title"]: r for r in conn.execute("SELECT * FROM owned_games").fetchall()}
    assert rows["HOT WHEELS UNLEASHED™ (Game)"]["ownership_class"] == "psplus_claimed"
    assert rows["HOT WHEELS UNLEASHED™ (Game)"]["price"] == "$0.00"
    assert rows["The Witcher 3: Wild Hunt – Complete Edition (Game)"]["ownership_class"] == "psplus_claimed"
    assert rows["Armello™ (Game)"]["ownership_class"] == "purchased"
    assert rows["Armello™ (Game)"]["price"] == "$7.49"
    conn.close()


def test_owned_games_merge_order_paid_receipt_wins_over_claim():
    """Same game from two receipts — one paid, one $0 PS+ claim — the merged
    row is 'purchased' (any real purchase owns the game) regardless of row
    order; a claim-only game stays 'psplus_claimed'."""
    db = tempfile.mktemp(suffix=".db")
    conn = connect(f"sqlite:///{db}")
    init_db(conn)
    for order, price in [
        ("263932697921", "$39.99"),   # paid purchase
        ("384720390939", "$0.00"),    # later $0 PS+ claim (Witcher 3 case)
    ]:
        item_key = f"{order}:0"
        conn.execute(
            """INSERT INTO parsed_purchases(source, order_number, item_key, purchased_at, title, platform, price)
               VALUES ('psn_receipt', ?, ?, '2022-12-14', 'The Witcher 3: Wild Hunt – Complete Edition (Game)', 'playstation', ?)""",
            (order, item_key, price),
        )
        conn.execute(
            """INSERT INTO classified_game_items(source, order_number, item_key, title, platform, classification, reason)
               VALUES ('psn_receipt', ?, ?, 'The Witcher 3: Wild Hunt – Complete Edition (Game)', 'playstation', 'playstation_game', 'PSN receipt (platform implicit)')""",
            (order, item_key),
        )
    conn.commit()
    conn.close()

    assets.owned_games(_ctx(f"sqlite:///{db}", _StubIgdb()))
    conn = connect(f"sqlite:///{db}")
    row = conn.execute("SELECT ownership_class, price FROM owned_games").fetchone()
    assert row["ownership_class"] == "purchased"  # the $39.99 purchase wins
    conn.close()


class _ExactKeyStub(_StubIgdb):
    """search stub keyed on the FULL normalized term (not substring), so a
    multi-term search ('gods' vs 'gods remastered') returns different results."""

    def search_game(self, name: str) -> list[dict]:
        key = name.strip().lower()
        if key in self.search:
            return self.search[key]
        return []


def test_igdb_matches_multi_term_exact_surfaces_gods_remastered():
    """GODS Remastered case: stripped term 'gods' ranks God of War Ragnarök
    first, but the raw term 'gods remastered' surfaces the exact entry — the
    matcher must search every term and prefer the exact-name result."""
    db = tempfile.mktemp(suffix=".db")
    conn = connect(f"sqlite:///{db}")
    init_db(conn)
    _seed_game(conn, "GODS Remastered", platform="playstation 4", source="psn_api")
    conn.close()

    stub = _ExactKeyStub(
        search={
            "gods": [{"id": 112875, "name": "God of War Ragnarök", "platforms": [48, 167]}],
            "gods remastered": [{"id": 112099, "name": "Gods Remastered", "platforms": [48, 130]}],
        }
    )
    assets.igdb_matches(_ctx(f"sqlite:///{db}", stub))
    conn = connect(f"sqlite:///{db}")
    row = conn.execute("SELECT * FROM owned_games").fetchone()
    assert row["igdb_id"] == 112099, "must pick the exact-name Gods Remastered, not Ragnarök"
    conn.close()


def test_igdb_matches_single_token_title_corrected_by_repair():
    """Unplugged case: the single-token search ranks Rock Band Unplugged first
    (no exact name in the top results), so igdb_matches alone picks it — the
    content-id repair that runs after it in the same job must re-pin the VR
    game (153854). The read model never shows the wrong pick."""
    db = tempfile.mktemp(suffix=".db")
    conn = connect(f"sqlite:///{db}")
    init_db(conn)
    _seed_game(conn, "Unplugged", platform="playstation 5", psn_content_id="UP3535-PPSA14005_00-0297859396070977", source="psn_api")
    conn.close()

    stub = _StubIgdb(
        search={
            "unplugged": [{"id": 2721, "name": "Rock Band Unplugged", "platforms": [38]}],
        }
    )
    assets.igdb_matches(_ctx(f"sqlite:///{db}", stub))
    from mailroom.verticals.game_catalog.repairs import apply_catalog_repairs

    conn = connect(f"sqlite:///{db}")
    apply_catalog_repairs(conn)  # the repair runs after igdb_matches in production
    row = conn.execute("SELECT * FROM owned_games").fetchone()
    assert row["igdb_id"] == 153854, "repair must pin Unplugged (VR air guitar), not Rock Band Unplugged"
    conn.close()


def test_igdb_matches_token_gate_rejects_unrelated_first_result():
    """The Music of Dreams case: no exact IGDB game exists; the gated fallback
    must reject 'High School Musical: Livin' the Dream' (no token overlap on
    'music'/'dreams') instead of linking a random game."""
    db = tempfile.mktemp(suffix=".db")
    conn = connect(f"sqlite:///{db}")
    init_db(conn)
    _seed_game(conn, "The Music of Dreams", platform="playstation 4", psn_content_id="UP9000-CUSA18544_00-DREAMSOST0000001", source="psn_api")
    conn.close()

    stub = _StubIgdb(
        search={
            "music dreams": [{"id": 49478, "name": "High School Musical: Livin' the Dream", "platforms": [38]}],
        }
    )
    assets.igdb_matches(_ctx(f"sqlite:///{db}", stub))
    conn = connect(f"sqlite:///{db}")
    row = conn.execute("SELECT * FROM owned_games").fetchone()
    assert row["igdb_id"] is None, "must not match the Dreams OST to a random High School Musical game"
    conn.close()


def test_igdb_matches_surfaces_ambiguous_reject_to_review_queue():
    """Issue 1 hardening: a row that stays unmatched DESPITE IGDB returning
    candidates (the picker can't confidently tie it) must be surfaced to
    review_queue (reason 'igdb_match_unmatched'), not fail silently in the
    needs-match list."""
    db = tempfile.mktemp(suffix=".db")
    conn = connect(f"sqlite:///{db}")
    init_db(conn)
    # A PS+ claim whose title IGDB returns candidates for, but none tie cleanly.
    _seed_game(conn, "The Music of Dreams", platform="playstation 4", psn_content_id="UP9000-CUSA18544_00-DREAMSOST0000001", source="ps_plus", ownership_class="psplus_claimed")
    conn.close()

    stub = _StubIgdb(
        search={
            "music dreams": [{"id": 49478, "name": "High School Musical: Livin' the Dream", "platforms": [38]}],
        }
    )
    assets.igdb_matches(_ctx(f"sqlite:///{db}", stub))
    conn = connect(f"sqlite:///{db}")
    row = conn.execute("SELECT * FROM owned_games").fetchone()
    assert row["igdb_id"] is None, "must stay unmatched (no confident tie)"
    flag = conn.execute(
        "SELECT * FROM review_queue WHERE reason = 'igdb_match_unmatched' AND status = 'open'"
    ).fetchone()
    assert flag is not None, "ambiguous reject must be surfaced to review_queue"
    assert "High School Musical" in flag["payload"], "payload should list the candidates it rejected"
    assert flag["source"] == "ps_plus"
    conn.close()


def test_igdb_matches_resolves_stale_review_flag_after_match():
    """Issue 1 hardening: once an ambiguous game is matched (auto/manual later),
    the open 'igdb_match_unmatched' flag auto-resolves so it doesn't accumulate."""
    db = tempfile.mktemp(suffix=".db")
    conn = connect(f"sqlite:///{db}")
    init_db(conn)
    _seed_game(conn, "The Music of Dreams", platform="playstation 4", psn_content_id="UP9000-CUSA18544_00-DREAMSOST0000001", source="ps_plus", ownership_class="psplus_claimed")
    conn.close()

    stub = _StubIgdb(
        search={
            "music dreams": [{"id": 49478, "name": "High School Musical: Livin' the Dream", "platforms": [38]}],
        }
    )
    assets.igdb_matches(_ctx(f"sqlite:///{db}", stub))
    conn = connect(f"sqlite:///{db}")
    flag = conn.execute("SELECT * FROM review_queue WHERE reason = 'igdb_match_unmatched' AND status = 'open'").fetchone()
    assert flag is not None, "first pass must surface the ambiguous reject"
    # Now the game gets matched (auto re-match later, or a manual pick).
    conn.execute("UPDATE owned_games SET igdb_id = 49478, updated_at = datetime('now')")
    conn.commit()
    conn.close()

    assets.igdb_matches(_ctx(f"sqlite:///{db}", stub))
    conn = connect(f"sqlite:///{db}")
    resolved = conn.execute(
        "SELECT * FROM review_queue WHERE reason = 'igdb_match_unmatched' AND status = 'resolved'"
    ).fetchall()
    assert any(r["title"] == "The Music of Dreams" for r in resolved), \
        "the flag must resolve once the game is matched"
    conn.close()


def test_igdb_matches_prefers_base_game_over_dlc_shadow():
    """'Crypt of the NecroDancer (Full Game)' (receipt, no content id): the
    stripped term 'crypt necrodancer' forward-contains both the base game and
    the 'Synchrony' DLC, and IGDB ranks the DLC first — the picker must choose
    the SHORTEST matching name (the base game, 7886), not the DLC (212583)."""
    db = tempfile.mktemp(suffix=".db")
    conn = connect(f"sqlite:///{db}")
    init_db(conn)
    _seed_game(conn, "Crypt of the NecroDancer (Full Game)", platform="playstation", source="psn_receipt")
    conn.close()

    stub = _StubIgdb(
        search={
            "crypt necrodancer": [
                {"id": 212583, "name": "Crypt of the NecroDancer: Synchrony", "platforms": [48, 167]},
                {"id": 7886, "name": "Crypt of the NecroDancer", "platforms": [48, 130]},
            ],
        }
    )
    assets.igdb_matches(_ctx(f"sqlite:///{db}", stub))
    conn = connect(f"sqlite:///{db}")
    row = conn.execute("SELECT * FROM owned_games").fetchone()
    assert row["igdb_id"] == 7886, "must pick the base game, not the Synchrony DLC"
    conn.close()


def test_igdb_matches_roman_numeral_sequel():
    """God of War III Remastered case: 'iii' normalizes to '3' so the sequel
    search term finds the correct entry; the PS4 copy picks the Remastered
    entry over the 2010 PS3 original."""
    db = tempfile.mktemp(suffix=".db")
    conn = connect(f"sqlite:///{db}")
    init_db(conn)
    _seed_game(conn, "God of War III Remastered Standard Edition - PlayStation 4", platform="playstation 4", source="gamestop")
    conn.close()

    stub = _ExactKeyStub(
        search={
            "god war iii": [
                {"id": 1112, "name": "God of War III", "platforms": [9]},
                {"id": 15854, "name": "God of War III Remastered", "platforms": [48]},
            ],
            "god war 3": [
                {"id": 1112, "name": "God of War III", "platforms": [9]},
                {"id": 15854, "name": "God of War III Remastered", "platforms": [48]},
            ],
        }
    )
    assets.igdb_matches(_ctx(f"sqlite:///{db}", stub))
    conn = connect(f"sqlite:///{db}")
    row = conn.execute("SELECT * FROM owned_games").fetchone()
    assert row["igdb_id"] == 15854, "must pick the PS4 God of War III Remastered, not the 2010 original"
    conn.close()


def test_igdb_matches_single_token_edition_title():
    """'Control Ultimate Edition' strips to the single token 'control' — the
    exact name 'Control' must still match (no blind-fallback regression)."""
    db = tempfile.mktemp(suffix=".db")
    conn = connect(f"sqlite:///{db}")
    init_db(conn)
    _seed_game(conn, "Control Ultimate Edition", platform="playstation 4", source="psn_api")
    conn.close()

    stub = _StubIgdb(
        search={
            "control": [
                {"id": 103329, "name": "Control", "platforms": [48, 167]},
                {"id": 227808, "name": "Mob Control", "platforms": [34]},
            ]
        }
    )
    assets.igdb_matches(_ctx(f"sqlite:///{db}", stub))
    conn = connect(f"sqlite:///{db}")
    row = conn.execute("SELECT * FROM owned_games").fetchone()
    assert row["igdb_id"] == 103329, "single-token term must match the exact-name 'Control'"
    conn.close()


def test_igdb_matches_concatenated_title_matches_spaced_name():
    """'CoffeeTalk' (PSN concatenates the words) must match IGDB 'Coffee Talk'
    via the space-less name check."""
    db = tempfile.mktemp(suffix=".db")
    conn = connect(f"sqlite:///{db}")
    init_db(conn)
    _seed_game(conn, "CoffeeTalk", platform="playstation 4", source="psn_api")
    conn.close()

    stub = _StubIgdb(
        search={
            "coffeetalk": [{"id": 106847, "name": "Coffee Talk", "platforms": [48]}],
        }
    )
    assets.igdb_matches(_ctx(f"sqlite:///{db}", stub))
    conn = connect(f"sqlite:///{db}")
    row = conn.execute("SELECT * FROM owned_games").fetchone()
    assert row["igdb_id"] == 106847
    conn.close()


def test_igdb_matches_receipt_title_with_extra_words():
    """'Unplugged - Air Guitar (Game)' (receipt) must match the VR game
    'Unplugged' via reverse containment (name tokens are a subset of the
    term), not stay unmatched."""
    db = tempfile.mktemp(suffix=".db")
    conn = connect(f"sqlite:///{db}")
    init_db(conn)
    _seed_game(conn, "Unplugged - Air Guitar (Game)", platform="playstation", source="psn_receipt")
    conn.close()

    stub = _StubIgdb(
        search={
            "unplugged - air guitar": [{"id": 153854, "name": "Unplugged", "platforms": [167]}],
        }
    )
    assets.igdb_matches(_ctx(f"sqlite:///{db}", stub))
    conn = connect(f"sqlite:///{db}")
    row = conn.execute("SELECT * FROM owned_games").fetchone()
    assert row["igdb_id"] == 153854
    conn.close()


def test_igdb_matches_single_token_common_word_stays_unmatched():
    """'Skyrim' / 'Dreams' are single common-word tokens: a longer name that
    merely CONTAINS the token ('The Elder Scrolls V: Skyrim', '...of Dreams')
    must not auto-link — ambiguous titles stay unmatched for review."""
    db = tempfile.mktemp(suffix=".db")
    conn = connect(f"sqlite:///{db}")
    init_db(conn)
    _seed_game(conn, "Dreams™", platform="playstation 4", source="psn_api")
    conn.close()

    stub = _StubIgdb(
        search={
            "dreams": [
                {"id": 330338, "name": "The House in Fata Morgana: Remake of Dreams", "platforms": [48, 167]},
                {"id": 11155, "name": "Dreams", "platforms": [48]},
            ]
        }
    )
    assets.igdb_matches(_ctx(f"sqlite:///{db}", stub))
    conn = connect(f"sqlite:///{db}")
    row = conn.execute("SELECT * FROM owned_games").fetchone()
    assert row["igdb_id"] == 11155, "the exact-name 'Dreams' entry wins when present"
    conn.close()


def test_igdb_matches_single_token_ambiguous_no_exact_stays_unmatched():
    """No exact-name entry in the results -> single-token title stays
    unmatched instead of linking a game that merely contains the word."""
    db = tempfile.mktemp(suffix=".db")
    conn = connect(f"sqlite:///{db}")
    init_db(conn)
    _seed_game(conn, "Skyrim", platform="playstation 4", source="psn_api")
    conn.close()

    stub = _StubIgdb(
        search={
            "skyrim": [{"id": 13934, "name": "The Elder Scrolls V: Skyrim", "platforms": [48, 167]}],
        }
    )
    assets.igdb_matches(_ctx(f"sqlite:///{db}", stub))
    conn = connect(f"sqlite:///{db}")
    row = conn.execute("SELECT * FROM owned_games").fetchone()
    assert row["igdb_id"] is None, "ambiguous single-token title must stay unmatched (review)"
    conn.close()


def test_igdb_matches_roman_single_i_at_end():
    """'The Last of Us Part I' normalizes to 'part 1' — a 'Part 1 - PS5'
    title must exact-match it (single 'i' roman conversion, final token only)."""
    db = tempfile.mktemp(suffix=".db")
    conn = connect(f"sqlite:///{db}")
    init_db(conn)
    _seed_game(conn, "The Last of Us Part 1 - PlayStation 5", platform="playstation 5", source="bestbuy")
    conn.close()

    stub = _StubIgdb(
        search={
            "last part 1": [
                {"id": 204350, "name": "The Last of Us Part I", "platforms": [6, 167]},
            ]
        }
    )
    assets.igdb_matches(_ctx(f"sqlite:///{db}", stub))
    conn = connect(f"sqlite:///{db}")
    row = conn.execute("SELECT * FROM owned_games").fetchone()
    assert row["igdb_id"] == 204350
    conn.close()


def test_igdb_search_term_strips_version_word():
    assert assets.igdb_search_term("Wreckfest PlayStation®5 Version (Game)") == "wreckfest"


def test_igdb_matches_restores_manual_match_after_reingestion():
    """A full re-ingestion rebuilds owned_games with igdb_id=NULL, silently
    dropping human picks. igdb_matches must re-apply any prior MANUAL match
    (confidence='manual' in igdb_matches) to the re-ingested row before the
    auto-matcher runs — so a pick survives even when the auto-matcher can't
    re-find the game."""
    db = tempfile.mktemp(suffix=".db")
    conn = connect(f"sqlite:///{db}")
    init_db(conn)
    # 1) a game was manually matched (igdb_id set + a durable 'manual' igdb_matches row)
    _seed_game(conn, "Jotun", platform="playstation 4", igdb_id=14147, source="psn_receipt")
    gid = conn.execute("SELECT id FROM owned_games WHERE title = 'Jotun'").fetchone()["id"]
    conn.execute(
        "INSERT OR IGNORE INTO igdb_matches(owned_game_id, igdb_id, confidence, matched_title) VALUES (?,?,?,?)",
        (gid, 14147, "manual", "Jotun"),
    )
    conn.commit()
    # 2) full re-ingestion wipes igdb_id on the owned row (auto-matcher, given a
    #    stub that can't find the title, would otherwise leave it unmatched)
    conn.execute("UPDATE owned_games SET igdb_id = NULL WHERE id = ?", (gid,))
    conn.commit()
    conn.close()

    stub = _StubIgdb(search={})  # auto-match finds nothing
    assets.igdb_matches(_ctx(f"sqlite:///{db}", stub))

    conn = connect(f"sqlite:///{db}")
    row = conn.execute("SELECT * FROM owned_games WHERE id = ?", (gid,)).fetchone()
    assert row["igdb_id"] == 14147, "manual pick must be restored after re-ingestion"
    conn.close()


def test_igdb_matches_restore_uses_stable_identity_not_row_id():
    """The restore must re-apply the manual pick to the RE-INGESTED row even
    when it's a NEW owned row id (a receipt re-parse that created a fresh row),
    matched on (normalized_title, platform, format) rather than the old id."""
    db = tempfile.mktemp(suffix=".db")
    conn = connect(f"sqlite:///{db}")
    init_db(conn)
    # 1) an OLD row was manually matched to Jotun and then retired by a re-ingestion
    _seed_game(conn, "Jotun", platform="playstation 4", igdb_id=14147, source="psn_receipt")
    old = conn.execute("SELECT id FROM owned_games WHERE title = 'Jotun'").fetchone()["id"]
    conn.execute(
        "INSERT OR IGNORE INTO igdb_matches(owned_game_id, igdb_id, confidence, matched_title) VALUES (?,?,?,?)",
        (old, 14147, "manual", "Jotun"),
    )
    conn.execute("UPDATE owned_games SET is_owned=0, igdb_id=NULL WHERE id = ?", (old,))
    # 2) a NEW row (same stable identity) was created for the re-ingested receipt
    conn.execute(
        """INSERT INTO owned_games(title, normalized_title, platform, format, ownership_class,
               source, is_owned, igdb_id, provenance)
           VALUES ('Jotun', 'jotun', 'playstation 4', 'physical', 'purchased', 'psn_receipt', 1, NULL, 'psn_receipt:new')"""
    )
    new = conn.execute(
        "SELECT id FROM owned_games WHERE provenance = 'psn_receipt:new'"
    ).fetchone()["id"]
    assert new != old
    conn.commit()
    conn.close()

    stub = _StubIgdb(search={})
    assets.igdb_matches(_ctx(f"sqlite:///{db}", stub))

    conn = connect(f"sqlite:///{db}")
    row = conn.execute("SELECT * FROM owned_games WHERE id = ?", (new,)).fetchone()
    assert row["igdb_id"] == 14147, "manual pick must transfer to the re-ingested row"
    conn.close()


def test_igdb_matches_restore_tolerates_generic_platform_reparse():
    """A re-parse can retire the CONCRETE-platform row the user manually matched
    and create a fresh GENERIC ('playstation') row (the owned_games asset
    defaults receipt rows to 'playstation'). The restore must still transfer
    the manual pick — matching 'playstation' to 'playstation 4' like the
    dedup/upsert logic does — or the pick silently falls off the needs-match
    list (the bug: g.platform = orig.platform exact match)."""
    db = tempfile.mktemp(suffix=".db")
    conn = connect(f"sqlite:///{db}")
    init_db(conn)
    # 1) user manually matched 'Jotun' on a concrete PS4 row yesterday
    _seed_game(conn, "Jotun", platform="playstation 4", igdb_id=14147, source="psn_api")
    old = conn.execute("SELECT id FROM owned_games WHERE title = 'Jotun'").fetchone()["id"]
    conn.execute(
        "INSERT OR IGNORE INTO igdb_matches(owned_game_id, igdb_id, confidence, matched_title) VALUES (?,?,?,?)",
        (old, 14147, "manual", "Jotun"),
    )
    conn.execute("UPDATE owned_games SET is_owned=0, igdb_id=NULL WHERE id = ?", (old,))
    # 2) a re-parse creates a fresh GENERIC-platform row (receipts carry no hint)
    conn.execute(
        """INSERT INTO owned_games(title, normalized_title, platform, format, ownership_class,
               source, is_owned, igdb_id, provenance)
           VALUES ('Jotun', 'jotun', 'playstation', 'physical', 'purchased', 'psn_receipt', 1, NULL, 'psn_receipt:new')"""
    )
    new = conn.execute(
        "SELECT id FROM owned_games WHERE provenance = 'psn_receipt:new'"
    ).fetchone()["id"]
    assert new != old
    conn.commit()
    conn.close()

    stub = _StubIgdb(search={})  # auto-match finds nothing — only restore can save it
    assets.igdb_matches(_ctx(f"sqlite:///{db}", stub))

    conn = connect(f"sqlite:///{db}")
    row = conn.execute("SELECT * FROM owned_games WHERE id = ?", (new,)).fetchone()
    assert row["igdb_id"] == 14147, "manual pick must survive a generic-platform re-parse"
    conn.close()


def test_igdb_matches_restore_tolerant_identity_fallback():
    """A manual pick must survive even when the exact restore can't fire: the
    fresh re-ingested row's title differs cosmetically from the row the match
    was recorded on (stray quote / platform word), so normalized_title equality
    fails. The tolerant-identity fallback (noise-collapsed key on the manual
    record's matched_title) restores it anyway (memos/7-unmatched Diablo IV)."""
    db = tempfile.mktemp(suffix=".db")
    conn = connect(f"sqlite:///{db}")
    init_db(conn)
    # user manually matched the clean 'Diablo IV' on an orig row (now retired)
    conn.execute(
        """INSERT INTO owned_games(title, normalized_title, platform, format, ownership_class,
               source, is_owned, igdb_id, provenance)
           VALUES ('Diablo IV', 'diablo iv', 'playstation 5', 'physical', 'purchased',
                   'amazon', 0, 125165, 'amazon:orig')"""
    )
    orig = conn.execute("SELECT id FROM owned_games WHERE provenance='amazon:orig'").fetchone()["id"]
    conn.execute(
        "INSERT OR IGNORE INTO igdb_matches(owned_game_id, igdb_id, confidence, matched_title) VALUES (?,?,?,?)",
        (orig, 125165, "manual", "Diablo IV"),
    )
    # fresh re-ingested row with a corrupted title (stray quote + platform word)
    conn.execute(
        """INSERT INTO owned_games(title, normalized_title, platform, format, ownership_class,
               source, is_owned, igdb_id, provenance)
           VALUES ('Diablo IV - PlayStation 5"', 'diablo iv - "', 'playstation 5', 'physical',
                   'purchased', 'amazon', 1, NULL, 'amazon:new')"""
    )
    new = conn.execute("SELECT id FROM owned_games WHERE provenance='amazon:new'").fetchone()["id"]
    assert new != orig
    conn.commit()
    conn.close()

    stub = _StubIgdb(search={})  # no auto-match — only restore can save it
    assets.igdb_matches(_ctx(f"sqlite:///{db}", stub))

    conn = connect(f"sqlite:///{db}")
    row = conn.execute("SELECT * FROM owned_games WHERE id = ?", (new,)).fetchone()
    assert row["igdb_id"] == 125165, "tolerant-identity fallback must restore the manual pick"
    conn.close()


def test_igdb_matches_restore_fallback_collapses_duplicate_into_sibling():
    """The recurring leak (memos/7-unmatched): a fresh unmatched receipt row is a
    duplicate of an already-OWNED canonical that claims the same
    (igdb_id, platform, format). The tolerant fallback must COLLAPSE the fresh
    row into that sibling (retire it), not skip it — dedup only merges
    matched-with-matched, so skipping leaves it unmatched forever."""
    db = tempfile.mktemp(suffix=".db")
    conn = connect(f"sqlite:///{db}")
    init_db(conn)
    # owned canonical with a manual record
    _seed_game(conn, "Final Fantasy Tactics –The Ivalice Chronicles– Amazon Exclusive Edition",
               platform="playstation 5", igdb_id=358669, source="amazon")
    canon = conn.execute("SELECT id FROM owned_games WHERE igdb_id = 358669").fetchone()["id"]
    conn.execute(
        "INSERT OR IGNORE INTO igdb_matches(owned_game_id, igdb_id, confidence, matched_title) VALUES (?,?,?,?)",
        (canon, 358669, "manual", "FINAL FANTASY TACTICS –The Ivalice Chronicles– Amazon Exclusive Edition"),
    )
    # fresh unmatched duplicate receipt (the recurring leak)
    conn.execute(
        """INSERT INTO owned_games(title, normalized_title, platform, format, ownership_class,
               source, is_owned, igdb_id, provenance)
           VALUES ('FINAL FANTASY TACTICS –The Ivalice Chronicles– Amazon Exclusive Edition',
                   'final fantasy tactics -the ivalice chronicles- amazon exclusive edition',
                   'playstation 5', 'physical', 'purchased', 'amazon', 1, NULL, 'amazon:new')"""
    )
    fresh = conn.execute("SELECT id FROM owned_games WHERE provenance='amazon:new'").fetchone()["id"]
    assert fresh != canon
    conn.commit()
    conn.close()

    stub = _StubIgdb(search={})
    assets.igdb_matches(_ctx(f"sqlite:///{db}", stub))

    conn = connect(f"sqlite:///{db}")
    fresh_row = conn.execute("SELECT * FROM owned_games WHERE id = ?", (fresh,)).fetchone()
    assert fresh_row["is_owned"] == 0, "duplicate fresh row must be retired (merged into canonical)"
    canon_row = conn.execute("SELECT * FROM owned_games WHERE id = ?", (canon,)).fetchone()
    assert canon_row["igdb_id"] == 358669 and canon_row["is_owned"] == 1
    conn.close()


def test_igdb_matches_restore_key_strips_raw_listing_noise():
    """The restore-fallback runs BEFORE catalog_quality_repairs cleans titles, so
    a fresh row can still carry raw listing noise — '(Downloadable Game)' or
    ' and 1 more item'. _restore_identity_key must strip that so the manual pick
    still matches (memos/7-unmatched: Invisible/Virginia/Diablo + LIMBO/Thumper)."""
    db = tempfile.mktemp(suffix=".db")
    conn = connect(f"sqlite:///{db}")
    init_db(conn)
    # manual record for Invisible, Inc. Console Edition -> igdb 6044
    conn.execute(
        """INSERT INTO owned_games(title, normalized_title, platform, format, ownership_class,
               source, is_owned, igdb_id, provenance)
           VALUES ('Invisible, Inc. Console Edition', 'invisible, inc. console edition',
                   'playstation 4', 'digital', 'purchased', 'psn_api', 0, 6044, 'psn:inv')"""
    )
    orig = conn.execute("SELECT id FROM owned_games WHERE provenance='psn:inv'").fetchone()["id"]
    conn.execute(
        "INSERT OR IGNORE INTO igdb_matches(owned_game_id, igdb_id, confidence, matched_title) VALUES (?,?,?,?)",
        (orig, 6044, "manual", "Invisible, Inc. Console Edition"),
    )
    # fresh receipt row with RAW title (downloadable marker not yet cleaned)
    conn.execute(
        """INSERT INTO owned_games(title, normalized_title, platform, format, ownership_class,
               source, is_owned, igdb_id, provenance)
           VALUES ('Invisible, Inc. Console Edition (Downloadable Game)',
                   'invisible, inc. console edition (downloadable game)',
                   'playstation', 'digital', 'purchased', 'psn_receipt', 1, NULL, 'psn:new')"""
    )
    new = conn.execute("SELECT id FROM owned_games WHERE provenance='psn:new'").fetchone()["id"]
    conn.commit()
    conn.close()

    stub = _StubIgdb(search={})
    assets.igdb_matches(_ctx(f"sqlite:///{db}", stub))

    conn = connect(f"sqlite:///{db}")
    row = conn.execute("SELECT * FROM owned_games WHERE id = ?", (new,)).fetchone()
    assert row["igdb_id"] == 6044, "raw '(Downloadable Game)' suffix must still match the manual pick"
    conn.close()


def test_game_metadata_drops_implausible_time_to_beat_and_scrubs_cached_junk():
    """IGDB's game_time_to_beats rows are community-submitted: a fresh release
    can average out to thousands of hours (GTA VI: 'normally' 8165h with 100%
    *below* the main story). Display-only nonsense is worse than no number, so
    an implausible record is dropped and cached junk is scrubbed without an
    API call."""
    # pure rule table
    assert assets.sane_time_to_beat({"hastily": 25200, "normally": 72000, "completely": 180000}) == {
        "hastily": 25200,
        "normally": 72000,
        "completely": 180000,
    }
    assert assets.sane_time_to_beat({"normally": 72000}) == {"normally": 72000}
    assert assets.sane_time_to_beat(None) is None
    assert assets.sane_time_to_beat({}) is None
    # ordering violated -> whole record junk
    assert assets.sane_time_to_beat(
        {"hastily": 5918400, "normally": 29394900, "completely": 1162800}
    ) is None
    # absurd average: only the poisoned field is dropped, the rest survives
    assert assets.sane_time_to_beat(
        {"hastily": 3600, "normally": 29_000_000, "completely": 30_000_000}
    ) == {"hastily": 3600}
    # a small inversion is normal (IGDB averages the fields over different
    # submissions): GTA V is 86.0h / 85.7h / 100h and must stay
    assert assets.sane_time_to_beat(
        {"hastily": 309600, "normally": 308400, "completely": 360000}
    ) == {"hastily": 309600, "normally": 308400, "completely": 360000}
    # non-positive submissions are junk, not a 0h playtime
    assert assets.sane_time_to_beat({"normally": 0}) is None

    db = tempfile.mktemp(suffix=".db")
    conn = connect(f"sqlite:///{db}")
    init_db(conn)
    _seed_game(conn, "Grand Theft Auto VI", igdb_id=52189)
    # junk already cached by an earlier run (before the guard existed)
    conn.execute(
        "INSERT OR REPLACE INTO game_metadata(igdb_id, payload) VALUES (?, ?)",
        (
            52189,
            json.dumps(
                {
                    "id": 52189,
                    "platforms": [{"id": 167, "name": "PlayStation 5"}],
                    "time_to_beat": {
                        "hastily": 5918400,
                        "normally": 29394900,
                        "completely": 1162800,
                    },
                }
            ),
        ),
    )
    conn.commit()
    conn.close()

    assets.game_metadata(_ctx(f"sqlite:///{db}", _StubIgdb()))
    conn = connect(f"sqlite:///{db}")
    payload = json.loads(
        conn.execute("SELECT payload FROM game_metadata WHERE igdb_id = 52189").fetchone()["payload"]
    )
    assert payload["time_to_beat"] is None  # scrubbed, sentinel key kept
    assert payload["platforms"]  # rest of the payload untouched
    conn.close()


def test_game_metadata_keeps_existing_time_to_beat_when_a_refresh_has_none():
    """A stale-refresh run must not wipe a good cached TTB just because the
    batched endpoint omitted the game this time."""
    db = tempfile.mktemp(suffix=".db")
    conn = connect(f"sqlite:///{db}")
    init_db(conn)
    _seed_game(conn, "God of War", igdb_id=1942)
    conn.execute(
        "INSERT OR REPLACE INTO game_metadata(igdb_id, payload) VALUES (?, ?)",
        (
            1942,
            json.dumps(
                {
                    "id": 1942,
                    "platforms": [{"id": 167, "name": "PlayStation 5"}],
                    "total_rating": 90.0,
                    "time_to_beat": {"hastily": 25200, "normally": 72000, "completely": 180000},
                }
            ),
        ),
    )
    conn.execute("UPDATE game_metadata SET fetched_at = datetime('now', '-5 days')")
    conn.commit()
    conn.close()

    assets.game_metadata(
        _ctx(
            f"sqlite:///{db}",
            _StubIgdb(details={1942: {"id": 1942, "name": "God of War", "platforms": [], "total_rating": 91.0}}),
            config={"refresh_stale_days": 1},
        )
    )
    conn = connect(f"sqlite:///{db}")
    payload = json.loads(
        conn.execute("SELECT payload FROM game_metadata WHERE igdb_id = 1942").fetchone()["payload"]
    )
    assert payload["total_rating"] == 91.0  # refreshed
    assert payload["time_to_beat"]["normally"] == 72000  # preserved
    conn.close()
