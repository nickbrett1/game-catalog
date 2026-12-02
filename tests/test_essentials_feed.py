"""essentials_feed tests: parse the Fandom monthly-list wikitext and merge new
lineup rows into essentials_lineup idempotently (ongoing upkeep for new months).
"""

from __future__ import annotations

import datetime as dt
import tempfile

from mailroom.db import connect, init_db
from mailroom.verticals.game_catalog.essentials import enrich_psplus_claim_dates
from mailroom.verticals.game_catalog.essentials_feed import (
    blog_month_year,
    lineup_title_signature,
    merge_new_lineup_rows,
    parse_blog_post_headings,
    parse_yearly_wikitext,
)

FIXTURE = """
<onlyinclude>
{| class="wikitable sortable"
! rowspan="2"|Game
! Platform(s)
! Date added
! Date removed
|-
! [[PlayStation 5|PS5]]
! [[PlayStation 4|PS4]]
|-
| 900
| 1
|''[[Fake Game One]]''
| {{yes|PS5}} || {{yes|PS4}} || {{no|}}
| rowspan="3" |{{dts|2026-11-3}}
| rowspan="3" |{{dts|2026-12-1}}
|-
| 901
| 2
|''[[Fake Game Two]]''
| {{no|}} || {{yes|PS4}} || {{no|}}
|-
| 902
| 3
|''[[Fake Game Three]]''
| {{yes|PS5}} || {{no|}} || {{no|}}
| rowspan="2" |January 6, 2027
| rowspan="2" |February 2, 2027
|-
| 903
| 4
|''[[Fake Game Four]]''
| {{yes|PS5}} || {{yes|PS4}} || {{no|}}
|}
"""


def test_parse_yearly_wikitext():
    rows = parse_yearly_wikitext(FIXTURE)
    assert [r["title"] for r in rows] == [
        "Fake Game One", "Fake Game Two", "Fake Game Three", "Fake Game Four",
    ]
    one, two, three, four = rows
    assert one["added"] == "2026-11-03" and one["removed"] == "2026-12-01"
    assert one["ps4"] and one["ps5"]
    # date carried across the rowspan'd month group
    assert two["added"] == "2026-11-03"
    assert two["ps4"] and not two["ps5"]
    # plain-text (current-year) date form
    assert three["added"] == "2027-01-06"
    assert four["added"] == "2027-01-06"


def test_parse_ignores_citation_dates():
    """The reference block on a month's first row carries the blog date and
    'Retrieved on <date>' — neither is the row's available_from/available_to.
    Regression: the September 2026 page (Wobbly Life / MLB The Show 26) is
    exactly this shape."""
    fixture = """
{| class="wikitable"
! Game
! Platform(s)
! Date added
! Date removed
|-
| 898
| 27
|''[[Sniper Elite: Resistance]]''
| {{yes|PS5}} || {{yes|PS4}} || {{no|}}
| colspan="1" rowspan="4" |September 1, 2026
| colspan="1" rowspan="4" | -
| rowspan="4" |<ref>[https://blog.playstation.com/2026/08/26/ps-plus-september/ PlayStation Plus Monthly Games for September] (September 1, 2026). Retrieved on September 8, 2026.</ref>
|-
| 900
| 29
|''[[Wobbly Life]]''
| {{yes|PS5}} || {{yes|PS4}} || {{no|}}
|}
"""
    rows = parse_yearly_wikitext(fixture)
    assert [r["title"] for r in rows] == ["Sniper Elite: Resistance", "Wobbly Life"]
    sniper, wobbly = rows
    assert sniper["added"] == "2026-09-01"
    assert sniper["removed"] is None  # '-' cell + stripped <ref>, not the blog/retrieved dates
    assert wobbly["added"] == "2026-09-01"  # carried across the rowspan'd month group
    assert wobbly["removed"] is None


def test_merge_new_lineup_rows_idempotent_and_platform_split():
    conn = connect(f"sqlite:///{tempfile.mkdtemp()}/feed.db")
    init_db(conn)
    rows = parse_yearly_wikitext(FIXTURE)

    added = merge_new_lineup_rows(conn, rows)
    # Fake One -> 2 rows (PS5+PS4), Fake Two -> 1 (PS4), Three -> 1 (PS5),
    # Four -> 2 (PS5+PS4) = 6 rows.
    assert added == 6
    n = conn.execute("SELECT COUNT(*) AS n FROM essentials_lineup").fetchone()["n"]
    assert n == 6

    # The multi-platform games produced one row per offered platform.
    assert conn.execute(
        "SELECT COUNT(*) AS n FROM essentials_lineup WHERE normalized_title = 'fake game one'"
    ).fetchone()["n"] == 2

    # Re-merge is a no-op.
    assert merge_new_lineup_rows(conn, rows) == 0
    conn.close()


BLOG_POST = """
<article>
<h2 class="wp-block-heading"><strong>Tony Hawk&rsquo;s Pro Skater 3+4 &#8211; Cross-Gen Edition | PS5, PS4&nbsp;</strong></h2>
<p>Shred.</p>
<h2 class="wp-block-heading"><strong>Dragon Ball Xenoverse 2 | PS5, PS4</strong></h2>
<h2 class="wp-block-heading"><strong>Amnesia: The Bunker | PS4</strong></h2>
<h2>How to claim</h2>
</article>
"""


def test_parse_blog_post_headings_strips_edition_suffix():
    games = parse_blog_post_headings(BLOG_POST)
    assert [g["title"] for g in games] == [
        "Tony Hawk\u2019s Pro Skater 3+4",
        "Dragon Ball Xenoverse 2",
        "Amnesia: The Bunker",
    ]
    assert games[0]["ps4"] and games[0]["ps5"]
    assert games[2]["ps4"] and not games[2]["ps5"]
    # A non-game heading (no "| PS5/PS4") is ignored.
    assert len(games) == 3


def test_blog_month_year_handles_prior_month_announcement():
    # Announced 2026-11-25 for December 2026.
    assert blog_month_year(
        "PlayStation Plus Monthly Games for December: Tony Hawk's Pro Skater 3+4",
        dt.datetime(2026, 11, 25, tzinfo=dt.UTC),
    ) == (2026, 12)
    # Announced 2026-12-23 for January of the next year.
    assert blog_month_year(
        "PlayStation Plus Monthly Games for January: Something",
        dt.datetime(2026, 12, 23, tzinfo=dt.UTC),
    ) == (2027, 1)
    # An explicit year wins.
    assert blog_month_year(
        "PlayStation Plus Monthly Games for January 2028: Something",
        dt.datetime(2027, 12, 20, tzinfo=dt.UTC),
    ) == (2028, 1)


def test_lineup_title_signature_matches_owned_titles():
    # The store's owned normalized_title is the base game; Sony's post adds an
    # edition suffix and curly apostrophes.
    assert (
        lineup_title_signature("Tony Hawk\u2019s Pro Skater 3+4 \u2013 Cross-Gen Edition")
        == "tony hawk's pro skater 3 + 4"
    )
    assert lineup_title_signature("DRAGON BALL XENOVERSE 2") == "dragon ball xenoverse 2"
    assert lineup_title_signature("Amnesia: The Bunker") == "amnesia: the bunker"


def test_blog_fallback_rows_date_a_claim_the_fandom_list_missed():
    """Regression: the Fandom list lagged December 2026, so the three claims
    stayed undated and pshelf buried them. The blog rows must date them."""
    conn = connect(f"sqlite:///{tempfile.mkdtemp()}/blog.db")
    init_db(conn)
    conn.executemany(
        """INSERT INTO owned_games
           (title, normalized_title, platform, format, ownership_class, is_owned)
           VALUES (?, ?, 'playstation 4', 'digital', 'psplus_claimed', 1)""",
        [
            ("Tony Hawk's\u2122 Pro Skater\u2122 3 + 4", "tony hawk's pro skater 3 + 4"),
            ("DRAGON BALL XENOVERSE 2", "dragon ball xenoverse 2"),
            ("Amnesia: The Bunker", "amnesia: the bunker"),
        ],
    )
    conn.commit()

    records = []
    for game in parse_blog_post_headings(BLOG_POST):
        records.append(
            {
                **game,
                "added": "2026-12-01",
                "removed": None,
                "month": "2026-12",
                "normalized_title": lineup_title_signature(game["title"]),
                "source": "playstation-blog",
            }
        )
    assert merge_new_lineup_rows(conn, records) == 5  # 2 + 2 + 1 platform rows

    report = enrich_psplus_claim_dates(conn)
    assert report["dated"] == 3
    dates = [
        r["acquisition_date"]
        for r in conn.execute(
            "SELECT acquisition_date FROM owned_games ORDER BY id"
        )
    ]
    assert dates == ["2026-12-01", "2026-12-01", "2026-12-01"]
    # The row learnt where it came from.
    assert conn.execute(
        "SELECT source FROM essentials_lineup LIMIT 1"
    ).fetchone()["source"] == "playstation-blog"
    conn.close()
