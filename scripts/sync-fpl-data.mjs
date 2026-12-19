/**
 * FPL auto-sync — pulls gameweek data from the public "FPL Core Insights"
 * dataset (github.com/olbauday/FPL-Core-Insights) and writes it straight
 * into this league's Firestore:
 *   1. Player points & stats -> league/main/weeks/{week} (scores, playerStats)
 *      — exactly what "Import weekly points & stats" writes.
 *   2. Match results (home/away score) -> league/main's fixtures array
 *      — exactly what "Import match results" writes.
 * Everything for a run is written in a single atomic Firestore batch: it
 * either all commits or none of it does.
 *
 * Syncs mid-gameweek, not just once a gameweek is fully finished: any
 * gameweek whose squad-selection deadline has already passed is checked every
 * run. But a player's points/stats are only written once ALL of their team's
 * Premier League games that week are finished. The source lists every player
 * every week (0 minutes for teams yet to play, partial live numbers mid-
 * match), so writing them early would show unplayed players as "played, 0
 * points" and break "players yet to play". Players whose team hasn't
 * finished get nothing written, and any earlier partial/zero entry for them
 * is removed. Each run overwrites finished players with the source's latest
 * numbers, so late bonus-point changes are picked up automatically.
 *
 * Run by the GitHub workflow .github/workflows/sync-fpl-data.yml on a
 * schedule (and on-demand via "Run workflow" in the Actions tab) — matched
 * to the source's own twice-daily refresh. Needs no secrets: this project's
 * Firestore rules already allow open writes (the same public config already
 * embedded in index.html is used here), matching how the app itself saves
 * data from any visitor's browser.
 *
 * Matching a source player to one of your pool players (same logic as the
 * app's own import tools):
 *   1. External ID — if the player has an External ID set in Admin → Players
 *      and it matches the source's FPL player id, use that (unambiguous,
 *      works regardless of how club names are spelled).
 *   2. Name + club — match on name and club, ignoring case and accents
 *      (e.g. "Ünal" matches "Unal"), used as a fallback when no External ID
 *      is set.
 * Players that can't be matched either way are skipped and listed in this
 * run's log — nothing is guessed.
 *
 * Matching a source fixture to one of your existing fixtures: week + home
 * club + away club. The source uses its own short club names ("Spurs",
 * "Man Utd", "Nott'm Forest"), which usually don't match however your
 * fixtures spell them — so instead of relying on the source's names
 * directly, this script first figures out, for each source club, what YOUR
 * spelling of that club is: it looks at the players from that club it just
 * matched via External ID (reliable regardless of spelling) and uses their
 * `club` field as the real name. That mapping is then used to match
 * fixtures, so it stays correct automatically even if your spelling style
 * changes. Only Premier League fixtures are used (the source also includes
 * cup and European games). A fixture's score is only ever written if a
 * fixture with that week/home/away already exists in your fixtures list —
 * this never creates new fixtures, only fills in results for ones you've
 * already imported.
 *
 * Update SOURCE_SEASON below once a year when the new season's folder
 * appears in the source repo (e.g. "2027-2028").
 */

import { initializeApp } from "firebase/app";
import { getFirestore, doc, getDoc, collection, getDocs, writeBatch, deleteDoc, setDoc } from "firebase/firestore";
import { parse } from "csv-parse/sync";

const FIREBASE_CONFIG = {
  apiKey: "AIzaSyCZ7vU_cwoJq1rKM1RZK0fwviyaEmCwxyU",
  authDomain: "fantasy-football-auction-9a665.firebaseapp.com",
  projectId: "fantasy-football-auction-9a665",
  storageBucket: "fantasy-football-auction-9a665.firebasestorage.app",
  messagingSenderId: "377336547547",
  appId: "1:377336547547:web:fdfc886c321ea340a964fe",
};

const SOURCE_SEASON = "2026-2027";
const VAPID_PUBLIC_KEY = "BGldMkDZ-7am7S1qiz6q8D-Zbxxr2AzZevzun-9T00V7O9Y4Y9jpORWpSvvmsTNJlxN-zkqRQYAtF2fucrJB3po";
const STATS_GRACE_HOURS = 12; // see processed check in the weekly loop
const MIN_COMPLETE_MATCH_MINUTES = 1800; // both teams combined; a full match is ~1,980
const SOURCE_RAW_BASE = `https://raw.githubusercontent.com/olbauday/FPL-Core-Insights/main/data/${SOURCE_SEASON}`;

async function fetchCsv(path) {
  const url = `${SOURCE_RAW_BASE}/${path}`;
  const res = await fetch(url);
  if (!res.ok) throw new Error(`Fetch failed (${res.status}) for ${url}`);
  const text = await res.text();
  return parse(text, { columns: true, skip_empty_lines: true });
}

function norm(s) {
  return String(s || "")
    .trim()
    .toLowerCase()
    .normalize("NFD")
    .replace(/[̀-ͯ]/g, "");
}

function teamCodeToString(raw) {
  const n = Number(raw);
  return Number.isFinite(n) ? String(Math.trunc(n)) : null;
}

// Sends one payload to every saved phone; drops subscriptions the push service says are gone.
async function broadcast(db, message) {
  const priv = process.env.VAPID_PRIVATE_KEY;
  if (!priv) { console.log("Push: VAPID_PRIVATE_KEY not set — skipping notifications."); return; }
  const snap = await getDocs(collection(db, "league", "main", "pushSubs"));
  const subs = snap.docs.filter((d) => !d.id.startsWith("_") && d.data().sub);
  if (!subs.length) { console.log("Push: nobody has turned notifications on yet."); return; }
  const webpush = (await import("web-push")).default; // loaded lazily so a missing package can never break the data sync
  webpush.setVapidDetails("https://github.com/ciaranpdevine-art/FFAuction", VAPID_PUBLIC_KEY, priv);
  const payload = JSON.stringify(message);
  let sent = 0, removed = 0, failed = 0;
  await Promise.all(subs.map(async (d) => {
    const ua = String(d.data().ua || "").slice(0, 60);
    try {
      await webpush.sendNotification(JSON.parse(d.data().sub), payload, { TTL: 6 * 3600 });
      sent++;
      console.log(`Push: sent to ${d.id.slice(0, 8)} (${ua})`);
    } catch (e) {
      if (e && (e.statusCode === 404 || e.statusCode === 410)) { removed++; await deleteDoc(d.ref).catch(() => {}); console.log(`Push: removed expired ${d.id.slice(0, 8)} (${ua})`); }
      else { failed++; console.log(`Push: send failed for ${d.id.slice(0, 8)} (${e && (e.statusCode || e.message)})`); }
    }
  }));
  console.log(`Push: ${sent} sent, ${removed} expired subscription(s) removed, ${failed} failed.`);
}

// Messages the admin queued from the app (league/main/pushSubs/_out_*): send, then delete.
async function processOutbox(db) {
  if (!process.env.VAPID_PRIVATE_KEY) return;
  const snap = await getDocs(collection(db, "league", "main", "pushSubs"));
  const queued = snap.docs.filter((d) => d.id.startsWith("_out_")).sort((a, b) => a.id.localeCompare(b.id));
  for (const d of queued) {
    const { title, body } = d.data();
    if (title && body) {
      console.log(`Push: sending admin message "${title}"`);
      await broadcast(db, { title, body, tag: "admin-" + d.id });
    }
    await deleteDoc(d.ref).catch(() => {});
  }
  if (queued.length) console.log(`Push: ${queued.length} admin message(s) processed.`);
}

// Push notification to every phone that opted in via the app ("Turn on points
// notifications"). Needs the VAPID_PRIVATE_KEY secret; without it this is skipped.
// "New" is judged against a remembered list of already-announced finished matches
// (league/main/pushSubs/_state), NOT against what this particular run wrote — so a
// result saved earlier by the in-app "Sync from source now" button still gets announced.
async function notifyNewResults(db, finishedNow, announce) {
  const priv = process.env.VAPID_PRIVATE_KEY;
  if (!priv) { console.log("Push: VAPID_PRIVATE_KEY not set — skipping notifications."); return; }
  if (!finishedNow.length) return;
  const stateRef = doc(db, "league", "main", "pushSubs", "_state");
  const stateSnap = await getDoc(stateRef);
  const latestWeek = Math.max(...finishedNow.map((r) => r.week));
  // First ever run: treat earlier weeks as already announced, announce the current week.
  const seen = new Set(stateSnap.exists() ? (stateSnap.data().keys || []) : finishedNow.filter((r) => r.week < latestWeek).map((r) => r.key));
  const fresh = finishedNow.filter((r) => !seen.has(r.key));
  if (!fresh.length) { console.log("Push: no newly finished matches to announce."); return; }

  if (!announce) {
    console.log(`Push: ${fresh.length} newly finished match(es) — automatic announcement is switched off in the app, recording them silently.`);
  } else await broadcast(db, (() => {
    const week = Math.max(...fresh.map((r) => r.week));
    const labels = fresh.filter((r) => r.week === week).map((r) => r.label);
    const shown = labels.slice(0, 3).join(", ");
    const more = fresh.length > Math.min(3, labels.length) ? ` (+${fresh.length - Math.min(3, labels.length)} more)` : "";
    return { title: `⚽ Week ${week} points updated`, body: `${shown}${more}. Tap to see the table.`, tag: "points-updated" };
  })());
  finishedNow.forEach((r) => seen.add(r.key));
  await setDoc(stateRef, { keys: [...seen], updated: Date.now() });
}

async function main() {
  if (process.env.TEST_PUSH === "true") {
    const app0 = initializeApp(FIREBASE_CONFIG);
    await broadcast(getFirestore(app0), { title: "🔔 Test notification", body: "If you can see this, points notifications work on this phone.", tag: "points-test" });
    process.exit(0);
  }
  try {
    await processOutbox(getFirestore(initializeApp(FIREBASE_CONFIG, "outbox")));
  } catch (e) { console.log(`Push: outbox step failed (${e.message})`); }
  console.log(`Season folder: ${SOURCE_SEASON}`);

  const summaries = await fetchCsv("gameweek_summaries.csv");
  const nowEpoch = Math.floor(Date.now() / 1000);
  // Any gameweek whose deadline has passed has started (or finished) — sync
  // it regardless of whether the source has marked the whole round
  // "finished" yet, so in-progress gameweeks get live partial updates.
  const startedWeeks = summaries
    .filter((row) => {
      const id = Number(row.id);
      const deadline = Number(row.deadline_time_epoch);
      return Number.isFinite(id) && id > 0 && Number.isFinite(deadline) && deadline <= nowEpoch;
    })
    .map((row) => Number(row.id))
    .sort((a, b) => a - b);
  const finishedFlagById = {};
  summaries.forEach((row) => { finishedFlagById[Number(row.id)] = norm(row.finished) === "true"; });
  if (!startedWeeks.length) {
    console.log("Nothing to sync yet this season.");
    return;
  }

  const sourcePlayers = await fetchCsv("players.csv");
  const sourceTeams = await fetchCsv("teams.csv");
  const clubNameByTeamCode = {};
  sourceTeams.forEach((t) => { clubNameByTeamCode[t.code] = t.name; });
  const sourcePlayerById = {};
  sourcePlayers.forEach((p) => {
    sourcePlayerById[p.player_id] = {
      webName: p.web_name,
      fullName: `${p.first_name} ${p.second_name}`.trim(),
      club: clubNameByTeamCode[p.team_code] || "",
      teamCode: teamCodeToString(p.team_code),
    };
  });

  const app = initializeApp(FIREBASE_CONFIG);
  const db = getFirestore(app);
  const mainRef = doc(db, "league", "main");
  const mainSnap = await getDoc(mainRef);
  if (!mainSnap.exists()) throw new Error("league/main document doesn't exist — nothing to sync against.");
  const mainData = mainSnap.data();
  const players = mainData.players || [];
  const fixtures = [...(mainData.fixtures || [])];
  console.log(`Player pool: ${players.length} players. Fixtures on file: ${fixtures.length}.`);

  const byExternalId = {};
  players.forEach((p) => { if (p.externalId) byExternalId[String(p.externalId)] = p; });
  const byNameClub = {};
  players.forEach((p) => { byNameClub[`${norm(p.name)}|${norm(p.club)}`] = p; });

  function matchPlayer(fplId) {
    const byId = byExternalId[String(fplId)];
    if (byId) return { player: byId, matchedBy: "id" };
    const info = sourcePlayerById[fplId];
    if (!info) return { player: null };
    const key = `${norm(info.webName)}|${norm(info.club)}`;
    if (byNameClub[key]) return { player: byNameClub[key], matchedBy: "name" };
    const fullKey = `${norm(info.fullName)}|${norm(info.club)}`;
    if (byNameClub[fullKey]) return { player: byNameClub[fullKey], matchedBy: "name" };
    return { player: null };
  }

  // Figure out, for each of the source's own club names, what your fixtures
  // actually call that club — derived from players we just matched via
  // External ID (reliable no matter how club names are spelled), not from
  // the source's own naming. Majority vote per source club in case of a
  // stray mismatch.
  const clubNameVotes = {};
  sourcePlayers.forEach((p) => {
    const { player, matchedBy } = matchPlayer(p.player_id);
    if (!player || matchedBy !== "id") return;
    const sourceClub = clubNameByTeamCode[p.team_code] || "";
    if (!sourceClub) return;
    clubNameVotes[sourceClub] = clubNameVotes[sourceClub] || {};
    clubNameVotes[sourceClub][player.club] = (clubNameVotes[sourceClub][player.club] || 0) + 1;
  });
  const resolvedClubName = {};
  Object.entries(clubNameVotes).forEach(([sourceClub, counts]) => {
    let best = null, bestCount = 0;
    Object.entries(counts).forEach(([appClub, c]) => { if (c > bestCount) { best = appClub; bestCount = c; } });
    resolvedClubName[sourceClub] = best || sourceClub;
  });
  const renamed = Object.entries(resolvedClubName).filter(([src, app]) => norm(src) !== norm(app));
  if (renamed.length) {
    console.log("Resolved club-name spelling from matched players:");
    renamed.forEach(([src, app]) => console.log(`  - "${src}" (source) → "${app}" (yours)`));
  }

  // Save each club's FPL team code (keyed by YOUR spelling of the club) so the app can show club crests.
  const clubTeamCodes = { ...(mainData.clubTeamCodes || {}) };
  sourceTeams.forEach((t) => {
    const mine = resolvedClubName[t.name];
    const code = teamCodeToString(t.code);
    if (mine && code) clubTeamCodes[mine] = code;
  });
  const clubCodesChangedOnly = JSON.stringify(clubTeamCodes) !== JSON.stringify(mainData.clubTeamCodes || {});
  if (clubCodesChangedOnly) console.log(`Club crests: saved team codes for ${Object.keys(clubTeamCodes).length} club(s).`);

  // Baseline club difficulty from the source's strength ratings.
  // Rank the clubs by Elo and split them into five equal bands: strongest = 5 (hardest to face),
  // weakest = 1. Elo moves after every result, so this follows form with no manual upkeep. A rating
  // set by hand in Admin still wins over this (the app checks the manual one first).
  // Baseline only: the FPL's own overall strength ratings (average of home and away). The dataset's Elo
  // column is empty, and these don't move with form, so the app overrides this with a rating worked out
  // from actual results once a club has played enough games (see getClubDifficulty in the app).
  const eloRows = sourceTeams
    .map((t) => ({ club: resolvedClubName[t.name], elo: (Number(t.strength_overall_home) + Number(t.strength_overall_away)) / 2 }))
    .filter((x) => x.club && Number.isFinite(x.elo) && x.elo > 0)
    .sort((a, b) => b.elo - a.elo);
  const clubElo = {}, clubDifficultyAuto = {};
  eloRows.forEach((x, i) => {
    clubElo[x.club] = Math.round(x.elo);
    clubDifficultyAuto[x.club] = 5 - Math.min(4, Math.floor((i * 5) / eloRows.length));
  });
  if (eloRows.length >= 10) {
    console.log("Club difficulty baseline (FPL strength ratings; the app replaces it with a form-based rating):");
    eloRows.forEach((x) => console.log(`  ${clubDifficultyAuto[x.club]}  ${x.club}  (strength ${x.elo})`));
  } else {
    console.log(`Club difficulty: only ${eloRows.length} club(s) had a usable strength rating — leaving the automatic ratings unchanged.`);
  }
  const haveElo = eloRows.length >= 10;
  const difficultyChanged = haveElo && (JSON.stringify(clubDifficultyAuto) !== JSON.stringify(mainData.clubDifficultyAuto || {}) || JSON.stringify(clubElo) !== JSON.stringify(mainData.clubElo || {}));
  const clubCodesChanged = clubCodesChangedOnly || difficultyChanged;

  // Fill in any missing player photo codes (the number the player photos are
  // keyed on) straight from the source, using the External ID match. Only
  // fills blanks — never overwrites a code you've set yourself — so players
  // who transfer mid-season or were missed by the photo-code import get their
  // photo automatically.
  const updatedPlayers = players.map((p) => ({ ...p }));
  const updatedPlayerById = {};
  updatedPlayers.forEach((p) => { updatedPlayerById[p.id] = p; });
  let photoCodesFilled = 0;
  const photoCodeSample = [];
  sourcePlayers.forEach((sp) => {
    const code = String(sp.player_code || "").trim();
    if (!code) return;
    const { player, matchedBy } = matchPlayer(sp.player_id);
    if (!player || matchedBy !== "id") return;
    const target = updatedPlayerById[player.id];
    if (target && !String(target.playerCode || "").trim()) {
      target.playerCode = code;
      photoCodesFilled++;
      if (photoCodeSample.length < 20) photoCodeSample.push(`${target.name} (${target.club}) -> ${code}`);
    }
  });
  if (photoCodesFilled) {
    console.log(`Photo codes filled in for ${photoCodesFilled} player(s):`);
    photoCodeSample.forEach((line) => console.log(`  - ${line}`));
  }

  // Injury / availability, from the source's playerstats.csv (one row per player per gameweek — the latest
  // gameweek holds the current status). Only players who aren't fully fit are stored, so the data stays small.
  let availabilityChanged = 0;
  let yellowCol = false, maxYellow = 0, yellowCount = 0;
  try {
    const ps = await fetchCsv("playerstats.csv");
    const latestGw = ps.reduce((m, r) => Math.max(m, Number(r.gw) || 0), 0);
    const tally = {};
    ps.filter((r) => Number(r.gw) === latestGw).forEach((r) => {
      const { player } = matchPlayer(r.id);
      const target = player ? updatedPlayerById[player.id] : null;
      if (!target) return;
      const status = String(r.status || "a").trim() || "a";
      const chanceRaw = r.chance_of_playing_next_round === "" || r.chance_of_playing_next_round === undefined ? null : Number(r.chance_of_playing_next_round);
      const chance = Number.isFinite(chanceRaw) ? chanceRaw : null;
      const news = String(r.news || "").trim();
      const notFit = status !== "a" || (chance !== null && chance < 100);
      const next = notFit ? { status, chance, news } : undefined;
      if (JSON.stringify(next) !== JSON.stringify(target.availability)) {
        if (next) target.availability = next; else delete target.availability;
        availabilityChanged++;
      }
      if (next) tally[status] = (tally[status] || 0) + 1;
      // Season yellow-card total, kept only for players on 4+ so the data stays small (drives the ban warning).
      if (r.yellow_cards !== undefined && r.yellow_cards !== "") {
        yellowCol = true;
        const yc = Number(r.yellow_cards) || 0;
        if (yc > maxYellow) maxYellow = yc;
        if (yc >= 4) yellowCount++;
        const prevY = target.yellows;
        if (yc >= 4) { if (prevY !== yc) { target.yellows = yc; availabilityChanged++; } }
        else if (prevY !== undefined) { delete target.yellows; availabilityChanged++; }
      }
    });
    console.log(`Yellow cards: column ${yellowCol ? "found" : "MISSING"}; ${yellowCount} of your players on 4+; highest ${maxYellow}.`);
    console.log(`Availability (GW${latestGw}): ${JSON.stringify(tally)} of your players flagged; ${availabilityChanged} changed.`);
  } catch (e) { console.log(`Availability: skipped (${e.message}).`); }

  const fixtureIndex = {};
  fixtures.forEach((f, i) => { fixtureIndex[`${f.week}|${norm(f.homeClub)}|${norm(f.awayClub)}`] = i; });

  const weeksColRef = collection(db, "league", "main", "weeks");
  const existingWeeksSnap = await getDocs(weeksColRef);
  const existingWeeks = {};
  existingWeeksSnap.forEach((d) => { existingWeeks[d.id] = d.data(); });

  // The script runs often, so only re-check the latest few gameweeks (where
  // results are still arriving and bonus points can still shift) plus any
  // started week that has no data yet. Older, settled weeks are left alone.
  const latestStarted = startedWeeks[startedWeeks.length - 1];
  const weeksToSync = startedWeeks.filter((w) => w >= latestStarted - 2 || !existingWeeks[String(w)]);
  console.log(
    `Gameweeks to check: ${weeksToSync.join(", ")} ` +
      `(${weeksToSync.filter((w) => finishedFlagById[w]).length} fully finished, ` +
      `${weeksToSync.filter((w) => !finishedFlagById[w]).length} in progress)`
  );

  const batch = writeBatch(db);
  let weeksWritten = 0;
  let totalMatched = 0, totalUnmatched = 0;
  const unmatchedPlayersSample = [];
  let fixturesUpdated = 0, fixturesUnmatched = 0;
  const finishedNow = []; // every finished PL match that maps to one of your fixtures: {week, key, label}
  const unmatchedFixturesSample = [];

  for (const week of weeksToSync) {
    // Match results first: they tell us which teams' games are actually over.
    let matchRows = null;
    try {
      matchRows = await fetchCsv(`By Gameweek/GW${week}/matches.csv`);
    } catch (e) {
      console.log(`Week ${week}: couldn't fetch match results (${e.message}), skipping this week entirely.`);
      continue;
    }

    let statRows;
    try {
      statRows = await fetchCsv(`By Gameweek/GW${week}/player_gameweek_stats.csv`);
    } catch (e) {
      console.log(`Week ${week}: couldn't fetch player stats (${e.message}), skipping stats for this week.`);
      statRows = [];
    }
    // Total minutes played by each team's players so far this week, used to
    // tell a finished match whose stats are complete from one whose stats are
    // still frozen part-way (a full match is ~1,980 minutes across both sides).
    const minutesByTeam = {};
    statRows.forEach((row) => {
      const info = sourcePlayerById[row.id];
      if (info && info.teamCode) minutesByTeam[info.teamCode] = (minutesByTeam[info.teamCode] || 0) + (Number(row.minutes) || 0);
    });

    // A team's players only get points/stats written once ALL of that team's
    // Premier League games this week are finished AND the source has finished
    // processing the player stats for them (player_stats_processed). The
    // source lists every player each week (0 minutes for teams yet to play,
    // partial live numbers mid-match), and for a few hours after full time a
    // match can be flagged finished while its player stats are still frozen
    // part-way (e.g. at 69 minutes, bonus points missing) — writing then gives
    // wrong points. Teams not ready get nothing written; if their games are
    // still to be played any earlier partial/zero entry is removed, and if
    // they've finished but aren't processed yet the existing entry is left
    // alone and corrected on the next run.
    const isTrue = (v) => norm(v) === "true";
    const teamMatchStatus = {}; // team code -> { total, finished, processed }
    matchRows
      .filter((r) => norm(r.tournament) === "prem")
      .forEach((r) => {
        const done = isTrue(r.finished);
        // The source sometimes leaves player_stats_processed false for a day or
        // more even though the stats are complete, so don't wait on it forever:
        // once a finished match is a long way past kick-off, trust the stats.
        // (Later runs overwrite with the latest numbers anyway.)
        const kickoffMs = Date.parse(String(r.kickoff_time || "") + "Z");
        const longSinceKickoff = Number.isFinite(kickoffMs) && Date.now() - kickoffMs > STATS_GRACE_HOURS * 3600 * 1000;
        const matchMinutes = (minutesByTeam[teamCodeToString(r.home_team)] || 0) + (minutesByTeam[teamCodeToString(r.away_team)] || 0);
        const looksComplete = matchMinutes >= MIN_COMPLETE_MATCH_MINUTES;
        const processed = isTrue(r.player_stats_processed) || (done && (looksComplete || longSinceKickoff));
        [teamCodeToString(r.home_team), teamCodeToString(r.away_team)].forEach((code) => {
          if (!code) return;
          teamMatchStatus[code] = teamMatchStatus[code] || { total: 0, finished: 0, processed: 0 };
          teamMatchStatus[code].total++;
          if (done) teamMatchStatus[code].finished++;
          if (done && processed) teamMatchStatus[code].processed++;
        });
      });
    const teamReady = (code) => {
      const st = teamMatchStatus[code];
      return !!st && st.total > 0 && st.processed === st.total;
    };
    const teamAwaitingProcessing = (code) => {
      const st = teamMatchStatus[code];
      return !!st && st.total > 0 && st.finished === st.total && st.processed < st.total;
    };

    if (statRows.length) {
      const existing = existingWeeks[String(week)] || { scores: {}, playerStats: {} };
      const scores = { ...(existing.scores || {}) };
      const playerStats = { ...(existing.playerStats || {}) };
      let matched = 0, unmatched = 0, notFinished = 0, cleared = 0, awaitingProcessing = 0;

      statRows.forEach((row) => {
        const info = sourcePlayerById[row.id];
        const ready = info ? teamReady(info.teamCode) : false;
        const { player } = matchPlayer(row.id);
        if (!ready) {
          // Not ready: write nothing. If their game still hasn't been played,
          // remove any earlier partial/zero entry so they show as yet to play;
          // if it's finished but the source hasn't processed the player stats
          // yet, leave what's there to be corrected next run.
          if (player) {
            notFinished++;
            if (info && teamAwaitingProcessing(info.teamCode)) {
              awaitingProcessing++;
            } else if (scores[player.id] !== undefined || playerStats[player.id] !== undefined) {
              delete scores[player.id];
              delete playerStats[player.id];
              cleared++;
            }
          }
          return;
        }
        if (!player) {
          unmatched++;
          if (unmatchedPlayersSample.length < 25) {
            unmatchedPlayersSample.push(`Week ${week}: ${info ? `${info.webName} (${info.club})` : `FPL id ${row.id}`}`);
          }
          return;
        }
        matched++;
        scores[player.id] = Number(row.total_points) || 0;
        playerStats[player.id] = {
          minutes: Number(row.minutes) || 0,
          goals: Number(row.goals_scored) || 0,
          assists: Number(row.assists) || 0,
          cleanSheets: Number(row.clean_sheets) || 0,
          yellowCards: Number(row.yellow_cards) || 0,
          redCards: Number(row.red_cards) || 0,
          saves: Number(row.saves) || 0,
          goalsConceded: Number(row.goals_conceded) || 0,
          defcon: Number(row.defensive_contribution) || 0,
          bonusPoints: Number(row.bonus) || 0,
        };
      });

      const stable = (o) => JSON.stringify(o, (k, v) => (v && typeof v === "object" && !Array.isArray(v) ? Object.fromEntries(Object.entries(v).sort(([a], [b]) => a.localeCompare(b))) : v));
      const unchanged = existingWeeks[String(week)] && stable({ scores, playerStats }) === stable({ scores: existing.scores || {}, playerStats: existing.playerStats || {} });
      if (!unchanged) {
        batch.set(doc(db, "league", "main", "weeks", String(week)), { scores, playerStats });
        weeksWritten++;
      }
      totalMatched += matched;
      totalUnmatched += unmatched;
      const tag = finishedFlagById[week] ? "" : " (in progress)";
      console.log(`Week ${week}${tag}: stats — ${matched} written, ${unmatched} unmatched, ${notFinished} of your players not ready (${awaitingProcessing} finished but awaiting the source's final stats, ${cleared} stale entries cleared).`);
    } else {
      console.log(`Week ${week}: no stat rows yet (hasn't kicked off in the source), skipping stats for this week.`);
    }

    const premMatches = matchRows.filter((r) => norm(r.tournament) === "prem" && norm(r.finished) === "true");
    let weekFixturesUpdated = 0, weekFixturesUnmatched = 0;
    premMatches.forEach((r) => {
      const rawHome = clubNameByTeamCode[teamCodeToString(r.home_team)];
      const rawAway = clubNameByTeamCode[teamCodeToString(r.away_team)];
      const homeClub = resolvedClubName[rawHome] || rawHome;
      const awayClub = resolvedClubName[rawAway] || rawAway;
      if (!homeClub || !awayClub || r.home_score === "" || r.away_score === "") return;
      const key = `${week}|${norm(homeClub)}|${norm(awayClub)}`;
      const idx = fixtureIndex[key];
      if (idx === undefined) {
        weekFixturesUnmatched++;
        if (unmatchedFixturesSample.length < 15) unmatchedFixturesSample.push(`Week ${week}: ${homeClub} vs ${awayClub}`);
        return;
      }
      const homeScore = Math.round(Number(r.home_score));
      const awayScore = Math.round(Number(r.away_score));
      finishedNow.push({ week, key, label: `${homeClub} ${homeScore}-${awayScore} ${awayClub}` });
      if (fixtures[idx].homeScore !== homeScore || fixtures[idx].awayScore !== awayScore) {
        fixtures[idx] = { ...fixtures[idx], homeScore, awayScore };
        weekFixturesUpdated++;
      }
    });
    fixturesUpdated += weekFixturesUpdated;
    fixturesUnmatched += weekFixturesUnmatched;
    if (premMatches.length) {
      const tag = finishedFlagById[week] ? "" : " (in progress)";
      console.log(`Week ${week}${tag}: results — ${weekFixturesUpdated} updated, ${weekFixturesUnmatched} unmatched (of ${premMatches.length} finished PL matches so far).`);
    }
  }

  if (fixturesUpdated > 0 || photoCodesFilled > 0 || clubCodesChanged || availabilityChanged > 0) {
    batch.set(mainRef, { ...mainData, players: updatedPlayers, fixtures, clubTeamCodes, ...(haveElo ? { clubElo, clubDifficultyAuto } : {}) });
  }

  const nothingToWrite = weeksWritten === 0 && fixturesUpdated === 0 && photoCodesFilled === 0 && !clubCodesChanged && availabilityChanged === 0;
  if (!nothingToWrite) await batch.commit();
  try { await notifyNewResults(db, finishedNow, mainData.autoPointsNotify === true); }
  catch (e) { console.log(`Push: notification step failed (${e.message}) — data sync itself succeeded.`); }
  if (nothingToWrite) {
    console.log("Nothing new to write.");
    return;
  }
  console.log(`\nDone — wrote ${weeksWritten} week document(s), updated ${fixturesUpdated} fixture result(s), filled ${photoCodesFilled} photo code(s).`);
  console.log(`Player stats: ${totalMatched} matched total, ${totalUnmatched} unmatched total.`);
  if (unmatchedPlayersSample.length) {
    console.log("\nSample of unmatched players (add their External ID in Admin → Players to fix):");
    unmatchedPlayersSample.forEach((line) => console.log(`  - ${line}`));
  }
  if (unmatchedFixturesSample.length) {
    console.log(`\n${fixturesUnmatched} fixture result(s) couldn't be matched to an existing fixture. Sample:`);
    unmatchedFixturesSample.forEach((line) => console.log(`  - ${line}`));
    console.log("If these look like real mismatches (not just games not in your fixture list), check that fixture's homeClub/awayClub spelling in your app, or that the fixture exists at all for that week.");
  }
}

main().catch((e) => {
  console.error("Sync failed:", e);
  process.exit(1);
});
