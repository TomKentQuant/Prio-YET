"""Single-server Discord bot for public YouTube uploads and live starts."""

import asyncio
import io
import hashlib
import hmac
import logging
import os
import re
import sqlite3
import time
from datetime import datetime
from zoneinfo import ZoneInfo
from pathlib import Path
from urllib.parse import unquote, urlsplit

import aiohttp
from aiohttp import web
from defusedxml import ElementTree
import discord
import redis.asyncio as redis
from discord import app_commands

LOG = logging.getLogger("youtube-alerts")
FEED = "https://www.youtube.com/xml/feeds/videos.xml"
HUB = "https://pubsubhubbub.appspot.com/subscribe"
CHANNEL = re.compile(r"UC[A-Za-z0-9_-]{22}")
VIDEO = re.compile(r"[A-Za-z0-9_-]{11}")
NS = {"atom": "http://www.w3.org/2005/Atom", "yt": "http://www.youtube.com/xml/schemas/2015"}
DAY = 86400
COMMAND_GROUP = os.environ.get("COMMAND_GROUP", "youtube")
MAX_CHANNELS = int(os.environ.get("MAX_CHANNELS", "100"))
if not re.fullmatch(r"[a-z0-9_-]{1,32}", COMMAND_GROUP) or not 1 <= MAX_CHANNELS <= 150:
    raise ValueError("Invalid COMMAND_GROUP or MAX_CHANNELS")
FEED_INTERVAL = 10
API_DAILY_BUDGET = 9500
KEYWORDS = re.compile(r"(?<!\w)(pump\.fun|pump|coin|meme|dog|cat|named|zoo)(?!\w)", re.IGNORECASE)


def highlighted_title(title):
    parts = []
    end = 0
    matches = []
    for match in KEYWORDS.finditer(title):
        parts.append(discord.utils.escape_markdown(title[end:match.start()]))
        parts.append("**" + discord.utils.escape_markdown(match.group()) + "**")
        if match.group().lower() not in matches:
            matches.append(match.group().lower())
        end = match.end()
    parts.append(discord.utils.escape_markdown(title[end:]))
    return "".join(parts), matches



def make_alert(row):
    video_id = row["video"]
    label = {"upload": "🎬 VIDEO", "short": "📱 SHORT", "live": "🔴 LIVE"}[row["kind"]]
    path = f"shorts/{video_id}" if row["kind"] == "short" else f"watch?v={video_id}"
    title = row["title"][:256]
    highlighted, keywords = highlighted_title(title)
    embed = discord.Embed(
        title=title, url=f"https://www.youtube.com/{path}", colour=0x747F8D,
        timestamp=datetime.fromtimestamp(row["event_time"], tz=ZoneInfo("UTC")),
    )
    embed.set_author(name=f"{label} · {row['name']}"[:256])
    embed.set_image(url=f"https://i.ytimg.com/vi/{video_id}/hqdefault.jpg")
    if keywords:
        embed.description = highlighted
        embed.colour = discord.Colour.gold()
    if time.time() - row["event_time"] > 120:
        embed.set_footer(text="Delayed alert · original YouTube event time")
    return embed


def timestamp(value):
    return datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp() if value else 0


def channel_filter(value):
    value = value.strip()
    if value.lower().startswith(("youtube.com/", "www.youtube.com/", "m.youtube.com/")):
        value = "https://" + value
    if "://" in value:
        url = urlsplit(value)
        if url.scheme not in ("http", "https") or url.hostname not in (
            "youtube.com", "www.youtube.com", "m.youtube.com"
        ):
            raise ValueError("Use a YouTube channel link, @handle, or channel ID.")
        parts = unquote(url.path).strip("/").split("/")
        if len(parts) > 1 and parts[0] == "user":
            return {"forUsername": parts[1]}
        value = parts[1] if len(parts) > 1 and parts[0] == "channel" else parts[0]
    if CHANNEL.fullmatch(value):
        return {"id": value}
    if value.startswith("@") and 1 < len(value) <= 101 and not any(
        character.isspace() or character in "/?#" for character in value
    ):
        return {"forHandle": value}
    raise ValueError("Use a YouTube channel link, @handle, or channel ID.")


def parse_remove_channels(value):
    entries = [entry for entry in re.split(r"[\s,]+", value.strip()) if entry]
    if not entries or len(entries) > 300:
        raise ValueError("Paste 1 to 150 channel IDs or /channel/ URLs, separated by spaces, commas or newlines.")
    ids = []
    for entry in entries:
        try:
            parsed = channel_filter(entry)
        except ValueError:
            raise ValueError("Invalid channel input: " + entry[:100]) from None
        if "id" not in parsed:
            raise ValueError("Use channel IDs or /channel/ URLs, not @handles or names. Copy IDs from this bot's list.")
        ids.append(parsed["id"])
    unique = list(dict.fromkeys(ids))
    if len(unique) > 150:
        raise ValueError("Remove at most 150 distinct channels per batch.")
    return unique, len(ids) - len(unique)


class Monitor:
    def __init__(self, database, session, api_key, public_url, secret):
        Path(database).parent.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(database)
        self.db.row_factory = sqlite3.Row
        self.db.executescript("""
            PRAGMA journal_mode = WAL;
            PRAGMA foreign_keys = ON;
            CREATE TABLE IF NOT EXISTS channels (
                id TEXT PRIMARY KEY, name TEXT, added REAL, next_feed REAL DEFAULT 0,
                feed_ok REAL DEFAULT 0, lease REAL DEFAULT 0, next_sub REAL DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS videos (
                id TEXT PRIMARY KEY, channel TEXT REFERENCES channels(id) ON DELETE CASCADE,
                found REAL, due REAL, expires REAL, source TEXT, short INTEGER DEFAULT 0
            );
            CREATE INDEX IF NOT EXISTS video_due ON videos(due);
            CREATE TABLE IF NOT EXISTS outbox (
                id INTEGER PRIMARY KEY, video TEXT REFERENCES videos(id) ON DELETE CASCADE,
                kind TEXT, title TEXT, event_time REAL, queued REAL, due REAL,
                attempts INTEGER DEFAULT 0, sent REAL, UNIQUE(video, kind)
            );
            CREATE INDEX IF NOT EXISTS outbox_due ON outbox(sent, due);
            CREATE TABLE IF NOT EXISTS settings (key TEXT PRIMARY KEY, value TEXT);
        """)
        columns = {row["name"] for row in self.sql("PRAGMA table_info(channels)")}
        with self.db:
            for name, definition in (
                ("uploads", "TEXT"), ("next_audit", "REAL DEFAULT 0"),
                ("audit_ok", "REAL DEFAULT 0"), ("feed_failures", "INTEGER DEFAULT 0"),
            ):
                if name not in columns:
                    self.sql(f"ALTER TABLE channels ADD COLUMN {name} {definition}")
        self.api_lock = asyncio.Lock()
        self.api_tokens = 30.0
        self.api_refilled = time.monotonic()
        self.api_blocked_until = 0
        self.http = session
        self.api_key = api_key
        self.public_url = public_url.rstrip("/")
        self.secret = secret
        self.callback_path = "/youtube/" + hashlib.sha256(secret.encode()).hexdigest()
        self.wake = asyncio.Event()
        self.delivery_wake = asyncio.Event()
        self.last_api_ok = 0
        self.api_error = ""

    async def init_shared_quota(self):
        url = os.environ.get("REDIS_URL", "")
        group = os.environ.get("QUOTA_GROUP", "")
        if not url or not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", group):
            raise RuntimeError("Set REDIS_URL and QUOTA_GROUP (same group for one Google project)")
        self.quota = redis.from_url(url, decode_responses=True, socket_timeout=5, socket_connect_timeout=5)
        self.quota_group = group
        await self.quota.ping()
        # Existing Google usage is unknown: reserve the rest of the deployment day.
        # SET NX preserves an already coordinated counter on redeploy.
        day = datetime.now(ZoneInfo("America/Los_Angeles")).date().isoformat()
        await self.quota.set(f"ytquota:{group}:{day}", API_DAILY_BUDGET, nx=True, ex=3*DAY)

    async def shared_reserve(self, day):
        script = """
        if redis.call('EXISTS', KEYS[2]) == 1 then return -1 end
        local used = tonumber(redis.call('GET', KEYS[1]) or '0')
        if used >= tonumber(ARGV[1]) then return -1 end
        used = redis.call('INCR', KEYS[1])
        redis.call('EXPIRE', KEYS[1], 259200)
        return used
        """
        prefix = f"ytquota:{self.quota_group}:{day}"
        try:
            used = await self.quota.eval(script, 2, prefix, prefix+":blocked", API_DAILY_BUDGET)
        except redis.RedisError:
            raise RuntimeError("Shared quota store unavailable; API calls stopped") from None
        if used < 0:
            raise RuntimeError("Shared project daily API budget exhausted; waiting for Pacific reset")
        return used

    async def usage_report(self):
        from datetime import timedelta
        now = time.time()
        pacific = datetime.fromtimestamp(now, ZoneInfo("America/Los_Angeles"))
        day = pacific.date().isoformat()
        reset = datetime.combine(pacific.date()+timedelta(days=1), datetime.min.time(), pacific.tzinfo)
        reset_seconds = max(0, int(reset.timestamp()-now))
        key = f"ytquota:{self.quota_group}:{day}"
        try:
            raw_used, blocked = await self.quota.mget(key, key+":blocked")
            if raw_used is None:
                shared = "New Pacific day; no shared reservations yet"
                remaining = API_DAILY_BUDGET
            else:
                used = int(raw_used)
                remaining = max(0, API_DAILY_BUDGET-used)
                shared = f"{used:,}/{API_DAILY_BUDGET:,} reserved; {remaining:,} remaining"
            shared += f"; Google quota-block flag: {'YES' if blocked else 'no'}"
            if blocked:
                remaining = 0
            capacity = f"{remaining:,} more one-unit API requests allowed by tracker"
        except (redis.RedisError, ValueError, TypeError):
            shared = "UNAVAILABLE — Redis read failed; API calls fail closed"
            capacity = "Unknown; cannot safely authorize API calls"
        def setting(name, default="0"):
            row = self.sql("SELECT value FROM settings WHERE key=?", name).fetchone()
            return row["value"] if row else default
        local = setting("api_used") if setting("api_day", "") == day else "0"
        total, push, feeds = self.sql(
            "SELECT count(*), count(CASE WHEN lease>? THEN 1 END), "
            "count(CASE WHEN feed_ok>? THEN 1 END) FROM channels",
            now, now-180,
        ).fetchone()
        pending, oldest, retries = self.sql(
            "SELECT count(*), min(queued), count(CASE WHEN attempts>0 THEN 1 END) FROM outbox WHERE sent IS NULL"
        ).fetchone()
        lookups = self.sql("SELECT count(*) FROM videos WHERE due IS NOT NULL AND expires>=?", now).fetchone()[0]
        recent = self.sql("SELECT sent-event_time FROM outbox WHERE sent IS NOT NULL ORDER BY sent DESC LIMIT 100").fetchall()
        latencies = sorted(max(0, row[0]) for row in recent)
        latency = "No recorded deliveries" if not latencies else (
            f"{sum(x<=20 for x in latencies)}/{len(latencies)} within 20s; "
            f"p95 {latencies[max(0, (95*len(latencies)+99)//100-1)]:.1f}s; max {latencies[-1]:.1f}s"
        )
        methods = self.sql("SELECT key,value FROM settings WHERE key LIKE ? ORDER BY key", f"method:{day}:%").fetchall()
        method_text = ", ".join(f"{r['key'].rsplit(':',1)[-1]}={r['value']}" for r in methods) or "None recorded since this update"
        lines = [
            f"YouTube tracker diagnostic report — /{COMMAND_GROUP}",
            f"Generated UTC: {datetime.fromtimestamp(now, ZoneInfo('UTC')).isoformat(timespec='seconds')}",
            f"Pacific quota day: {day}",
            f"Reset UTC: {reset.astimezone(ZoneInfo('UTC')).isoformat(timespec='seconds')}",
            f"Reset in: {reset_seconds//3600}h {(reset_seconds%3600)//60}m",
            "", "SHARED QUOTA (all updated bots using this Redis/group)",
            f"Group: {self.quota_group}", f"Budget: {shared}", f"Capacity: {capacity}",
            "This is tracker accounting, NOT Google's live quota usage.",
            "Reservations include failed requests and may include the initial deployment-day hold.",
            "Unrelated clients and old bot versions are not counted here.",
            "", "THIS BOT", f"Alerts: {'PAUSED' if self.paused() else 'ACTIVE'}",
            f"Tracked channels: {total}/{MAX_CHANNELS}",
            "Scheduled playlist recovery checks: DISABLED (feed/push active when unpaused)",
            f"Destination configured: {'yes' if self.destination() else 'NO'}",
            f"Local API reservations today: {local}",
            f"Endpoint requests today (recorded since usage update): {method_text}",
            f"Active push subscriptions: {push}/{total}",
            f"Feeds successful in last 3 minutes: {feeds}/{total}",
            f"Queued alerts: {pending}; oldest: {int(max(0,now-oldest)) if oldest else 0}s; retrying: {retries}",
            f"Pending unexpired metadata lookups: {lookups}",
            f"Historical last 100 deliveries: {latency}",
            f"Last API error (may be historical): {self.api_error or 'None since startup'}",
            "", "No API keys, bot tokens, Redis credentials or push secrets included.",
            "Usage reporting does not call YouTube or reserve API quota.",
        ]
        return "\n".join(lines)

    def sql(self, query, *params):
        return self.db.execute(query, params)

    def bulk_remove_channels(self, ids, confirm=False):
        if not ids or len(ids) > 150 or any(not CHANNEL.fullmatch(cid) for cid in ids):
            raise ValueError("Expected 1 to 150 valid channel IDs.")
        ids = list(dict.fromkeys(ids))
        placeholders = ",".join("?" for _ in ids)
        with self.db:
            rows = self.sql(
                f"SELECT id, name FROM channels WHERE id IN ({placeholders})", *ids
            ).fetchall()
            by_id = {row["id"]: row for row in rows}
            matched = [by_id[cid] for cid in ids if cid in by_id]
            missing = [cid for cid in ids if cid not in by_id]
            if confirm:
                self.sql(f"DELETE FROM channels WHERE id IN ({placeholders})", *ids)
        return matched, missing

    async def reserve_api(self, background=False):
        # Persist the Pacific-day budget so restarts cannot reset quota accounting.
        while True:
            if background and self.paused():
                raise RuntimeError("Background API work paused")
            async with self.api_lock:
                now = time.time()
                day = datetime.fromtimestamp(now, ZoneInfo("America/Los_Angeles")).date().isoformat()
                row = self.sql("SELECT value FROM settings WHERE key='api_day'").fetchone()
                with self.db:
                    if row is None or row["value"] != day:
                        self.sql("INSERT OR REPLACE INTO settings VALUES ('api_day', ?)", day)
                        self.sql("INSERT OR REPLACE INTO settings VALUES ('api_used', '0')")
                used = int(self.sql("SELECT value FROM settings WHERE key='api_used'").fetchone()[0])
                clock = time.monotonic()
                self.api_tokens = min(30, self.api_tokens + (clock-self.api_refilled) * 9400 / DAY)
                self.api_refilled = clock
                if used < API_DAILY_BUDGET and now >= self.api_blocked_until and self.api_tokens >= 1:
                    await self.shared_reserve(day)
                    self.api_tokens -= 1
                    with self.db:
                        self.sql("UPDATE settings SET value=? WHERE key='api_used'", str(used+1))
                    return
            await asyncio.sleep(1)

    async def api(self, resource, background=False, **params):
        await self.reserve_api(background)
        if background and self.paused():
            raise RuntimeError("Background API work paused")
        day = datetime.now(ZoneInfo("America/Los_Angeles")).date().isoformat()
        with self.db:
            self.sql("INSERT INTO settings(key,value) VALUES (?, '1') ON CONFLICT(key) DO UPDATE SET value=CAST(value AS INTEGER)+1", f"method:{day}:{resource}")
        async with self.http.get(
            f"https://www.googleapis.com/youtube/v3/{resource}",
            params=params, headers={"x-goog-api-key": self.api_key},
        ) as response:
            data = await response.json()
            if response.status != 200:
                errors = data.get("error", {}).get("errors", [])
                reason = errors[0].get("reason", "") if errors else ""
                if reason in ("quotaExceeded", "dailyLimitExceeded"):
                    now = datetime.now(ZoneInfo("America/Los_Angeles"))
                    from datetime import timedelta
                    midnight = datetime.combine(
                        now.date() + timedelta(days=1), datetime.min.time(), now.tzinfo
                    )
                    self.api_blocked_until = midnight.timestamp()
                    day = now.date().isoformat()
                    await self.quota.set(f"ytquota:{self.quota_group}:{day}:blocked", "1", ex=max(1, int(midnight.timestamp()-time.time())))
                self.api_error = f"YouTube {resource}: HTTP {response.status}, reason={reason or 'unknown'}"
                LOG.warning("%s", self.api_error)
                raise RuntimeError(self.api_error)
            self.last_api_ok = time.time()
            return data.get("items", [])

    def destination(self):
        row = self.sql("SELECT value FROM settings WHERE key='destination'").fetchone()
        return int(row["value"]) if row else None

    def ingest(self, payload, source, expected_channel=None):
        if self.paused():
            return
        root = ElementTree.fromstring(payload)
        if root.tag != f"{{{NS['atom']}}}feed":
            raise ValueError("Expected a YouTube Atom feed")
        with self.db:
            for entry in root.findall("atom:entry", NS):
                video_id = entry.findtext("yt:videoId", default="", namespaces=NS)
                channel_id = entry.findtext("yt:channelId", default="", namespaces=NS)
                if not VIDEO.fullmatch(video_id) or not CHANNEL.fullmatch(channel_id):
                    continue
                if expected_channel and channel_id != expected_channel:
                    continue
                channel = self.sql("SELECT added FROM channels WHERE id=?", channel_id).fetchone()
                if channel is None:
                    continue
                now = time.time()
                published = timestamp(entry.findtext("atom:published", namespaces=NS))
                if published and published < now - 30 * DAY:
                    continue
                link = entry.find("atom:link[@rel='alternate']", NS)
                short = bool(link is not None and urlsplit(link.get("href", "")).path.startswith("/shorts/"))
                self.sql(
                    "INSERT OR IGNORE INTO videos VALUES (?, ?, ?, ?, ?, ?, ?)",
                    video_id, channel_id, now, now, now + DAY, source, short,
                )
        self.wake.set()

    async def callback(self, request):
        if request.method == "GET":
            topic = request.query.get("hub.topic", "")
            prefix = FEED + "?channel_id="
            channel = topic.removeprefix(prefix)
            challenge = request.query.get("hub.challenge", "")
            if (
                request.query.get("hub.mode") != "subscribe" or not topic.startswith(prefix)
                or not CHANNEL.fullmatch(channel) or not challenge
                or not self.sql("SELECT 1 FROM channels WHERE id=?", channel).fetchone()
            ):
                raise web.HTTPNotFound()
            try:
                lease = int(request.query.get("hub.lease_seconds", "0"))
            except ValueError:
                raise web.HTTPBadRequest() from None
            if lease <= 0:
                raise web.HTTPBadRequest()
            now = time.time()
            with self.db:
                self.sql(
                    "UPDATE channels SET lease=?, next_sub=? WHERE id=?",
                    now + lease, now + lease * 0.75, channel,
                )
            return web.Response(text=challenge)
        body = await request.read()
        signature = request.headers.get("X-Hub-Signature", "")
        digest = hmac.new(self.secret.encode(), body, hashlib.sha1).hexdigest()
        if not hmac.compare_digest(signature, "sha1=" + digest):
            raise web.HTTPForbidden()
        try:
            self.ingest(body, "push")
        except (ValueError, SyntaxError, ElementTree.ParseError) as error:
            raise web.HTTPBadRequest() from error
        return web.Response(status=204)

    async def subscribe(self, channel):
        data = {
            "hub.mode": "subscribe",
            "hub.topic": f"{FEED}?channel_id={channel}",
            "hub.callback": self.public_url + self.callback_path,
            "hub.secret": self.secret,
        }
        try:
            async with self.http.post(HUB, data=data) as response:
                if response.status not in (202, 204):
                    LOG.warning("Push subscription returned HTTP %s for %s", response.status, channel)
        except (aiohttp.ClientError, TimeoutError):
            LOG.warning("Push subscription request failed for %s", channel)

    async def feed(self, channel):
        success = False
        retry_after = 0
        try:
            async with self.http.get(
                FEED, params={"channel_id": channel}, timeout=aiohttp.ClientTimeout(total=6)
            ) as response:
                if response.status == 200:
                    self.ingest(await response.read(), "feed", channel)
                    success = True
                else:
                    value = response.headers.get("Retry-After", "")
                    retry_after = float(value) if value.isdigit() else 0
                    LOG.warning("Feed HTTP %s for %s", response.status, channel)
        except (aiohttp.ClientError, TimeoutError, ValueError, SyntaxError, ElementTree.ParseError):
            LOG.warning("Feed check failed for %s", channel)
        now = time.time()
        with self.db:
            if success:
                self.sql(
                    "UPDATE channels SET feed_ok=?, feed_failures=0, next_feed=? WHERE id=?",
                    now, now+FEED_INTERVAL, channel,
                )
            else:
                self.sql("UPDATE channels SET feed_failures=feed_failures+1 WHERE id=?", channel)
                row = self.sql("SELECT feed_failures FROM channels WHERE id=?", channel).fetchone()
                failures = row["feed_failures"] if row else 1
                delay = max(retry_after, min(300, 2 ** min(failures, 8)))
                self.sql("UPDATE channels SET next_feed=? WHERE id=?", now+delay, channel)

    async def discover(self):
        queue = asyncio.Queue()
        active = set()

        async def worker():
            while True:
                channel = await queue.get()
                try:
                    if not self.paused():
                        await self.feed(channel)
                finally:
                    active.discard(channel)
                    queue.task_done()

        async with asyncio.TaskGroup() as workers:
            for _ in range(20):
                workers.create_task(worker())
            while True:
                if self.paused():
                    await asyncio.sleep(1)
                    continue
                rows = self.sql(
                    "SELECT id FROM channels WHERE next_feed<=? ORDER BY next_feed", time.time()
                ).fetchall()
                for row in rows:
                    if row["id"] not in active:
                        active.add(row["id"])
                        queue.put_nowait(row["id"])
                await asyncio.sleep(0.25)

    async def subscriptions(self):
        while True:
            now = time.time()
            rows = self.sql(
                "SELECT id FROM channels WHERE next_sub<=? ORDER BY next_sub LIMIT 5", now
            ).fetchall()
            with self.db:
                for row in rows:
                    self.sql("UPDATE channels SET next_sub=? WHERE id=?", now+60, row["id"])
            await asyncio.gather(*(self.subscribe(row["id"]) for row in rows))
            await asyncio.sleep(1)

    def apply_details(self, requested, items, now):
        indexed = {item["id"]: item for item in items}
        cutoff = self.queue_cutoff()
        with self.db:
            for video_id in requested:
                row = self.sql("""
                    SELECT v.*, c.added FROM videos v JOIN channels c ON c.id=v.channel WHERE v.id=?
                """, video_id).fetchone()
                if row is None:
                    continue
                item = indexed.get(video_id)
                if item is None:
                    self.sql("UPDATE videos SET due=? WHERE id=?", now + 3, video_id)
                    continue
                snippet = item["snippet"]
                if snippet["channelId"] != row["channel"]:
                    self.sql("DELETE FROM videos WHERE id=?", video_id)
                    continue
                live = item.get("liveStreamingDetails", {})
                published = timestamp(snippet.get("publishedAt"))
                started = timestamp(live.get("actualStartTime"))
                scheduled = timestamp(live.get("scheduledStartTime"))
                state = snippet.get("liveBroadcastContent", "none")
                if started:
                    kind, event = "live", started
                elif state in ("upcoming", "live") or scheduled:
                    # YouTube can expose the event before its actual start timestamp.
                    if state == "upcoming" and scheduled:
                        due = max(now + 5, min(now + 300, scheduled - 60))
                    else:
                        due = now + 5
                    expires = max(row["expires"], scheduled + DAY)
                    self.sql("UPDATE videos SET due=?, expires=? WHERE id=?", due, expires, video_id)
                    continue
                else:
                    kind, event = ("short" if row["short"] else "upload"), published
                # Old uploads discovered on startup are recorded quietly.
                if not self.paused() and event > cutoff and event >= row["added"] and event >= now - 7 * DAY:
                    self.sql("""
                        INSERT OR IGNORE INTO outbox(video, kind, title, event_time, queued, due)
                        VALUES (?, ?, ?, ?, ?, ?)
                    """, video_id, kind, snippet["title"], event, now, now)
                self.sql("UPDATE videos SET due=NULL WHERE id=?", video_id)
        self.delivery_wake.set()

    def paused(self):
        row = self.sql("SELECT value FROM settings WHERE key='paused'").fetchone()
        return bool(row and row["value"] == "1")

    def set_paused(self, paused):
        # Drop the away-period backlog, including items awaiting metadata.
        with self.db:
            removed = self.clear_queue()
            self.sql("INSERT OR REPLACE INTO settings VALUES ('paused', ?)", "1" if paused else "0")
        if paused:
            with self.db:
                self.sql("UPDATE videos SET due=NULL WHERE due IS NOT NULL")
        self.wake.set()
        self.delivery_wake.set()
        return removed

    def queue_cutoff(self):
        row = self.sql("SELECT value FROM settings WHERE key='queue_cutoff'").fetchone()
        return float(row["value"]) if row else 0

    def clear_queue(self):
        with self.db:
            self.sql("INSERT OR REPLACE INTO settings VALUES ('queue_cutoff', ?)", str(time.time()))
            removed = self.sql("DELETE FROM outbox WHERE sent IS NULL").rowcount
        return removed

    async def enrich(self):
        next_call = 0
        next_cleanup = 0
        while True:
            if self.paused():
                await asyncio.sleep(1)
                continue
            now = time.time()
            if now >= next_cleanup:
                with self.db:
                    self.sql("UPDATE videos SET due=NULL WHERE due IS NOT NULL AND expires<?", now)
                    self.sql("""
                        DELETE FROM videos WHERE due IS NULL AND found<?
                        AND NOT EXISTS (SELECT 1 FROM outbox WHERE video=videos.id AND sent IS NULL)
                    """, now - 30 * DAY)
                next_cleanup = now + 3600
            ids = [
                row["id"] for row in self.sql(
                    "SELECT id FROM videos WHERE due<=? AND expires>=? ORDER BY due LIMIT 50", now, now
                )
            ]
            if not ids:
                self.wake.clear()
                try:
                    await asyncio.wait_for(self.wake.wait(), timeout=1)
                except TimeoutError:
                    pass
                continue
            if now < next_call:
                await asyncio.sleep(next_call - now)
                continue
            next_call = now + 1
            try:
                items = await self.api("videos", background=True, part="snippet,liveStreamingDetails", id=",".join(ids))
                self.apply_details(ids, items, time.time())
                self.last_api_ok = time.time()
                self.api_error = ""
            except (aiohttp.ClientError, TimeoutError, RuntimeError) as error:
                self.api_error = str(error) if isinstance(error, RuntimeError) else type(error).__name__
                LOG.warning("Video lookup failed: %s", self.api_error)
                next_call = time.time() + (30 if "quota" in self.api_error.lower() else 2)

    async def deliver(self, client):
        await client.wait_until_ready()
        while True:
            destination = self.destination()
            row = self.sql("""
                SELECT o.*, v.found, v.source, c.name FROM outbox o
                JOIN videos v ON o.video=v.id JOIN channels c ON c.id=v.channel
                WHERE o.sent IS NULL AND o.due<=?
                ORDER BY (o.kind='live') DESC, o.queued LIMIT 1
            """, time.time()).fetchone()
            if self.paused() or destination is None or row is None:
                self.delivery_wake.clear()
                try:
                    await asyncio.wait_for(self.delivery_wake.wait(), timeout=2)
                except TimeoutError:
                    pass
                continue
            video_id = row["video"]
            embed = make_alert(row)
            try:
                channel = client.get_channel(destination) or await client.fetch_channel(destination)
                if self.paused():
                    continue
                if row["event_time"] <= self.queue_cutoff():
                    with self.db:
                        self.sql("DELETE FROM outbox WHERE id=? AND video=?", row["id"], video_id)
                    continue
                await channel.send(embed=embed, allowed_mentions=discord.AllowedMentions.none())
                sent = time.time()
                with self.db:
                    self.sql(
                        "UPDATE outbox SET sent=? WHERE id=? AND video=? AND kind=?",
                        sent, row["id"], video_id, row["kind"],
                    )
                LOG.info(
                    "Alert %s %s source=%s event_to_discord=%.1fs detected_to_discord=%.1fs",
                    row["kind"], video_id, row["source"], sent-row["event_time"], sent-row["found"],
                )
            except (discord.HTTPException, aiohttp.ClientError, TimeoutError) as error:
                attempts = row["attempts"] + 1
                with self.db:
                    self.sql(
                        "UPDATE outbox SET attempts=?, due=? WHERE id=? AND video=? AND kind=?",
                        attempts, time.time() + min(30, 2 ** min(attempts, 5)),
                        row["id"], video_id, row["kind"],
                    )
                LOG.warning("Discord delivery failed for %s (%s)", video_id, type(error).__name__)


def make_client(monitor, guild_id):
    guild = discord.Object(id=guild_id)

    class Client(discord.Client):
        async def setup_hook(self):
            commands.copy_global_to(guild=guild)
            await commands.sync(guild=guild)

    client = Client(intents=discord.Intents(guilds=True))
    commands = app_commands.CommandTree(client)
    class AdminCommands(app_commands.Group):
        async def interaction_check(self, interaction):
            if interaction.guild_id == guild_id and interaction.permissions.manage_guild:
                return True
            await interaction.response.send_message(
                "You need Manage Server to use this command.", ephemeral=True
            )
            return False

    youtube = AdminCommands(
        name=COMMAND_GROUP, description="Manage YouTube alerts", guild_only=True,
        default_permissions=discord.Permissions(manage_guild=True),
    )

    @youtube.command(name="set-alert-channel", description="Choose where YouTube alerts go")
    async def set_alert_channel(interaction: discord.Interaction, channel: discord.TextChannel):
        permissions = channel.permissions_for(interaction.guild.me)
        if not (permissions.view_channel and permissions.send_messages and permissions.embed_links):
            await interaction.response.send_message(
                "Give the bot View Channel, Send Messages, and Embed Links in that channel.", ephemeral=True
            )
            return
        with monitor.db:
            monitor.sql("INSERT OR REPLACE INTO settings VALUES ('destination', ?)", str(channel.id))
        monitor.delivery_wake.set()
        await interaction.response.send_message(f"Alerts will go to {channel.mention}.", ephemeral=True)

    @youtube.command(description="Follow a YouTube channel")
    @app_commands.describe(channel="YouTube channel URL, @handle, or UC channel ID")
    async def add(interaction: discord.Interaction, channel: str):
        await interaction.response.defer(ephemeral=True, thinking=True)
        try:
            items = await asyncio.wait_for(
                monitor.api("channels", part="snippet", **channel_filter(channel)), timeout=15
            )
        except ValueError as error:
            await interaction.followup.send(str(error), ephemeral=True)
            return
        except (aiohttp.ClientError, TimeoutError, RuntimeError):
            await interaction.followup.send(
                "Channel was not added: lookup timed out or YouTube API/quota is unavailable. "
                "Check status and Railway logs, then retry after quota is available.", ephemeral=True
            )
            return
        if not items:
            await interaction.followup.send("YouTube couldn't find that channel.", ephemeral=True)
            return
        item = items[0]
        with monitor.db:
            count = monitor.sql("SELECT count(*) FROM channels").fetchone()[0]
            if monitor.sql("SELECT 1 FROM channels WHERE id=?", item["id"]).fetchone():
                message = "That channel is already tracked."
            elif count >= MAX_CHANNELS:
                message = f"The watchlist is full ({MAX_CHANNELS} channels). Remove one first."
            else:
                monitor.sql(
                    "INSERT INTO channels(id, name, added) VALUES (?, ?, ?)",
                    item["id"], item["snippet"]["title"], time.time(),
                )
                message = f"Tracking **{discord.utils.escape_markdown(item['snippet']['title'])}** ({count + 1}/{MAX_CHANNELS})."
        await interaction.followup.send(message, ephemeral=True, allowed_mentions=discord.AllowedMentions.none())

    @youtube.command(name="bulk-add", description="Add up to 100 channel handles or URLs at once")
    @app_commands.describe(channels="Paste handles, channel IDs, or URLs separated by spaces or commas")
    async def bulk_add(interaction: discord.Interaction, channels: str):
        entries = list(dict.fromkeys(re.split(r"[\s,]+", channels.strip())))
        if not entries or not entries[0] or len(entries) > MAX_CHANNELS:
            await interaction.response.send_message(
                f"Paste between 1 and {MAX_CHANNELS} channel handles, IDs, or URLs.", ephemeral=True
            )
            return
        await interaction.response.defer(ephemeral=True, thinking=True)
        added = skipped = 0
        failures = []
        deadline = time.monotonic() + 600
        for entry in entries:
            if time.monotonic() >= deadline:
                failures.append(entry + " (batch time limit)")
                continue
            try:
                items = await asyncio.wait_for(
                    monitor.api("channels", part="snippet", **channel_filter(entry)), timeout=min(90, max(0.1, deadline-time.monotonic()))
                )
            except ValueError:
                failures.append(entry + " (invalid channel input)")
                continue
            except TimeoutError:
                failures.append(entry + " (quota wait or network timeout; retry)")
                continue
            except (aiohttp.ClientError, RuntimeError):
                failures.append(entry + f" (YouTube API error; check /{COMMAND_GROUP} status)")
                continue
            if not items:
                failures.append(entry + " (channel not found)")
                continue
            item = items[0]
            with monitor.db:
                if monitor.sql("SELECT 1 FROM channels WHERE id=?", item["id"]).fetchone():
                    skipped += 1
                elif monitor.sql("SELECT count(*) FROM channels").fetchone()[0] >= MAX_CHANNELS:
                    failures.append(entry + f" ({MAX_CHANNELS}-channel limit reached)")
                else:
                    monitor.sql(
                        "INSERT INTO channels(id, name, added) VALUES (?, ?, ?)",
                        item["id"], item["snippet"]["title"], time.time(),
                    )
                    added += 1
        total = monitor.sql("SELECT count(*) FROM channels").fetchone()[0]
        await interaction.followup.send(
            f"Added **{added}** · Already tracked **{skipped}** · Failed/full **{len(failures)}**"
            f"\nTracking **{total}/{MAX_CHANNELS}** channels.",
            ephemeral=True,
        )
        if failures:
            text = "Retry these channels individually:\n" + "\n".join(failures)
            for start in range(0, len(text), 1800):
                await interaction.followup.send(
                    text[start:start+1800], ephemeral=True,
                    allowed_mentions=discord.AllowedMentions.none(),
                )

    @youtube.command(description="Stop following a YouTube channel")
    @app_commands.describe(channel=f"Channel ID from /{COMMAND_GROUP} list")
    async def remove(interaction: discord.Interaction, channel: str):
        with monitor.db:
            removed = monitor.sql("DELETE FROM channels WHERE id=?", channel.strip()).rowcount
        await interaction.response.send_message(
            f"Channel removed." if removed else f"Channel ID wasn't found. Copy it from /{COMMAND_GROUP} list.",
            ephemeral=True,
        )

    @youtube.command(name="bulk-remove", description="Preview or remove multiple tracked channels")
    @app_commands.describe(
        channels="Paste channel IDs or /channel/ URLs, separated by spaces, commas or newlines",
        confirm="False previews only. True removes the listed channels from THIS bot.",
    )
    async def bulk_remove(interaction: discord.Interaction, channels: str, confirm: bool = False):
        try:
            ids, duplicates = parse_remove_channels(channels)
        except ValueError as error:
            await interaction.response.send_message(
                str(error), ephemeral=True, allowed_mentions=discord.AllowedMentions.none(),
            )
            return
        await interaction.response.defer(ephemeral=True, thinking=True)
        try:
            matched, missing = monitor.bulk_remove_channels(ids, confirm=confirm)
        except sqlite3.Error:
            LOG.exception("Bulk channel removal failed; transaction rolled back")
            await interaction.followup.send(
                "Database operation failed. No changes from this batch were committed. Retry after checking Railway logs.",
                ephemeral=True,
            )
            return
        total = monitor.sql("SELECT count(*) FROM channels").fetchone()[0]
        action = "Removed" if confirm else "Would remove"
        message = (
            f"**{action} {len(matched)}** from /{COMMAND_GROUP}"
            f" · Not tracked **{len(missing)}** · Repeated inputs **{duplicates}**"
            f"\nTracking **{total}/{MAX_CHANNELS}** channels."
        )
        if not confirm:
            message += f"\nPreview only: nothing changed. Run /{COMMAND_GROUP} bulk-remove with the same IDs and confirm: True to remove them."
        else:
            message += "\nOnly this bot's watchlist was changed."
        report = [action + f" from /{COMMAND_GROUP}:"]
        report.extend(f"{row['name']} — {row['id']}" for row in matched)
        if missing:
            report.extend(["", "Not tracked on this bot:", *missing])
        await interaction.followup.send(
            message, ephemeral=True, allowed_mentions=discord.AllowedMentions.none(),
            file=discord.File(
                io.BytesIO("\n".join(report).encode("utf-8")),
                filename=f"{COMMAND_GROUP}-bulk-remove-results.txt",
            ),
        )

    @youtube.command(name="list", description="Show the tracked YouTube channels")
    async def list_channels(interaction: discord.Interaction):
        rows = monitor.sql("SELECT id, name FROM channels ORDER BY name COLLATE NOCASE").fetchall()
        await interaction.response.send_message(f"Tracking **{len(rows)}/{MAX_CHANNELS}** channels.", ephemeral=True)
        for start in range(0, len(rows), 10):
            lines = [
                f"{discord.utils.escape_markdown(row['name'][:85])} · `{row['id']}`"
                for row in rows[start:start + 10]
            ]
            await interaction.followup.send(
                "\n".join(lines), ephemeral=True, allowed_mentions=discord.AllowedMentions.none()
            )

    @youtube.command(description="Show monitoring and delivery health")
    async def status(interaction: discord.Interaction):
        now = time.time()
        total, push, feeds = monitor.sql(
            "SELECT count(*), count(CASE WHEN lease>? THEN 1 END), "
            "count(CASE WHEN feed_ok>? THEN 1 END) FROM channels", now, now - 180
        ).fetchone()
        pending = monitor.sql("SELECT count(*) FROM outbox WHERE sent IS NULL").fetchone()[0]
        recent = monitor.sql("""
            SELECT o.sent-o.event_time AS delay,
                   o.sent-max(v.found, o.event_time) AS processing
            FROM outbox o JOIN videos v ON v.id=o.video
            WHERE o.sent IS NOT NULL ORDER BY o.sent DESC LIMIT 100
        """).fetchall()
        within_target = sum(row["delay"] <= 120 for row in recent)
        under20 = sum(row["delay"] <= 20 for row in recent)
        processing20 = sum(row["processing"] <= 20 for row in recent)
        used = monitor.sql("SELECT value FROM settings WHERE key='api_used'").fetchone()
        oldest = monitor.sql("SELECT min(queued) FROM outbox WHERE sent IS NULL").fetchone()[0]
        age = int(max(0, now-oldest)) if oldest else 0
        waiting = monitor.sql("SELECT count(*) FROM videos WHERE due IS NOT NULL").fetchone()[0]
        destination = monitor.destination()
        timing = f"{within_target}/{len(recent)} within 2 minutes" if recent else "No alerts sent yet"
        api_status = monitor.api_error or ("OK" if monitor.last_api_ok else "Waiting for first lookup")
        await interaction.response.send_message(
            f"Alerts: **{'PAUSED' if monitor.paused() else 'ACTIVE'}**\n"
            f"Channels: **{total}/{MAX_CHANNELS}**\nPush subscriptions: **{push}/{total}**\n"
            f"Feeds reached in the last 3 min: **{feeds}/{total}**\n"
            f"Alert channel: {f'<#{destination}>' if destination else 'Unset'}\n"
            f"Queued alerts: **{pending}**\nYouTube API: {api_status}\n"
            f"Last {len(recent)} deliveries: {timing}\n"
            f"Within 20 seconds of event: **{under20}/{len(recent)}**\n"
            f"Within 20 seconds after detection/start: **{processing20}/{len(recent)}**\n"
            f"Oldest queued alert: **{age}s** · Pending lookups: **{waiting}**\n"
            f"Shared quota: **enabled; 9,500/day across updated bots**\n"
            "Scheduled playlist recovery checks: **DISABLED**\n"
            f"This bot API reservations this Pacific day: **{used['value'] if used else 0}/{API_DAILY_BUDGET}**",
            ephemeral=True, allowed_mentions=discord.AllowedMentions.none(),
        )

    @youtube.command(description="Get a shareable quota and monitoring diagnostic report")
    async def usage(interaction: discord.Interaction):
        await interaction.response.defer(ephemeral=True, thinking=True)
        report = await monitor.usage_report()
        await interaction.followup.send(
            "\n".join(report.splitlines()[2:5] + report.splitlines()[8:10]) +
            "\nFull report attached—send me the text file. Tracker accounting, not Google's live meter.",
            file=discord.File(io.BytesIO(report.encode("utf-8")), filename=f"{COMMAND_GROUP}-usage.txt"),
            ephemeral=True, allowed_mentions=discord.AllowedMentions.none(),
        )

    youtube.add_command(app_commands.Command(name="quota", description="Get shared quota and monitoring diagnostics", callback=usage.callback))

    @youtube.command(description="Pause alerts and discard the backlog while you are away")
    async def pause(interaction: discord.Interaction):
        if monitor.paused():
            await interaction.response.send_message("Alerts are already paused.", ephemeral=True)
            return
        removed = monitor.set_paused(True)
        await interaction.response.send_message(
            f"Alerts paused. Discarded **{removed}** pending alerts. Use /{COMMAND_GROUP} resume when you return.",
            ephemeral=True,
        )

    @youtube.command(description="Resume alerts for new events from now onward")
    async def resume(interaction: discord.Interaction):
        if not monitor.paused():
            await interaction.response.send_message("Alerts are already active.", ephemeral=True)
            return
        monitor.set_paused(False)
        await interaction.response.send_message(
            "Alerts resumed for new events from now onward. Away-period alerts were skipped.",
            ephemeral=True,
        )

    @youtube.command(name="clear-queue", description="Discard pending alerts and skip events from before now")
    async def clear_queue(interaction: discord.Interaction):
        removed = monitor.clear_queue()
        await interaction.response.send_message(
            f"Cleared **{removed}** queued alerts. Tracking continues for new events.",
            ephemeral=True,
        )

    @youtube.command(description="Send a test message to the configured alert channel")
    async def test(interaction: discord.Interaction):
        destination = monitor.destination()
        if destination is None:
            await interaction.response.send_message(f"Run /{COMMAND_GROUP} set-alert-channel first.", ephemeral=True)
            return
        await interaction.response.defer(ephemeral=True, thinking=True)
        try:
            channel = client.get_channel(destination) or await client.fetch_channel(destination)
            await channel.send(
                embed=discord.Embed(title="YouTube tracker test", description="Discord delivery is working."),
                allowed_mentions=discord.AllowedMentions.none(),
            )
        except discord.HTTPException:
            await interaction.followup.send("Delivery failed. Check the bot's channel permissions.", ephemeral=True)
            return
        await interaction.followup.send("Test alert sent.", ephemeral=True)

    commands.add_command(youtube)
    return client


def required(key):
    value = os.environ.get(key, "").strip()
    if not value:
        raise SystemExit(f"Set {key} before starting the bot.")
    return value


async def main():
    public_url = os.environ.get("PUBLIC_BASE_URL") or (
        "https://" + os.environ["RAILWAY_PUBLIC_DOMAIN"] if os.environ.get("RAILWAY_PUBLIC_DOMAIN") else ""
    )
    address = urlsplit(public_url)
    if address.scheme != "https" or not address.hostname or address.path not in ("", "/") or address.query or address.fragment:
        raise SystemExit("Generate a Railway public domain or set PUBLIC_BASE_URL to an HTTPS origin.")
    secret = required("PUSH_SECRET")
    if not re.fullmatch(r"[A-Za-z0-9_-]{32,100}", secret):
        raise SystemExit("PUSH_SECRET must be 32–100 URL-safe characters.")
    token = required("DISCORD_TOKEN")
    guild_id = int(required("DISCORD_GUILD_ID"))
    api_key = required("YOUTUBE_API_KEY")
    database = os.environ.get("DATABASE_PATH", "/data/youtube-20.sqlite3")
    timeout = aiohttp.ClientTimeout(total=6)
    async with aiohttp.ClientSession(timeout=timeout, connector=aiohttp.TCPConnector(limit=64, limit_per_host=24)) as session:
        monitor = Monitor(database, session, api_key, public_url, secret)
        if monitor.paused():
            monitor.set_paused(True)
        await monitor.init_shared_quota()
        client = make_client(monitor, guild_id)
        app = web.Application(client_max_size=256 * 1024)
        async def health(_request):
            return web.json_response({"ok": True})

        app.router.add_get("/health", health)
        app.router.add_get(monitor.callback_path, monitor.callback, allow_head=False)
        app.router.add_post(monitor.callback_path, monitor.callback)
        runner = web.AppRunner(app, access_log=None)
        try:
            await runner.setup()
            await web.TCPSite(runner, "0.0.0.0", int(os.environ.get("PORT", "8080"))).start()
            async with client, asyncio.TaskGroup() as tasks:
                tasks.create_task(client.start(token))
                tasks.create_task(monitor.discover())
                tasks.create_task(monitor.subscriptions())
                tasks.create_task(monitor.enrich())
                tasks.create_task(monitor.deliver(client))
        finally:
            await runner.cleanup()
            await monitor.quota.aclose()
            monitor.db.close()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
