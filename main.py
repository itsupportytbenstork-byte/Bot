import os
import sys
import json
import signal
import time
import functools
import inspect
import traceback
import random
import asyncio
import datetime
import collections
from typing import Optional, Union

import aiohttp
import discord
from discord import app_commands
from discord.ext import commands
from dotenv import load_dotenv
import re

os.chdir(os.path.dirname(os.path.abspath(__file__)))   # JSON files are created next to this file
load_dotenv()
TOKEN = (os.getenv("DISCORD_TOKEN") or "").strip()

# ====================================================================
# DATA FILES (6 files, all auto-created next to main.py)
#   backups.json     -> saved server templates (.setup / .load / .start)
#   triggers.json    -> triggers + who may use them
#   config.json      -> numbers you can tweak by hand (limits, payouts, mute times)
#   settings.json    -> per-server settings set by commands (prefix, welcome, shop, /ntc ...)
#   economy.json     -> coins, XP, timers
#   moderation.json  -> warns + /modlogs history
# Everything is kept in memory and written to disk every 15 seconds (and on shutdown),
# only when something changed.
# ====================================================================
FILES = {"config": "config.json", "settings": "settings.json",
         "economy": "economy.json", "moderation": "moderation.json",
         "backups": "backups.json", "triggers": "triggers.json"}


def _read(path):
    """Missing file -> {}. A file that can't be parsed is renamed to *.broken.json (never overwritten)."""
    if not os.path.exists(path):
        return {}
    try:
        with open(path, "r") as f:
            data = json.load(f)
        if isinstance(data, dict):
            return data
        raise ValueError("not a JSON object")
    except Exception:
        try:
            os.replace(path, path.replace(".json", ".broken.json"))
            print(f"WARNING: {path} was unreadable, kept as {path.replace('.json', '.broken.json')}")
        except OSError:
            pass
        return {}


def _atomic_dump(path, data, indent=2):
    tmp = path + ".tmp"
    with open(tmp, "w") as f:
        json.dump(data, f, indent=indent)
    os.replace(tmp, path)


def _migrate_legacy():
    """Old versions kept everything in one config.json (+ modlog.json). Split it once, keep backups."""
    old = _read(FILES["config"])
    if not (isinstance(old, dict) and any(k.isdigit() for k in old)):
        return
    print("Migrating old config.json into the 4-file layout...")
    settings, economy, warns_ = {}, {}, {}
    for gid, g in old.items():
        if not isinstance(g, dict):
            continue
        g = dict(g)
        if g.get("economy"):
            economy[gid] = g["economy"]
        g.pop("economy", None)
        if g.get("warns"):
            warns_[gid] = g["warns"]
        g.pop("warns", None)
        for dead in ("tempbans", "triggers", "staff_role", "ticket_category"):
            g.pop(dead, None)
        settings[gid] = g
    old_modlog = _read("modlog.json") if os.path.exists("modlog.json") else {}
    os.replace(FILES["config"], "config.old.json")
    if os.path.exists("modlog.json"):
        os.replace("modlog.json", "modlog.old.json")
    if not os.path.exists(FILES["settings"]):
        _atomic_dump(FILES["settings"], settings, 1)
    if not os.path.exists(FILES["economy"]):
        _atomic_dump(FILES["economy"], economy, 1)
    if not os.path.exists(FILES["moderation"]):
        _atomic_dump(FILES["moderation"], {"warns": warns_, "modlog": old_modlog}, 1)
    print("Done. Backups: config.old.json (and modlog.old.json).")


_migrate_legacy()

# ---------- config.json: numbers you can edit ----------
CONFIG_DEFAULTS = {
    "anti_nuke": {"limit": 3, "window_seconds": 10},           # N destructive actions in W sec = ban
    "anti_raid": {"joins": 5, "window_seconds": 10, "lock_seconds": 300},
    "filters": {"spam_messages": 5, "spam_seconds": 6, "mention_limit": 6},
    "economy": {"daily": [100, 300], "daily_cooldown_hours": 24,
                "work": [50, 150], "work_cooldown_minutes": 60,
                "xp_per_message": [5, 15], "xp_cooldown_seconds": 60},
    # every `mute_every` warns -> mute. 1st mute = first_mute_hours, then +step_hours each time.
    "warns": {"mute_every": 5, "first_mute_hours": 3, "step_hours": 2, "stop_after": 50},
    # hours added to UTC when deciding what "today / this week / this month" means for message counts
    # (5 = Pakistan time). Weeks start on Monday.
    "levels": {"utc_offset_hours": 5},
}


def _merge(defaults, loaded):
    out = {}
    for k, v in defaults.items():
        got = loaded.get(k) if isinstance(loaded, dict) else None
        out[k] = _merge(v, got) if isinstance(v, dict) else (got if got is not None else v)
    return out


_loaded_conf = _read(FILES["config"])
CONF = _merge(CONFIG_DEFAULTS, _loaded_conf)
if CONF != _loaded_conf:
    _atomic_dump(FILES["config"], CONF)

NUKE_LIMIT = CONF["anti_nuke"]["limit"]
NUKE_WINDOW = CONF["anti_nuke"]["window_seconds"]
RAID_JOINS = CONF["anti_raid"]["joins"]
RAID_WINDOW = CONF["anti_raid"]["window_seconds"]
RAID_LOCK_SECONDS = CONF["anti_raid"]["lock_seconds"]

# ---------- load the data files into memory ----------
cfg = _read(FILES["settings"])            # per-server settings (+ economy/warns merged in below)
for _gid, _eco in _read(FILES["economy"]).items():
    cfg.setdefault(_gid, {})["economy"] = _eco
_moderation = _read(FILES["moderation"])
for _gid, _w in _moderation.get("warns", {}).items():
    cfg.setdefault(_gid, {})["warns"] = _w
ml = _moderation.get("modlog", {})        # /modlogs history
backups_db = _read(FILES["backups"])      # code -> saved server template
triggers_db = _read(FILES["triggers"])    # guild id -> {allowed_roles, allowed_users, items}
for _g in cfg.values():  # default prefix is now "."
    if isinstance(_g, dict) and _g.get("prefix") == "!":
        _g["prefix"] = "."

_dirty = False
_last_written = {}


def mark_dirty():
    global _dirty
    _dirty = True


def save_cfg():
    mark_dirty()


def save_ml():
    mark_dirty()


def _snapshot():
    """JSON text for every data file, built on the main thread so nothing changes while it is serialised."""
    settings, economy, warns_ = {}, {}, {}
    for gid, g in cfg.items():
        settings[gid] = {k: v for k, v in g.items() if k not in ("economy", "warns")}
        if g.get("economy"):
            economy[gid] = g["economy"]
        if g.get("warns"):
            warns_[gid] = g["warns"]
    return {FILES["settings"]: json.dumps(settings, indent=1),
            FILES["economy"]: json.dumps(economy, indent=1),
            FILES["moderation"]: json.dumps({"warns": warns_, "modlog": ml}, indent=1),
            FILES["backups"]: json.dumps(backups_db, indent=1),
            FILES["triggers"]: json.dumps(triggers_db, indent=1)}


def _write_texts(texts):
    for path, text in texts.items():
        if _last_written.get(path) == text:
            continue
        tmp = path + ".tmp"
        with open(tmp, "w") as f:
            f.write(text)
        os.replace(tmp, path)
        _last_written[path] = text


def flush_all():
    global _dirty
    if not _dirty:
        return
    _dirty = False
    _write_texts(_snapshot())


async def flush_loop():
    global _dirty
    while True:
        await asyncio.sleep(15)
        if not _dirty:
            continue
        _dirty = False
        try:
            await asyncio.to_thread(_write_texts, _snapshot())      # disk writes don't block the bot
        except Exception:
            traceback.print_exc()
            mark_dirty()


mark_dirty()
flush_all()          # first run: creates settings.json, economy.json and moderation.json right away


DEFAULT_GCFG = {
    "log_channel": None, "whitelist": [], "whitelist_roles": [], "prefix": ".",
    "welcome_channel": None, "welcome_msg": "Welcome {mention} to {server}! 🎉",
    "goodbye_channel": None, "goodbye_msg": "{user} has left the server.",
    "autorole": None, "verify_role": None, "unverified_role": None, "verify_channel": None,
    "verify_msg": "Click below to verify and get access to the server.",
    "filters": {"spam": False, "link": False, "mention": False},
    "economy": {}, "shop": {}, "ntc": {},
    "level_channel": None, "level_msg": "🎉 {mention} just reached **level {level}**!",
    "execute_role": None, "msg_days": {}, "mod_roles": [], "admin_roles": [], "cc_roles": [], "ccm_roles": [], "strikes": {},
    "role_sec": "normal", "role_sec_roles": [], "role_sec_warn": True, "role_sec_revert": True,
    "role_sec_reason": "Trying to add or remove role from !user",
    "sec_level": "low", "sec_strip": 3, "sec_stripped": {}, "cmd_perms": {},
}


def gcfg(gid):
    g = cfg.setdefault(str(gid), json.loads(json.dumps(DEFAULT_GCFG)))
    for k, v in DEFAULT_GCFG.items():
        g.setdefault(k, json.loads(json.dumps(v)) if isinstance(v, (dict, list)) else v)
    return g


def eco(gid, uid):
    e = gcfg(gid)["economy"].setdefault(str(uid), {})
    e.setdefault("bal", 0)
    e.setdefault("xp", 0)
    e.setdefault("last_daily", 0)
    e.setdefault("last_work", 0)
    e.setdefault("bank", 0)       # safe from .rob
    e.setdefault("streak", 0)     # daily streak
    e.setdefault("inv", {})       # inventory {item: qty}
    e.setdefault("mt", 0)      # total messages sent (since tracking started)
    e.setdefault("md", {})     # messages per day: {"2026-11-06": 12, ...}
    return e


def get_prefix(bot, message):
    if message.guild:
        return gcfg(message.guild.id)["prefix"]
    return "."


intents = discord.Intents.default()
intents.members = True
intents.message_content = True
bot = commands.Bot(command_prefix=get_prefix, intents=intents, help_command=None, case_insensitive=True,
                   allowed_mentions=discord.AllowedMentions(everyone=False, roles=False, users=True))


# ---------- Prefix-command helper ----------
# Lets a command be written once as `async def x(i, ...)` and run as a "." prefix command.
def _msg_kwargs(ctx, kw):
    kw = dict(kw)
    eph = kw.pop("ephemeral", False)
    if ctx.interaction:
        if eph:
            kw["ephemeral"] = True
    elif eph:                           # prefix commands can't be private, so tidy up instead
        kw.setdefault("delete_after", 15)
    return kw


class _PResponse:
    def __init__(self, ctx):
        self._ctx, self._done = ctx, False

    def is_done(self):
        return self._done

    async def defer(self, **kw):
        if self._done:
            return
        self._done = True
        try:
            await self._ctx.defer(ephemeral=bool(kw.get("ephemeral")))
        except discord.HTTPException:
            pass

    async def send_message(self, content=None, **kw):
        self._done = True
        return await self._ctx.send(content, **_msg_kwargs(self._ctx, kw))


class _PFollowup:
    def __init__(self, ctx):
        self._ctx = ctx

    async def send(self, content=None, **kw):
        return await self._ctx.send(content, **_msg_kwargs(self._ctx, kw))


class PI:
    """Looks like an Interaction to the command bodies, but wraps a Context (prefix OR slash)."""

    def __init__(self, ctx):
        self.ctx, self.user, self.guild = ctx, ctx.author, ctx.guild
        self.channel, self.channel_id = ctx.channel, ctx.channel.id
        self.guild_id = ctx.guild.id if ctx.guild else None
        self.client, self.prefix = ctx.bot, ctx.clean_prefix
        self.interaction = ctx.interaction
        self.response, self.followup = _PResponse(ctx), _PFollowup(ctx)


def pcmd(name, cat, aliases=()):
    """Registers a HYBRID command: works as `.name` AND as `/name`."""
    def deco(fn):
        doc = (inspect.getdoc(fn) or f"{name} command").strip().splitlines()[0][:100]

        @functools.wraps(fn)
        async def wrapper(ctx, *args, **kwargs):
            await fn(PI(ctx), *args, **kwargs)
        if cat == "moderation":      # staff commands: prefix only, no slash
            return bot.command(name=name, aliases=list(aliases), help=doc, extras={"cat": cat})(wrapper)
        return bot.hybrid_command(name=name, aliases=list(aliases), description=doc,
                                  extras={"cat": cat})(wrapper)
    return deco


# ---------- Channel blocks (/ntc) + error handling ----------
class ChannelBlocked(commands.CheckFailure):
    pass


@bot.check
async def ntc_check(ctx):
    if not ctx.guild:
        raise commands.NoPrivateMessage()
    if not ctx.command:
        return True
    cmd = ctx.command
    while cmd.parent:
        cmd = cmd.parent
    blocked = gcfg(ctx.guild.id)["ntc"].get(str(ctx.channel.id), [])
    if cmd.extras.get("cat") in blocked:
        raise ChannelBlocked()
    if not can_use_command(ctx.guild, ctx.author, ctx.command):
        raise CommandBlocked()
    return True


@bot.event
async def on_command_error(ctx, error):
    if isinstance(error, (commands.CommandNotFound, ChannelBlocked, commands.NoPrivateMessage)):
        return
    if isinstance(error, commands.CommandInvokeError):
        error = error.original
    usage = f"`{ctx.clean_prefix}{ctx.command.qualified_name} {ctx.command.signature}`" if ctx.command else ""
    if isinstance(error, commands.MissingPermissions):
        msg = "You don't have permission to use that."
    elif isinstance(error, commands.MissingRequiredArgument):
        msg = f"Missing `{error.param.name}`. Usage: {usage}"
    elif isinstance(error, commands.BadArgument):
        msg = f"I couldn't understand that ({error}). Usage: {usage}"
    elif isinstance(error, commands.CommandOnCooldown):
        msg = f"Slow down! Try again in {error.retry_after:.0f}s."
    elif isinstance(error, commands.TooManyArguments):
        msg = f"Too many arguments. Usage: {usage}"
    elif isinstance(error, discord.Forbidden):
        msg = "I don't have permission to do that (check my role and permissions)."
    elif isinstance(error, CommandBlocked):
        msg = "🔒 You're not allowed to use this command (a server admin restricted it)."
    elif isinstance(error, commands.CheckFailure):
        msg = "You can't use that here."
    else:
        traceback.print_exception(type(error), error, error.__traceback__)
        msg = f"Something went wrong running that command: `{type(error).__name__}: {str(error)[:150]}`"
        if ctx.guild:
            await log(ctx.guild, "⚠️ Command error", f"`{ctx.message.content[:200]}` by {ctx.author.mention}\n"
                                                    f"`{type(error).__name__}: {str(error)[:500]}`", discord.Color.orange())
    try:
        if ctx.interaction:
            await ctx.send(msg, ephemeral=True)
        else:
            await ctx.send(msg, delete_after=15)
    except discord.HTTPException:
        pass


@bot.tree.error
async def on_app_command_error(i: discord.Interaction, error):
    """Slash commands: always answer, so Discord never just shows 'The application did not respond'."""
    if isinstance(error, app_commands.CommandInvokeError):
        error = error.original
    traceback.print_exception(type(error), error, error.__traceback__)
    msg = ("You don't have permission to use that." if isinstance(error, app_commands.CheckFailure)
           else f"Something went wrong: `{type(error).__name__}: {str(error)[:150]}`")
    try:
        if i.response.is_done():
            await i.followup.send(msg, ephemeral=True)
        else:
            await i.response.send_message(msg, ephemeral=True)
    except discord.HTTPException:
        pass


# ---------- Logging ----------
async def log(guild, title, desc, color=discord.Color.blurple()):
    ch_id = gcfg(guild.id)["log_channel"]
    ch = guild.get_channel(ch_id) if ch_id else None
    if ch:
        try:
            await ch.send(embed=discord.Embed(
                title=title, description=desc[:4000], color=color,
                timestamp=discord.utils.utcnow()))
        except discord.HTTPException:
            pass


snipes = collections.defaultdict(lambda: collections.deque(maxlen=5))


@bot.event
async def on_message_delete(m):
    if m.guild and not m.author.bot:
        snipes[m.channel.id].appendleft({
            "author": str(m.author), "avatar": m.author.display_avatar.url,
            "content": m.content or "*no text*", "time": discord.utils.utcnow()})
        ml_add(m.guild.id, m.author.id, "deleted",
               {"t": int(time.time()), "ch": m.channel.id, "text": (m.content or "*no text*")[:300]},
               "deleted_n")
        await log(m.guild, "🗑️ Message deleted",
                  f"**Author:** {m.author.mention}\n**Channel:** {m.channel.mention}\n{m.content or '*no text*'}",
                  discord.Color.red())


@bot.event
async def on_message_edit(before, after):
    if after.guild and not after.author.bot and before.content != after.content:
        await log(after.guild, "✏️ Message edited",
                  f"**Author:** {after.author.mention}\n**Channel:** {after.channel.mention}\n"
                  f"**Before:** {before.content}\n**After:** {after.content}",
                  discord.Color.orange())


@bot.event
async def on_member_remove(m):
    await log(m.guild, "👋 Member left", f"{m} ({m.id})", discord.Color.greyple())
    await send_greeting("goodbye", m, m.guild)
    await nuke_check(m.guild, discord.AuditLogAction.kick, "kicks")


@bot.event
async def on_member_ban(guild, user):
    await log(guild, "🔨 Member banned", f"{user} ({user.id})", discord.Color.dark_red())
    await nuke_check(guild, discord.AuditLogAction.ban, "bans")


@bot.event
async def on_guild_channel_create(ch):
    await log(ch.guild, "📁 Channel created", f"{ch.mention} ({ch.name})", discord.Color.green())
    gc_ = gcfg(ch.guild.id)
    unv = ch.guild.get_role(gc_["unverified_role"]) if gc_.get("unverified_role") else None
    if unv and ch.id != gc_.get("verify_channel"):
        try:
            await ch.set_permissions(unv, overwrite=discord.PermissionOverwrite(view_channel=False),
                                     reason="Unverified: hidden until verified")
        except discord.HTTPException:
            pass
    await nuke_check(ch.guild, discord.AuditLogAction.channel_create, "channel creates", creating=True)


@bot.event
async def on_guild_channel_delete(ch):
    await log(ch.guild, "📁 Channel deleted", f"#{ch.name}", discord.Color.red())
    await nuke_check(ch.guild, discord.AuditLogAction.channel_delete, "channel deletes")


@bot.event
async def on_guild_role_create(r):
    await log(r.guild, "🎭 Role created", f"{r.name}", discord.Color.green())
    await nuke_check(r.guild, discord.AuditLogAction.role_create, "role creates", creating=True)


@bot.event
async def on_guild_role_delete(r):
    await log(r.guild, "🎭 Role deleted", f"{r.name}", discord.Color.red())
    await nuke_check(r.guild, discord.AuditLogAction.role_delete, "role deletes")


# ====================================================================
# BOT OWNER  +  SECURITY LEVELS (Low / Medium / Strict)  +  COMMAND PERMISSIONS
# ====================================================================
# Bot owner = the person who owns the bot in the Discord Developer Portal (found automatically).
# You can add more in .env:  OWNER_IDS=123456789012345678,987654321098765432
DEFAULT_OWNER_IDS = {1400119019700490290}        # always bot owners (add more in .env with OWNER_IDS=...)
OWNER_IDS = DEFAULT_OWNER_IDS | {int(x) for x in re.findall(r"\d{15,21}", os.getenv("OWNER_IDS", ""))}


def owner_ids():
    ids = set(OWNER_IDS)
    ids |= set(getattr(bot, "owner_ids", None) or [])
    if getattr(bot, "owner_id", None):
        ids.add(bot.owner_id)
    return ids


async def is_bot_owner(user):
    if user.id in OWNER_IDS:
        return True
    try:
        return await bot.is_owner(user)
    except Exception:
        return user.id in owner_ids()


def staff_level(guild, member):
    """'owner' (server/bot owner), 'admin' (admin role or Administrator), 'mod' (mod role) or None."""
    if member.id == guild.owner_id or member.id in owner_ids():
        return "owner"
    gc = gcfg(guild.id)
    mine = {r.id for r in member.roles}
    if member.guild_permissions.administrator or mine & set(gc["admin_roles"]):
        return "admin"
    if mine & set(gc["mod_roles"]):
        return "mod"
    return None


def _owner_has_permissions(**perms):
    """Like commands.has_permissions, but staff roles count: owners/admins always pass, mods pass
    everything except Administrator-only commands. Before any staff role is set, Discord permissions decide."""
    async def predicate(ctx):
        if not ctx.guild:
            raise commands.NoPrivateMessage()
        lvl = staff_level(ctx.guild, ctx.author)
        if lvl in ("owner", "admin") or (lvl == "mod" and not perms.get("administrator")):
            return True
        gc = gcfg(ctx.guild.id)
        if not (gc["mod_roles"] or gc["admin_roles"]):
            missing = [n for n, v in perms.items() if getattr(ctx.permissions, n) != v]
            if not missing:
                return True
            raise commands.MissingPermissions(missing)
        raise commands.MissingPermissions(list(perms))
    return commands.check(predicate)


commands.has_permissions = _owner_has_permissions


def is_trusted(guild, uid):
    """Never punished by the security system: server owner, this bot, bot owner, anyone with a whitelisted ROLE."""
    if uid in (guild.owner_id, getattr(bot.user, "id", None)) or uid in owner_ids():
        return True
    m = guild.get_member(uid)
    return bool(m and {r.id for r in m.roles} & set(gcfg(guild.id)["whitelist_roles"]))


STAFF_PERMS = ("administrator", "manage_guild", "manage_roles", "manage_channels", "manage_webhooks",
               "ban_members", "kick_members", "manage_messages", "moderate_members")

# What each level does. Edit the numbers here if you want it stricter/looser.
SEC_LEVELS = {
    "low": dict(
        label="🟢 Low", strip=None, warn=False, perm_guard=False, bot_guard=False, role_rule=None,
        nuke_limit=None, nuke_window=None, create_limit=None, create_window=10,
        raid_factor=1.0, raid_lock_mult=1, raid_ban=False, young_days=0,
        force=(), spam_count=None, spam_seconds=None, mention_limit=None, spam_timeout=0,
        staff_exempt=True, dupes=False),
    "medium": dict(
        label="🟠 Medium", strip="staff", warn=True, perm_guard=True, bot_guard=True, role_rule="high",
        nuke_limit=3, nuke_window=15, create_limit=5, create_window=10,
        raid_factor=0.7, raid_lock_mult=2, raid_ban=False, young_days=0,
        force=("spam", "mention"), spam_count=7, spam_seconds=5, mention_limit=6, spam_timeout=2,
        staff_exempt=True, dupes=False),
    "strict": dict(
        label="🔴 Strict", strip="top", warn=True, perm_guard=True, bot_guard=True, role_rule="strict",
        nuke_limit=2, nuke_window=20, create_limit=3, create_window=10,
        raid_factor=0.5, raid_lock_mult=3, raid_ban=True, young_days=1,
        force=("spam", "mention", "invite"), spam_count=6, spam_seconds=5, mention_limit=5, spam_timeout=10,
        staff_exempt=True, dupes=True),
}


def sec_of(guild_or_id):
    gid = getattr(guild_or_id, "id", guild_or_id)
    return SEC_LEVELS.get(gcfg(gid)["sec_level"], SEC_LEVELS["low"])


_offences = collections.defaultdict(list)


async def strip_roles(guild, member, how, reason, n=3):
    """Remove 'staff' roles (mod-power roles) or the member's top N roles. Saved so /security restore can undo."""
    me = guild.me
    cand = [r for r in member.roles if not r.is_default() and not r.managed and r.position < me.top_role.position]
    if how == "staff":
        cand = [r for r in cand if any(getattr(r.permissions, p) for p in STAFF_PERMS)]
    else:
        cand = sorted(cand, key=lambda r: r.position, reverse=True)[:n]
    if not cand:
        return []
    try:
        await member.remove_roles(*cand, reason=f"Security: {reason}"[:400])
    except discord.HTTPException:
        return []
    rec = gcfg(guild.id)["sec_stripped"].setdefault(str(member.id), {"roles": [], "t": 0, "why": ""})
    rec["roles"] = list(dict.fromkeys(rec["roles"] + [r.id for r in cand]))
    rec["t"], rec["why"] = int(time.time()), reason[:200]
    save_cfg()
    return cand


async def sec_punish(guild, member, reason, warn=True):
    """Level-based punishment. Medium: warn + mods lose their staff roles. Strict: warn + EVERYONE
    (admins too) loses their top 3-5 roles (5 on a repeat within 24h). Returns a text for the log."""
    gc = gcfg(guild.id)
    S = sec_of(guild)
    if member is None or member.bot or is_trusted(guild, member.id):
        return ""
    notes = []
    if warn and S["warn"]:
        try:
            notes.append(f"⚠️ warned ({await add_warn(guild, member, reason, bot.user.id)} total)")
        except Exception:
            traceback.print_exc()
    removed = []
    if S["strip"] == "staff" and not member.guild_permissions.administrator:
        removed = await strip_roles(guild, member, "staff", reason)
    elif S["strip"] == "top":
        now = time.time()
        key = (guild.id, member.id)
        _offences[key] = [t for t in _offences[key] if now - t < 86400] + [now]
        n = 5 if len(_offences[key]) > 1 else min(5, max(3, int(gc["sec_strip"])))
        removed = await strip_roles(guild, member, "top", reason, n)
        if not removed:
            notes.append("❗ couldn't remove roles — move MY role higher than theirs")
    if removed:
        notes.append("🔻 lost roles: " + ", ".join(r.name for r in removed))
    return "\n".join(notes)


# ---------- command permissions: who can use / see each command ----------
class CommandBlocked(commands.CheckFailure):
    pass


def can_use_command(guild, member, cmd):
    if member.id == guild.owner_id or member.id in owner_ids():
        return True
    rules = gcfg(guild.id)["cmd_perms"]
    root = cmd
    while root.parent:
        root = root.parent
    mine = {r.id for r in member.roles}
    allow = None
    old = {v: k for k, v in RENAMED.items()}.get(root.name)
    for key in (f"cmd:{root.name}", f"cmd:{old}", f"cat:{root.extras.get('cat')}"):      # command rule beats category rule
        rule = rules.get(key)
        if not rule:
            continue
        if mine & set(rule.get("deny", [])):
            return False
        if allow is None and rule.get("allow"):
            allow = set(rule["allow"])
    return allow is None or bool(mine & allow)


def resolve_target(text):
    t = text.strip().lower().lstrip("./")
    if t in CAT_LABELS:
        return f"cat:{t}", CAT_LABELS[t]
    c = bot.get_command(t)
    if c:
        root = c
        while root.parent:
            root = root.parent
        return f"cmd:{root.name}", f"`{root.name}`"
    return None, None


async def target_autocomplete(i: discord.Interaction, current: str):
    cur = current.lower().lstrip("./")
    names = list(CAT_LABELS) + sorted(c.name for c in bot.commands)
    return [app_commands.Choice(name=("📁 " if n in CAT_LABELS else "") + n, value=n)
            for n in names if cur in n][:25]


def _is_admin_user(i):
    return i.user.guild_permissions.administrator or i.user.id in owner_ids()


cmdperm_group = app_commands.Group(name="cmdperm", description="Choose who can use (and see) each command",
                                   guild_only=True, default_permissions=discord.Permissions(administrator=True))


async def _cp_edit(i, target, role, field, add=True):
    if not _is_admin_user(i):
        return await i.response.send_message("Admins only.", ephemeral=True)
    key, label = resolve_target(target)
    if not key:
        return await i.response.send_message("I don't know that command or category. Use the suggestions.",
                                              ephemeral=True)
    if role.is_default():
        return await i.response.send_message("Pick a real role, not @everyone. (To open a command to everyone, "
                                              "use `/cmdperm reset`.)", ephemeral=True)
    rule = gcfg(i.guild.id)["cmd_perms"].setdefault(key, {"allow": [], "deny": []})
    lst = rule.setdefault(field, [])
    if add and role.id not in lst:
        lst.append(role.id)
    if not add and role.id in lst:
        lst.remove(role.id)
    if not rule.get("allow") and not rule.get("deny"):
        gcfg(i.guild.id)["cmd_perms"].pop(key, None)
    save_cfg()
    verb = {("allow", True): "can now use", ("deny", True): "can NOT use", ("allow", False): "removed from allow list of",
            ("deny", False): "removed from deny list of"}[(field, add)]
    await i.response.send_message(f"✅ {role.mention} {verb} {label}.", ephemeral=True,
                                  allowed_mentions=discord.AllowedMentions.none())


@cmdperm_group.command(name="allow", description="ONLY these roles can use a command/category (add more roles to widen)")
@app_commands.autocomplete(target=target_autocomplete)
@app_commands.describe(target="A command (e.g. warn) or category (e.g. moderation)", role="Role to allow")
async def cp_allow(i: discord.Interaction, target: str, role: discord.Role):
    await _cp_edit(i, target, role, "allow", True)


@cmdperm_group.command(name="deny", description="This role can NOT use a command/category (beats allow)")
@app_commands.autocomplete(target=target_autocomplete)
async def cp_deny(i: discord.Interaction, target: str, role: discord.Role):
    await _cp_edit(i, target, role, "deny", True)


@cmdperm_group.command(name="remove", description="Take a role out of a command's allow/deny lists")
@app_commands.autocomplete(target=target_autocomplete)
async def cp_remove(i: discord.Interaction, target: str, role: discord.Role):
    if not _is_admin_user(i):
        return await i.response.send_message("Admins only.", ephemeral=True)
    key, label = resolve_target(target)
    rule = gcfg(i.guild.id)["cmd_perms"].get(key or "")
    if not rule or not (role.id in rule.get("allow", []) or role.id in rule.get("deny", [])):
        return await i.response.send_message("That role isn't in this command's lists.", ephemeral=True)
    for f in ("allow", "deny"):
        if role.id in rule.get(f, []):
            rule[f].remove(role.id)
    if not rule.get("allow") and not rule.get("deny"):
        gcfg(i.guild.id)["cmd_perms"].pop(key, None)
    save_cfg()
    await i.response.send_message(f"✅ Removed {role.mention} from {label}.", ephemeral=True,
                                  allowed_mentions=discord.AllowedMentions.none())


@cmdperm_group.command(name="reset", description="Back to default (everyone who has the Discord permission)")
@app_commands.autocomplete(target=target_autocomplete)
async def cp_reset(i: discord.Interaction, target: str):
    if not _is_admin_user(i):
        return await i.response.send_message("Admins only.", ephemeral=True)
    key, label = resolve_target(target)
    if not key or gcfg(i.guild.id)["cmd_perms"].pop(key, None) is None:
        return await i.response.send_message("Nothing to reset there.", ephemeral=True)
    save_cfg()
    await i.response.send_message(f"♻️ Reset {label} to default.", ephemeral=True)


@cmdperm_group.command(name="list", description="Show every custom command rule")
async def cp_list(i: discord.Interaction):
    rules = gcfg(i.guild.id)["cmd_perms"]
    if not rules:
        return await i.response.send_message("No custom rules. Everyone follows normal Discord permissions.",
                                              ephemeral=True)
    lines = []
    for key, r in sorted(rules.items()):
        kind, name = key.split(":", 1)
        a = " ".join(f"<@&{x}>" for x in r.get("allow", []))
        d = " ".join(f"<@&{x}>" for x in r.get("deny", []))
        lines.append(f"{'📁' if kind == 'cat' else '🔹'} **{name}**" + (f"\n  ✅ only: {a}" if a else "")
                     + (f"\n  🚫 blocked: {d}" if d else ""))
    await i.response.send_message("\n".join(lines)[:3900], ephemeral=True,
                                  allowed_mentions=discord.AllowedMentions.none())


@cmdperm_group.command(name="check", description="Can this member use this command? (and see it in /help)")
@app_commands.autocomplete(command=target_autocomplete)
async def cp_check(i: discord.Interaction, command: str, member: discord.Member):
    c = bot.get_command(command.lower().lstrip("./"))
    if not c:
        return await i.response.send_message("Unknown command.", ephemeral=True)
    ok = can_use_command(i.guild, member, c)
    await i.response.send_message(f"{'✅' if ok else '🚫'} {member.display_name} "
                                  f"{'can' if ok else 'can NOT'} use `{c.qualified_name}` "
                                  f"(on top of the usual Discord permissions).", ephemeral=True)


bot.tree.add_command(cmdperm_group)


# ---------- /security ----------
def sec_embed(guild):
    gc = gcfg(guild.id)
    lvl = gc["sec_level"]
    e = discord.Embed(title="🛡️ Security level", color=discord.Color.red() if lvl == "strict" else
                      discord.Color.orange() if lvl == "medium" else discord.Color.green())
    e.description = f"Current: **{SEC_LEVELS[lvl]['label']}**  •  Strip count (strict): **{gc['sec_strip']}** roles"
    e.add_field(name="🟢 Low (default)", inline=False, value=(
        "Anti-nuke bans after 3 deletes/kicks/bans in 10s • raid lockdown kicks joiners • "
        "spam/link/mention filters only if you switch them on • role security as you set it in /dashboard."))
    e.add_field(name="🟠 Medium", inline=False, value=(
        "**Mods** who break the rules lose their staff roles **+ get warned** • only admins may give/remove roles • "
        "anti-spam always on (mods exempt) • raid detection 30% faster • unknown bots auto-kicked • "
        "dangerous role-permission edits are undone • mass channel/role creation counted as nuking."))
    e.add_field(name="🔴 Strict (strongest)", inline=False, value=(
        f"**Even admins** lose their **top {gc['sec_strip']}–5 roles + get warned** for unauthorised role changes, "
        "permission edits or bot adds (5 roles on a repeat) • only the owner/whitelisted role/allowed roles may touch roles • "
        "nuke = 2 actions → roles stripped + ban • raid = 50% threshold, 3× lock, raiders BANNED, accounts <1 day old "
        "kicked • spam/mention/invite filters on (mods and admins are exempt) with 10-min timeouts, duplicate-spam detection."))
    e.set_footer(text="Only the server owner / bot owner can change the level. The owner, this bot and .whitelist "
                      "members are never punished. Undo with /security restore.")
    return e


class SecurityView(discord.ui.View):
    def __init__(self, guild):
        super().__init__(timeout=300)
        self.guild = guild
        gc = gcfg(guild.id)
        lv = discord.ui.Select(placeholder="Choose security level...", options=[
            discord.SelectOption(label=SEC_LEVELS[k]["label"].split(" ", 1)[1], value=k, emoji=SEC_LEVELS[k]["label"][0],
                                 default=gc["sec_level"] == k) for k in SEC_LEVELS])
        lv.callback = self.set_level
        st = discord.ui.Select(placeholder="Strict: how many top roles to remove? (3-5)", options=[
            discord.SelectOption(label=f"Remove top {n} roles", value=str(n), default=gc["sec_strip"] == n)
            for n in (3, 4, 5)])
        st.callback = self.set_strip
        self.add_item(lv)
        self.add_item(st)

    async def _owner_only(self, i):
        if i.user.id == self.guild.owner_id or i.user.id in owner_ids():
            return True
        await i.response.send_message("🔒 Only the **server owner** (or bot owner) can change the security level.",
                                      ephemeral=True)
        return False

    async def set_level(self, i):
        if not await self._owner_only(i):
            return
        gcfg(self.guild.id)["sec_level"] = i.data["values"][0]
        save_cfg()
        await log(self.guild, "🛡️ Security level changed",
                  f"{i.user.mention} → {sec_of(self.guild)['label']}", discord.Color.blurple())
        await i.response.edit_message(embed=sec_embed(self.guild), view=SecurityView(self.guild))

    async def set_strip(self, i):
        if not await self._owner_only(i):
            return
        gcfg(self.guild.id)["sec_strip"] = int(i.data["values"][0])
        save_cfg()
        await i.response.edit_message(embed=sec_embed(self.guild), view=SecurityView(self.guild))


security_group = app_commands.Group(name="security", description="Anti-nuke / anti-role / anti-raid / anti-spam level",
                                    guild_only=True, default_permissions=discord.Permissions(administrator=True))


@security_group.command(name="panel", description="See and change the security level (Low / Medium / Strict)")
async def sec_panel(i: discord.Interaction):
    if not _is_admin_user(i):
        return await i.response.send_message("Admins only.", ephemeral=True)
    await i.response.send_message(embed=sec_embed(i.guild), view=SecurityView(i.guild), ephemeral=True)


@security_group.command(name="restore", description="Give back roles the security system removed from someone")
async def sec_restore(i: discord.Interaction, member: discord.Member):
    if i.user.id != i.guild.owner_id and i.user.id not in owner_ids():
        return await i.response.send_message("Only the server owner / bot owner can restore roles.", ephemeral=True)
    rec = gcfg(i.guild.id)["sec_stripped"].get(str(member.id))
    if not rec:
        return await i.response.send_message("Nothing to restore for that member.", ephemeral=True)
    roles = [r for r in (i.guild.get_role(x) for x in rec["roles"]) if r and r.position < i.guild.me.top_role.position]
    try:
        await member.add_roles(*roles, reason=f"Security restore by {i.user}")
    except discord.HTTPException:
        return await i.response.send_message("I couldn't give those roles back (my role is too low?).", ephemeral=True)
    gcfg(i.guild.id)["sec_stripped"].pop(str(member.id), None)
    save_cfg()
    await i.response.send_message(f"✅ Restored {', '.join(r.name for r in roles) or 'nothing'} to {member.mention}",
                                  ephemeral=True, allowed_mentions=discord.AllowedMentions.none())


bot.tree.add_command(security_group)


async def bot_add_guard(guild, new_bot):
    """Medium/Strict: a bot may only be added by the owner / whitelist / bot owner. Returns True if kicked."""
    await asyncio.sleep(1)
    actor_id = None
    try:
        async for entry in guild.audit_logs(limit=5, action=discord.AuditLogAction.bot_add):
            if entry.target and entry.target.id == new_bot.id:
                actor_id = entry.user.id if entry.user else None
                break
    except discord.HTTPException:
        return False
    if not actor_id or is_trusted(guild, actor_id):
        return False
    try:
        await new_bot.kick(reason="Security: bots may only be added by the owner/whitelisted role")
    except discord.HTTPException:
        return False
    note = await sec_punish(guild, guild.get_member(actor_id), f"Added the bot {new_bot} without permission")
    await log(guild, "🤖 Unauthorised bot removed", f"{new_bot.mention} was added by <@{actor_id}> — kicked.\n{note}",
              discord.Color.dark_red())
    return True


@bot.event
async def on_guild_role_update(before, after):
    guild = after.guild
    if not sec_of(guild)["perm_guard"]:
        return
    gained = [p for p in STAFF_PERMS if getattr(after.permissions, p) and not getattr(before.permissions, p)]
    if not gained:
        return
    by, _ = await audit_actor(guild, discord.AuditLogAction.role_update, after.id)
    if not by or is_trusted(guild, by):
        return
    actor = guild.get_member(by)
    if actor is None or actor.bot:
        return
    try:
        await after.edit(permissions=before.permissions, reason="Security: dangerous permission change undone")
    except discord.HTTPException:
        pass
    note = await sec_punish(guild, actor, f"Gave the role {after.name} dangerous permissions ({', '.join(gained)})")
    await log(guild, "🔐 Role permissions reverted",
              f"{actor.mention} added **{', '.join(gained)}** to {after.mention} — undone.\n{note}",
              discord.Color.dark_red())


# ---------- Anti-nuke ----------
actions = collections.defaultdict(list)


_seen_audit = collections.deque(maxlen=300)


async def nuke_check(guild, action, label, creating=False):
    S = sec_of(guild)
    if creating and not S["create_limit"]:
        return                                   # mass-creation is only watched on Medium / Strict
    await asyncio.sleep(1)
    try:
        banned = set()
        async for entry in guild.audit_logs(limit=10, action=action):      # newest first
            age = (discord.utils.utcnow() - entry.created_at).total_seconds()
            user = entry.user
            if age > 10:
                break
            if user is None or entry.id in _seen_audit or user.id in banned:
                continue                    # this exact audit entry was already counted
            _seen_audit.append(entry.id)
            if is_trusted(guild, user.id):
                continue
            if creating:
                limit, window = S["create_limit"], S["create_window"]
            else:
                limit, window = S["nuke_limit"] or NUKE_LIMIT, S["nuke_window"] or NUKE_WINDOW
            key = (guild.id, user.id, "c" if creating else "d")
            now = time.time()
            actions[key] = [t for t in actions[key] if now - t < window] + [now]
            if len(actions[key]) >= limit:
                actions[key].clear()
                banned.add(user.id)
                member = guild.get_member(user.id)
                note = await sec_punish(guild, member, f"Anti-nuke: mass {label}", warn=False) if member else ""
                try:
                    await guild.ban(user, reason=f"Anti-nuke: mass {label}")
                    await log(guild, "🚨 Anti-nuke triggered",
                              f"Banned {user.mention} for mass {label}.\n{note}", discord.Color.dark_red())
                except discord.HTTPException:
                    await log(guild, "🚨 Anti-nuke failed",
                              f"Could not ban {user.mention}. Move my role higher.\n{note}", discord.Color.dark_red())
    except discord.Forbidden:
        pass


# ---------- Anti-raid ----------
joins = collections.defaultdict(collections.deque)
raid_until = {}


@bot.event
async def on_member_join(m):
    g = m.guild
    now = time.time()
    S = sec_of(g)
    d = joins[g.id]
    d.append(now)
    while d and now - d[0] > RAID_WINDOW:
        d.popleft()
    need = max(min(RAID_JOINS, 5), round(RAID_JOINS * S["raid_factor"]))
    if len(d) >= need and raid_until.get(g.id, 0) < now:
        lock = RAID_LOCK_SECONDS * S["raid_lock_mult"]
        raid_until[g.id] = now + lock
        await log(g, "🚨 Raid detected",
                  f"{len(d)} joins in {RAID_WINDOW}s. {'Banning' if S['raid_ban'] else 'Kicking'} new joins "
                  f"for {lock // 60} min.", discord.Color.dark_red())
    if m.bot and S["bot_guard"] and await bot_add_guard(g, m):
        return
    if raid_until.get(g.id, 0) > now:
        try:
            if S["raid_ban"]:
                await m.ban(reason="Anti-raid lockdown")
            else:
                await m.kick(reason="Anti-raid lockdown")
            await log(g, "🛡️ Anti-raid " + ("ban" if S["raid_ban"] else "kick"), f"{m} ({m.id})", discord.Color.red())
        except discord.HTTPException:
            pass
        return
    if S["young_days"] and not m.bot and now - m.created_at.timestamp() < S["young_days"] * 86400:
        try:
            await m.kick(reason=f"Security: account younger than {S['young_days']} day(s)")
            await log(g, "🛡️ Brand-new account kicked", f"{m} ({m.id}) — account created {discord.utils.format_dt(m.created_at, 'R')}",
                      discord.Color.red())
        except discord.HTTPException:
            pass
        return
    await log(g, "✅ Member joined", f"{m.mention} ({m.id})", discord.Color.green())
    gc = gcfg(g.id)
    if gc["autorole"]:
        role = g.get_role(gc["autorole"])
        if role:
            try:
                await m.add_roles(role, reason="Auto-role")
            except discord.HTTPException:
                pass
    if gc.get("unverified_role") and not m.bot:
        role = g.get_role(gc["unverified_role"])
        if role:
            try:
                await m.add_roles(role, reason="Unverified until they verify")
            except discord.HTTPException:
                pass
    await send_greeting("welcome", m, g)


# ---------- Admin commands ----------
@pcmd("setlogs", "moderation")
@commands.has_permissions(moderate_members=True)
async def setlogs(i: discord.Interaction, channel: discord.TextChannel):
    gcfg(i.guild.id)["log_channel"] = channel.id
    save_cfg()
    await i.response.send_message(f"Logs will go to {channel.mention}", ephemeral=True)


@pcmd("whitelist", "moderation")
@commands.has_permissions(administrator=True)
async def whitelist(i: discord.Interaction, action: str = "list", role: Optional[discord.Role] = None):
    """Anti-nuke whitelist by ROLE: .whitelist add/remove @role, or .whitelist list"""
    wl = gcfg(i.guild.id)["whitelist_roles"]
    action = action.lower()
    if action == "list" or role is None:
        txt = " ".join(f"<@&{r}>" for r in wl) or "no roles"
        return await i.response.send_message(f"Whitelisted roles: {txt}\nUse `{i.prefix}whitelist add/remove @role`.")
    if action == "add" and role.id not in wl:
        wl.append(role.id)
    elif action in ("remove", "rm") and role.id in wl:
        wl.remove(role.id)
    elif action not in ("add", "remove", "rm"):
        return await i.response.send_message(f"Use `{i.prefix}whitelist add/remove @role`.")
    save_cfg()
    await i.response.send_message(f"Whitelist {action}: {role.mention}",
                                  allowed_mentions=discord.AllowedMentions.none())


@pcmd("raidmode", "moderation")
@commands.has_permissions(administrator=True)
async def raidmode(i: discord.Interaction, state: str):
    """Turn anti-raid lockdown on or off: .raidmode on/off"""
    on = state.lower() == "on"
    raid_until[i.guild.id] = time.time() + 3600 if on else 0
    await i.response.send_message(f"Raid mode {'on' if on else 'off'}")


# ---------- /message ----------
@bot.tree.command(name="message", description="Send a message as the bot (can ping)")
@app_commands.default_permissions(manage_messages=True)
@app_commands.describe(channel="Where to send", text="What to say",
                       ping="User or role to ping", ping_everyone="Ping @everyone")
async def message(i: discord.Interaction, channel: discord.TextChannel, text: str,
                  ping: Optional[Union[discord.Member, discord.Role]] = None,
                  ping_everyone: bool = False):
    if ping_everyone and not i.user.guild_permissions.mention_everyone:
        return await i.response.send_message("You need the **Mention Everyone** permission to ping @everyone.",
                                              ephemeral=True)
    prefix = ""
    if ping_everyone:
        prefix = "@everyone "
    elif ping:
        prefix = ping.mention + " "
    try:
        await channel.send(prefix + text, allowed_mentions=discord.AllowedMentions(
            users=True, roles=True, everyone=ping_everyone))
    except discord.Forbidden:
        return await i.response.send_message("I can't send in that channel.", ephemeral=True)
    await i.response.send_message(f"Sent in {channel.mention}", ephemeral=True)
    await log(i.guild, "📨 /message used", f"{i.user.mention} -> {channel.mention}\n{text}")


# ---------- Fun & games ----------
MAX_BET = 1_000_000
active_games = set()          # (guild_id, user_id) — one game at a time per person


def parse_amount(text, maximum, minimum=1):
    """'100', '5k', '1.5m', 'half', 'all' -> int or None"""
    t = str(text).strip().lower().replace(",", "")
    if t in ("all", "max"):
        n = maximum
    elif t == "half":
        n = maximum // 2
    else:
        m = re.fullmatch(r"(\d+(?:\.\d+)?)([kmb]?)", t)
        if not m:
            return None
        n = int(float(m.group(1)) * {"": 1, "k": 1_000, "m": 1_000_000, "b": 1_000_000_000}[m.group(2)])
    return n if n >= minimum else None


async def take_bet(i, text, deduct=False, cap=True):
    """Validates a bet against the wallet. Returns the bet (int) or None after telling the user."""
    e = eco(i.guild.id, i.user.id)
    n = parse_amount(text, e["bal"])
    if n is None:
        await i.response.send_message("Enter a bet like `100`, `5k`, `half` or `all`.", ephemeral=True)
        return None
    if n > e["bal"]:
        await i.response.send_message(f"You only have **{e['bal']:,}** coins in your wallet.", ephemeral=True)
        return None
    if cap:
        n = min(n, MAX_BET)
    if deduct:
        e["bal"] -= n
        save_cfg()
    return n


def game_start(i):
    key = (i.guild.id, i.user.id)
    if key in active_games:
        return False
    active_games.add(key)
    return True


def game_end(gid, uid):
    active_games.discard((gid, uid))


@pcmd("dice", "fun", aliases=["roll"])
async def dice(i: discord.Interaction, spec: str = "d6"):
    """Roll dice: /dice 2d6, d20, 3d8+2 or just a number of sides"""
    m = re.fullmatch(r"(\d*)d?(\d+)([+-]\d+)?", spec.replace(" ", "").lower())
    if not m:
        return await i.response.send_message("Try `d20`, `2d6` or `3d8+2`.", ephemeral=True)
    count, sides, mod = int(m.group(1) or 1), int(m.group(2)), int(m.group(3) or 0)
    if not (1 <= count <= 20 and 2 <= sides <= 1000):
        return await i.response.send_message("1-20 dice with 2-1000 sides, please.", ephemeral=True)
    rolls = [random.randint(1, sides) for _ in range(count)]
    total = sum(rolls) + mod
    extra = f" {mod:+d}" if mod else ""
    nat = " 🔥 **MAX ROLL!**" if count == 1 and rolls[0] == sides and sides >= 6 else \
          " 💀 **Critical fail!**" if count == 1 and rolls[0] == 1 and sides >= 6 else ""
    await i.response.send_message(f"🎲 **{count}d{sides}{extra}** → {', '.join(map(str, rolls))}"
                                  f"{' = **' + str(total) + '**' if count > 1 or mod else ''}{nat}"
                                  if count > 1 or mod else f"🎲 d{sides} → **{rolls[0]}**{nat}")


@pcmd("coinflip", "economy", aliases=["cf", "flip"])
async def coinflip(i: discord.Interaction, side: Optional[str] = None, bet: Optional[str] = None):
    """Flip a coin. Optional: pick heads/tails and bet coins, e.g. /cf heads 100"""
    sides = {"h": "Heads", "heads": "Heads", "t": "Tails", "tails": "Tails"}
    pick = sides.get((side or "").lower())
    if side and not pick and bet is None:      # ".cf 100" -> a bet with a random pick
        bet, side = side, None
    elif side and not pick:
        return await i.response.send_message("Pick `heads` or `tails` (or `h` / `t`).", ephemeral=True)
    stake = None
    if bet is not None:
        stake = await take_bet(i, bet)
        if stake is None:
            return
        pick = pick or "Heads"
    result = random.choice(["Heads", "Tails"])
    emoji = "🪙" if result == "Heads" else "🔘"
    if stake is None:
        head = f"{emoji} **{result}!**" + (f" — you called **{pick}**: {'✅ correct' if pick == result else '❌ nope'}"
                                           if pick else "")
        msg = await i.response.send_message("🪙 Flipping...")
        await asyncio.sleep(1)
        return await msg.edit(content=head)
    e = eco(i.guild.id, i.user.id)
    won = pick == result
    e["bal"] += stake if won else -stake
    save_cfg()
    msg = await i.response.send_message("🪙 Flipping...")
    await asyncio.sleep(1)
    await msg.edit(content=f"{emoji} **{result}!** You called **{pick}** — "
                           + (f"🎉 you won **+{stake:,}**!" if won else f"💸 you lost **{stake:,}**.")
                           + f"\nWallet: **{e['bal']:,}**")


EIGHT_BALL = {
    "yes": ["It is certain.", "Without a doubt.", "Yes — definitely.", "You may rely on it.",
            "As I see it, yes.", "Signs point to yes.", "Absolutely!"],
    "maybe": ["Reply hazy, try again.", "Ask again later.", "Better not tell you now.",
              "Cannot predict now.", "Concentrate and ask again."],
    "no": ["Don't count on it.", "My reply is no.", "My sources say no.",
           "Outlook not so good.", "Very doubtful.", "Nope."],
}


@pcmd("8ball", "fun", aliases=["8b"])
async def eightball(i: discord.Interaction, *, question: str):
    """Ask the magic 8-ball a question"""
    kind = random.choices(["yes", "maybe", "no"], [4, 2, 4])[0]
    color = {"yes": discord.Color.green(), "maybe": discord.Color.gold(), "no": discord.Color.red()}[kind]
    e = discord.Embed(title="🎱 Magic 8-Ball", color=color)
    e.add_field(name="Question", value=question[:500], inline=False)
    e.add_field(name="Answer", value=f"**{random.choice(EIGHT_BALL[kind])}**", inline=False)
    await i.response.send_message(embed=e)


class _TimeoutDisable(discord.ui.View):
    """Base view: disables its buttons when it times out."""
    message = None

    async def on_timeout(self):
        for c in self.children:
            c.disabled = True
        if self.message:
            try:
                await self.message.edit(view=self)
            except discord.HTTPException:
                pass


class RPSView(_TimeoutDisable):
    BEATS = {"🪨": "✂️", "✂️": "📄", "📄": "🪨"}

    def __init__(self, uid, bet=0):
        super().__init__(timeout=30)
        self.uid, self.bet = uid, bet
        for em in ("🪨", "📄", "✂️"):
            b = discord.ui.Button(label=em, style=discord.ButtonStyle.primary)
            b.callback = self.make(em)
            self.add_item(b)

    def make(self, mine):
        async def cb(i):
            if i.user.id != self.uid:
                return await i.response.send_message("This isn't your game!", ephemeral=True)
            e = eco(i.guild_id, self.uid)
            if self.bet and e["bal"] < self.bet:
                return await i.response.send_message("You no longer have enough coins for that bet.", ephemeral=True)
            theirs = random.choice(list(self.BEATS))
            if mine == theirs:
                res, delta = "🤝 It's a tie!", 0
            elif self.BEATS[mine] == theirs:
                res, delta = "🎉 You win!", self.bet
            else:
                res, delta = "💀 You lose!", -self.bet
            if delta:
                e["bal"] += delta
                save_cfg()
            money = f"\n{'+' if delta > 0 else ''}{delta:,} coins • wallet **{e['bal']:,}**" if self.bet else ""
            for c in self.children:
                c.disabled = True
            self.stop()
            await i.response.edit_message(content=f"You: {mine}  vs  Bot: {theirs}\n**{res}**{money}", view=self)
        return cb


@pcmd("rps", "fun")
async def rps(i: discord.Interaction, bet: Optional[str] = None):
    """Rock paper scissors vs the bot (optional coin bet)"""
    stake = 0
    if bet is not None:
        stake = await take_bet(i, bet)
        if stake is None:
            return
    v = RPSView(i.user.id, stake)
    v.message = await i.response.send_message(
        "Pick one!" + (f" (betting **{stake:,}** coins)" if stake else ""), view=v)


@pcmd("guess", "fun")
async def guess(i: discord.Interaction):
    """Guess my number (1-50). Fewer tries = more coins"""
    e = eco(i.guild.id, i.user.id)
    wait = 120 - (time.time() - e.get("last_guess", 0))
    if wait > 0:
        return await i.response.send_message(f"⏳ Next round in {int(wait)}s.", ephemeral=True)
    if not game_start(i):
        return await i.response.send_message("Finish your current game first!", ephemeral=True)
    try:
        e["last_guess"] = time.time()
        number, tries = random.randint(1, 50), 5
        await i.response.send_message(f"🔢 {i.user.mention}, I'm thinking of a number **1-50**. "
                                      f"You have **{tries}** tries — type your guess!")

        def check(m):
            return m.author.id == i.user.id and m.channel.id == i.channel_id and m.content.strip().isdigit()
        for left in range(tries, 0, -1):
            try:
                m = await bot.wait_for("message", check=check, timeout=30)
            except asyncio.TimeoutError:
                return await i.channel.send(f"⏰ Time's up! It was **{number}**.")
            g = int(m.content)
            if g == number:
                reward = 20 + left * 25
                e["bal"] += reward
                save_cfg()
                return await i.channel.send(f"🎉 Correct! **{number}** — you win **{reward}** coins!")
            hint = "📈 higher" if g < number else "📉 lower"
            if left > 1:
                await i.channel.send(f"{hint}! ({left - 1} tries left)")
        await i.channel.send(f"💀 Out of tries! It was **{number}**.")
    finally:
        game_end(i.guild.id, i.user.id)


class TTTButton(discord.ui.Button):
    def __init__(self, x, y):
        super().__init__(style=discord.ButtonStyle.secondary, label="\u200b", row=y)
        self.x, self.y = x, y

    async def callback(self, i: discord.Interaction):
        v = self.view
        player = v.players[v.turn]
        if i.user.id != player.id:
            return await i.response.send_message("Not your turn!", ephemeral=True)
        mark = "X" if v.turn == 0 else "O"
        self.label = mark
        self.style = discord.ButtonStyle.danger if mark == "X" else discord.ButtonStyle.success
        self.disabled = True
        v.board[self.y][self.x] = mark
        if v.winner():
            for c in v.children:
                c.disabled = True
            text = f"🏆 {player.mention} wins!"
            v.stop()
        elif all(all(row) for row in v.board):
            for c in v.children:
                c.disabled = True
            text = "🤝 It's a draw!"
            v.stop()
        else:
            v.turn = 1 - v.turn
            text = f"{v.players[v.turn].mention}'s turn ({'X' if v.turn == 0 else 'O'})"
        await i.response.edit_message(content=text, view=v)


class TTTView(_TimeoutDisable):
    def __init__(self, p1, p2):
        super().__init__(timeout=180)
        self.players = [p1, p2]
        self.turn = 0
        self.board = [[None] * 3 for _ in range(3)]
        for y in range(3):
            for x in range(3):
                self.add_item(TTTButton(x, y))

    def winner(self):
        b = self.board
        lines = b + [list(c) for c in zip(*b)] + [
            [b[0][0], b[1][1], b[2][2]], [b[0][2], b[1][1], b[2][0]]]
        for line in lines:
            if line[0] and line[0] == line[1] == line[2]:
                return line[0]
        return None


@pcmd("tictactoe", "fun", aliases=["ttt"])
async def tictactoe(i: discord.Interaction, opponent: discord.Member):
    """Play tic-tac-toe against another member"""
    if opponent.bot or opponent.id == i.user.id:
        return await i.response.send_message("Pick a real opponent!", ephemeral=True)
    v = TTTView(i.user, opponent)
    v.message = await i.response.send_message(
        f"{i.user.mention} (X) vs {opponent.mention} (O)\n{i.user.mention}'s turn (X)", view=v)


# ---- Trivia (first correct answer wins coins) ----
TRIVIA = [
    ("What is the capital of Australia?", "Canberra", ["Sydney", "Melbourne", "Perth"]),
    ("Which is the largest planet in our solar system?", "Jupiter", ["Saturn", "Neptune", "Earth"]),
    ("How many continents are there?", "7", ["5", "6", "8"]),
    ("What is the chemical symbol for gold?", "Au", ["Ag", "Gd", "Go"]),
    ("Who painted the Mona Lisa?", "Leonardo da Vinci", ["Michelangelo", "Raphael", "Van Gogh"]),
    ("Which is the largest ocean?", "Pacific", ["Atlantic", "Indian", "Arctic"]),
    ("What is the hardest natural substance?", "Diamond", ["Quartz", "Steel", "Granite"]),
    ("What is the currency of Japan?", "Yen", ["Won", "Yuan", "Ringgit"]),
    ("How many bits are in a byte?", "8", ["4", "16", "10"]),
    ("What is the capital of Pakistan?", "Islamabad", ["Karachi", "Lahore", "Rawalpindi"]),
    ("Which is the fastest land animal?", "Cheetah", ["Lion", "Horse", "Leopard"]),
    ("Which gas do plants absorb from the air?", "Carbon dioxide", ["Oxygen", "Nitrogen", "Helium"]),
    ("What is 12 × 12?", "144", ["124", "132", "148"]),
    ("Which mountain is the highest above sea level?", "Mount Everest", ["K2", "Kangchenjunga", "Denali"]),
    ("What is the smallest prime number?", "2", ["1", "3", "0"]),
    ("Which planet is called the Red Planet?", "Mars", ["Venus", "Mercury", "Saturn"]),
    ("In which year did World War II end?", "1945", ["1939", "1943", "1950"]),
    ("Which programming language shares its name with a snake?", "Python", ["Java", "Swift", "Rust"]),
    ("How many sides does a hexagon have?", "6", ["5", "7", "8"]),
    ("What is the largest mammal?", "Blue whale", ["African elephant", "Giraffe", "Hippo"]),
    ("What is the square root of 81?", "9", ["7", "8", "11"]),
    ("Who founded Pakistan?", "Muhammad Ali Jinnah", ["Allama Iqbal", "Liaquat Ali Khan", "Sir Syed Ahmad Khan"]),
]


class TriviaView(_TimeoutDisable):
    def __init__(self, gid, correct, options, reward):
        super().__init__(timeout=20)
        self.gid, self.correct, self.reward = gid, correct, reward
        self.tried, self.done = set(), False
        for o in options:
            b = discord.ui.Button(label=o[:80], style=discord.ButtonStyle.primary)
            b.callback = self.make(o, b)
            self.add_item(b)

    def make(self, option, btn):
        async def cb(i):
            if self.done:
                return await i.response.send_message("Too late!", ephemeral=True)
            if i.user.id in self.tried:
                return await i.response.send_message("You already tried this one!", ephemeral=True)
            if option != self.correct:
                self.tried.add(i.user.id)
                return await i.response.send_message("❌ Wrong — you're out for this question.", ephemeral=True)
            self.done = True
            e = eco(self.gid, i.user.id)
            e["bal"] += self.reward
            save_cfg()
            for c in self.children:
                c.disabled = True
                if c.label == self.correct:
                    c.style = discord.ButtonStyle.success
            self.stop()
            await i.response.edit_message(
                content=f"🏆 {i.user.mention} got it first: **{self.correct}** — **+{self.reward}** coins!", view=self)
        return cb

    async def on_timeout(self):
        if not self.done and self.message:
            for c in self.children:
                c.disabled = True
            try:
                await self.message.edit(content=f"⏰ Time's up! The answer was **{self.correct}**.", view=self)
            except discord.HTTPException:
                pass


@pcmd("trivia", "fun", aliases=["tr"])
async def trivia(i: discord.Interaction):
    """Trivia! First person to answer correctly wins coins"""
    q, correct, wrong = random.choice(TRIVIA)
    options = wrong + [correct]
    random.shuffle(options)
    reward = random.randint(30, 60)
    v = TriviaView(i.guild.id, correct, options, reward)
    v.message = await i.response.send_message(f"🧠 **{q}**\nFirst correct answer wins **{reward}** coins! (20s)", view=v)


TRUTHS = ["What's your most embarrassing moment?", "What's a secret talent you have?",
          "What's the last lie you told?", "Who was your first crush?",
          "What's your biggest fear?", "What's the weirdest thing you've ever eaten?",
          "What's the most childish thing you still do?", "What's your guilty-pleasure song?",
          "What's the worst gift you ever got?", "Which app do you waste the most time on?",
          "What's something you pretend to like but don't?", "What's the longest you've gone without showering?",
          "What's the dumbest thing you've done for attention?", "Which celebrity would you want as a roommate?",
          "What's the last thing you searched on your phone?"]
DARES = ["Send your last emoji used 10 times.", "Talk in only emojis for the next 5 minutes.",
         "Change your nickname to whatever the next person says.", "Type with your elbows for your next message.",
         "Say something nice about everyone in this chat.", "Send a voice message singing the alphabet.",
         "Use only capital letters for the next 10 minutes.", "Post the 5th photo in your gallery (SFW!).",
         "Speak like a pirate for the next 10 minutes.", "Describe your day using only movie titles.",
         "Write a 2-line poem about the person above you.", "Do 10 push-ups and report back."]
JOKES = ["Why don't programmers like nature? Too many bugs.",
         "Why did the computer go to the doctor? It caught a virus.",
         "I told my computer I needed a break. Now it won't stop sending me Kit-Kat ads.",
         "Why do Java developers wear glasses? Because they can't C#.",
         "There are 10 types of people: those who understand binary and those who don't.",
         "Why was the math book sad? It had too many problems.",
         "What do you call a fake noodle? An impasta.",
         "Why did the scarecrow win an award? He was outstanding in his field.",
         "I'm reading a book about anti-gravity. It's impossible to put down.",
         "Why can't you trust atoms? They make up everything.",
         "What do you call cheese that isn't yours? Nacho cheese.",
         "Why did the bicycle fall over? It was two-tired.",
         "How does a penguin build its house? Igloos it together.",
         "I would tell a UDP joke, but you might not get it.",
         "Why did the developer go broke? He used up all his cache.",
         "What's a computer's favourite snack? Microchips."]
_recent = collections.defaultdict(lambda: collections.deque(maxlen=6))


def pick_fresh(key, pool):
    """Random pick that avoids the last few results."""
    choices = [x for x in pool if x not in _recent[key]] or pool
    pick = random.choice(choices)
    _recent[key].append(pick)
    return pick


@pcmd("truth", "fun", aliases=["t"])
async def truth(i: discord.Interaction):
    """Get a random truth question"""
    e = discord.Embed(title="🫣 Truth", description=pick_fresh("truth", TRUTHS), color=discord.Color.teal())
    await i.response.send_message(f"{i.user.mention}", embed=e)


@pcmd("dare", "fun")
async def dare(i: discord.Interaction):
    """Get a random dare"""
    e = discord.Embed(title="😈 Dare", description=pick_fresh("dare", DARES), color=discord.Color.red())
    await i.response.send_message(f"{i.user.mention}", embed=e)


@pcmd("joke", "fun")
async def joke(i: discord.Interaction):
    """Tell a random joke"""
    await i.response.send_message("😂 " + pick_fresh("joke", JOKES))


@pcmd("choose", "fun", aliases=["pick"])
async def choose(i: discord.Interaction, *, options: str):
    """Pick one thing: /choose pizza, burger | sushi"""
    parts = [p.strip() for p in re.split(r"[|,]|\bor\b", options) if p.strip()]
    if len(parts) < 2:
        return await i.response.send_message("Give me at least 2 options, separated by `,` or `|` or `or`.",
                                             ephemeral=True)
    await i.response.send_message(f"🤔 I choose... **{random.choice(parts)}**!")


SHIP_LINES = [(0, "💔 Yikes. Maybe just friends?"), (20, "😬 Not looking great..."),
              (40, "🙂 There's a little spark."), (60, "😊 Pretty good match!"),
              (80, "😍 Wow, really cute together!"), (95, "💞 Soulmates!! Book the wedding.")]


@pcmd("ship", "fun")
async def ship(i: discord.Interaction, first: discord.Member, second: discord.Member):
    """Check how compatible two members are"""
    seed = "".join(sorted([str(first.id), str(second.id)]))
    pct = random.Random(seed).randint(0, 100)        # same pair = same score
    bar = "❤️" * (pct // 10) + "🖤" * (10 - pct // 10)
    line = [t for lim, t in SHIP_LINES if pct >= lim][-1]
    a, b = first.display_name, second.display_name
    name = a[: max(1, len(a) // 2)] + b[len(b) // 2:]
    e = discord.Embed(title=f"💘 {a} × {b}", description=f"{bar}\n**{pct}%** — {line}",
                      color=discord.Color.from_rgb(255, 105, 180))
    e.set_footer(text=f"Ship name: {name}")
    await i.response.send_message(embed=e)


# ---------- Moderation ----------
def warns(gid):
    return gcfg(gid).setdefault("warns", {})


def can_act(i, target):
    me = i.guild.me
    if target.id in (i.user.id, i.guild.owner_id, me.id):
        return False
    if i.user.id != i.guild.owner_id and i.user.id not in owner_ids() and target.top_role >= i.user.top_role:
        return False
    return target.top_role < me.top_role


DENY = "I can't do that to this member (their role is too high, or it's you/the owner)."


@pcmd("kick", "moderation", aliases=["k"])
@commands.has_permissions(kick_members=True)
async def kick(i: discord.Interaction, member: discord.Member, *, reason: str = "No reason given"):
    if not can_act(i, member):
        return await i.response.send_message(DENY, ephemeral=True)
    await member.kick(reason=f"{i.user}: {reason}")
    await i.response.send_message(f"👢 Kicked **{member}** | {reason}")
    await log(i.guild, "👢 Kick", f"{member} by {i.user.mention}\n{reason}", discord.Color.orange())


@pcmd("ban", "moderation")
@commands.has_permissions(ban_members=True)
async def ban(i: discord.Interaction, member: discord.Member, *, reason: str = "No reason given"):
    if not can_act(i, member):
        return await i.response.send_message(DENY, ephemeral=True)
    await member.ban(reason=f"{i.user}: {reason}")
    await i.response.send_message(f"🔨 Banned **{member}** | {reason}")
    await log(i.guild, "🔨 Ban (command)", f"{member} by {i.user.mention}\n{reason}", discord.Color.dark_red())


@pcmd("unban", "moderation", aliases=["ub"])
@commands.has_permissions(ban_members=True)
async def unban(i: discord.Interaction, user_id: str):
    try:
        await i.guild.unban(discord.Object(id=int(user_id)))
    except (ValueError, discord.NotFound):
        return await i.response.send_message("That ID isn't banned or isn't valid.", ephemeral=True)
    await i.response.send_message(f"✅ Unbanned `{user_id}`")
    await log(i.guild, "✅ Unban", f"`{user_id}` by {i.user.mention}", discord.Color.green())


DUR_UNITS = {"m": 1, "min": 1, "mins": 1, "minute": 1, "minutes": 1,
             "h": 60, "hr": 60, "hrs": 60, "hour": 60, "hours": 60,
             "d": 1440, "day": 1440, "days": 1440}


def parse_duration(text):
    """'30' / '30m' / '2h' / '1d' / '1h30m' -> minutes (1 .. 40320) or None. Bare numbers = minutes."""
    t = str(text).strip().lower().replace(" ", "")
    parts = re.findall(r"(\d+)([a-z]*)", t)
    if not parts or "".join(n + u for n, u in parts) != t:
        return None
    total = 0
    for n, u in parts:
        mult = DUR_UNITS.get(u or "m")
        if mult is None:
            return None
        total += int(n) * mult
    return total if 1 <= total <= 40320 else None


def fmt_minutes(m):
    d, rem = divmod(m, 1440)
    h, mi = divmod(rem, 60)
    return " ".join(x for x in (f"{d}d" if d else "", f"{h}h" if h else "", f"{mi}m" if mi else "") if x)


MOD_MAX_TIMEOUT_MIN = 7 * 24 * 60      # mods: 1 week at most
MOD_WARNS_PER_DAY = 2                  # mods: warnings they may give in 24 hours


async def _do_timeout(i, member, duration, reason):
    # allow "1 h spam" / "30 min spam": unit word glued to the reason
    m = re.match(r"(m|mins?|minutes?|h|hrs?|hours?|d|days?)\b\s*(.*)", reason, re.I | re.S)
    if m and duration.strip().isdigit():
        duration, reason = duration.strip() + m.group(1), m.group(2).strip()
    reason = reason.strip() or "No reason given"
    minutes = parse_duration(duration)
    if minutes is None:
        return await i.response.send_message(
            "Time looks wrong. Use minutes or hours, e.g. `30`, `30m`, `2h`, `1d` (max 28 days).\n"
            f"Example: `{i.prefix}timeout @user 2h spamming`", ephemeral=True)
    if not can_act(i, member):
        return await i.response.send_message(DENY, ephemeral=True)
    if staff_level(i.guild, i.user) == "mod" and minutes > MOD_MAX_TIMEOUT_MIN:
        return await i.response.send_message("Mods can time out for **1 week** at most.", ephemeral=True)
    await member.timeout(datetime.timedelta(minutes=minutes), reason=f"{i.user}: {reason}")
    await i.response.send_message(f"🔇 Timed out **{member}** for **{fmt_minutes(minutes)}** | {reason}")
    await log(i.guild, "🔇 Timeout", f"{member} by {i.user.mention} for {fmt_minutes(minutes)}\n{reason}",
              discord.Color.orange())


@pcmd("to", "moderation", aliases=["timeout", "tmo"])
@commands.has_permissions(moderate_members=True)
async def to_cmd(i: discord.Interaction, member: discord.Member, duration: str, *,
                 reason: str = "No reason given"):
    """Timeout a member. Time = minutes/hours/days: 30, 30m, 2h, 1d"""
    await _do_timeout(i, member, duration, reason)


@pcmd("mute", "moderation", aliases=["m"])
@commands.has_permissions(moderate_members=True)
async def mute_cmd(i: discord.Interaction, member: discord.Member, duration: str, *,
                   reason: str = "No reason given"):
    """Mute (timeout) a member. Same as /to: 30, 30m, 2h, 1d"""
    await _do_timeout(i, member, duration, reason)


@pcmd("untimeout", "moderation", aliases=["unmute", "um"])
@commands.has_permissions(moderate_members=True)
async def untimeout(i: discord.Interaction, member: discord.Member):
    """Remove a member's timeout/mute"""
    if not member.is_timed_out():
        return await i.response.send_message(f"**{member}** isn't muted.", ephemeral=True)
    await member.timeout(None)
    await i.response.send_message(f"🔊 Removed timeout from **{member}**")
    await log(i.guild, "🔊 Timeout removed", f"{member} by {i.user.mention}", discord.Color.green())


_auto_muted = {}      # (guild, member) -> time when the last auto-mute ends


async def add_warn(guild, member, reason, by_id):
    """Add a warning and auto-mute every N recent warnings (escalating). Returns the total warn count."""
    w = warns(guild.id).setdefault(str(member.id), [])
    w.append({"reason": reason, "by": by_id, "time": int(time.time())})
    save_cfg()
    wc = CONF["warns"]
    cutoff = time.time() - 30 * 86400
    n = sum(1 for x in w if x.get("time", 0) >= cutoff)       # warnings older than 30 days stop counting
    if n and n % wc["mute_every"] == 0 and n <= wc["stop_after"] and not member.bot:
        try:
            # default: 5 warns = 3h, 10 = 5h, 15 = 7h ... (see config.json); Discord's maximum is 28 days
            step = n // wc["mute_every"]
            hours = min(wc["first_mute_hours"] + wc["step_hours"] * (step - 1), 672)
            await member.timeout(datetime.timedelta(hours=hours), reason=f"Auto-mute: {n} recent warnings")
            _auto_muted[(guild.id, member.id)] = time.time() + hours * 3600
            await log(guild, "🔇 Auto-mute", f"{member.mention} reached {n} recent warnings, muted {hours}h",
                      discord.Color.dark_orange())
        except discord.HTTPException:
            pass
    return len(w)


@pcmd("warn", "moderation")
@commands.has_permissions(moderate_members=True)
async def warn(i: discord.Interaction, member: discord.Member, *, reason: str = "No reason given"):
    """Warn a member (5 warns = auto-mute)"""
    if member.bot or not can_act(i, member):
        return await i.response.send_message(DENY, ephemeral=True)
    if staff_level(i.guild, i.user) == "mod":
        since = time.time() - 86400
        given = sum(1 for lst in warns(i.guild.id).values() for x in lst
                    if x.get("by") == i.user.id and x.get("time", 0) >= since)
        if given >= MOD_WARNS_PER_DAY:
            return await i.response.send_message(
                f"Mods can give **{MOD_WARNS_PER_DAY} warns per day** and you used them. Ask an admin.",
                ephemeral=True)
    count = await add_warn(i.guild, member, reason, i.user.id)
    await i.response.send_message(f"⚠️ Warned {member.mention} ({count} total) | {reason}")
    await log(i.guild, "⚠️ Warn", f"{member} by {i.user.mention}\n{reason}", discord.Color.yellow())


def is_staff(user):
    p = user.guild_permissions
    return staff_level(user.guild, user) is not None or p.administrator or p.moderate_members


class WarnListView(discord.ui.View):
    PER = 5

    def __init__(self, guild, member, viewer_id, page=0):
        super().__init__(timeout=300)
        self.guild, self.member, self.viewer_id, self.page = guild, member, viewer_id, page
        self.message = None
        self.build()

    def items(self):
        return warns(self.guild.id).get(str(self.member.id), [])

    def pages(self):
        return max(1, -(-len(self.items()) // self.PER))

    def embed(self):
        w = self.items()
        e = discord.Embed(title=f"⚠️ Warnings — {self.member.display_name}",
                          color=discord.Color.orange() if w else discord.Color.green())
        e.set_thumbnail(url=self.member.display_avatar.url)
        if not w:
            e.description = "✅ No warnings."
            return e
        start = self.page * self.PER
        for n in range(start, min(start + self.PER, len(w))):
            x = w[n]
            by = f"<@{x['by']}>" if x.get("by") else "auto"
            e.add_field(name=f"#{n + 1}", value=f"{x['reason'][:300]}\nBy {by} • <t:{x['time']}:R>", inline=False)
        e.set_footer(text=f"{len(w)} total • page {self.page + 1}/{self.pages()} • 🗑 deletes that warning (admins only)")
        return e

    def build(self):
        self.clear_items()
        w = self.items()
        self.page = min(self.page, self.pages() - 1)
        start = self.page * self.PER
        viewer = self.guild.get_member(self.viewer_id)
        can_del = bool(viewer and staff_level(self.guild, viewer) in ("owner", "admin"))     # mods can't unwarn
        if can_del:
            for n in range(start, min(start + self.PER, len(w))):
                b = discord.ui.Button(label=f"🗑 #{n + 1}", style=discord.ButtonStyle.danger, row=0)
                b.callback = self.make_delete(n)
                self.add_item(b)
        if w:
            prev = discord.ui.Button(label="◀", row=1, disabled=self.page == 0)
            nxt = discord.ui.Button(label="▶", row=1, disabled=self.page >= self.pages() - 1)
            prev.callback, nxt.callback = self.go(-1), self.go(1)
            self.add_item(prev)
            self.add_item(nxt)
            if can_del:
                clr = discord.ui.Button(label="Clear all", style=discord.ButtonStyle.danger, row=1)
                clr.callback = self.clear_all
                self.add_item(clr)

    async def interaction_check(self, i):
        if not is_staff(i.user):
            await i.response.send_message("Only mods / admins can manage warnings.", ephemeral=True)
            return False
        return True

    def make_delete(self, n):
        async def cb(i):
            w = self.items()
            if n < len(w):
                gone = w.pop(n)
                if not w:
                    warns(self.guild.id).pop(str(self.member.id), None)
                save_cfg()
                await log(self.guild, "🗑 Warning deleted",
                          f"{self.member} — \"{gone['reason'][:100]}\" removed by {i.user.mention}")
            self.build()
            await i.response.edit_message(embed=self.embed(), view=self)
        return cb

    def go(self, d):
        async def cb(i):
            self.page += d
            self.build()
            await i.response.edit_message(embed=self.embed(), view=self)
        return cb

    async def clear_all(self, i):
        warns(self.guild.id).pop(str(self.member.id), None)
        save_cfg()
        await log(self.guild, "🧽 Warnings cleared", f"{self.member} by {i.user.mention}")
        self.build()
        await i.response.edit_message(embed=self.embed(), view=self)

    async def on_timeout(self):
        for c in self.children:
            c.disabled = True
        if self.message:
            try:
                await self.message.edit(view=self)
            except discord.HTTPException:
                pass


@pcmd("warnlist", "moderation", aliases=["wlist", "warnings", "warns", "wl"])
@commands.has_permissions(moderate_members=True)
async def wlist(i: discord.Interaction, member: discord.Member):
    """Show a member's warnings with delete buttons (mods only)"""
    v = WarnListView(i.guild, member, i.user.id)
    v.message = await i.response.send_message(embed=v.embed(), view=v)


@pcmd("unw", "moderation", aliases=["unwarn", "cwarn", "cw", "clearwarns"])
@commands.has_permissions(moderate_members=True)
async def cwarn(i: discord.Interaction, member: discord.Member, number: Optional[int] = None):
    """Remove a member's warnings (admins only): .unwarn @user [number]"""
    if staff_level(i.guild, i.user) == "mod":
        return await i.response.send_message("Only admins can remove warnings.", ephemeral=True)
    w = warns(i.guild.id).get(str(member.id), [])
    if not w:
        return await i.response.send_message(f"**{member}** has no warnings.", ephemeral=True)
    if number is not None:
        if not 1 <= number <= len(w):
            return await i.response.send_message(f"Pick a warning number 1-{len(w)}.", ephemeral=True)
        w.pop(number - 1)
        if not w:
            warns(i.guild.id).pop(str(member.id), None)
        save_cfg()
        msg = f"🧽 Deleted warning #{number} of **{member}** ({len(w)} left)"
    else:
        warns(i.guild.id).pop(str(member.id), None)
        save_cfg()
        msg = f"🧽 Cleared all warnings for **{member}**"
    await i.response.send_message(msg)
    await log(i.guild, "🧽 Warnings cleared", f"{member} by {i.user.mention}")


@pcmd("purge", "moderation", aliases=["clear"])
@commands.has_permissions(manage_messages=True)
async def purge(i: discord.Interaction, amount: commands.Range[int, 1, 100]):
    """Delete the last N messages in this channel"""
    await i.response.defer(ephemeral=True)
    extra = 0 if i.interaction else 1          # +1 = the command message itself (prefix only)
    deleted = await i.channel.purge(limit=amount + extra)
    count = max(len(deleted) - extra, 0)
    await i.followup.send(f"🧹 Deleted {count} messages.", ephemeral=True)
    await log(i.guild, "🧹 Purge", f"{i.user.mention} deleted {count} in {i.channel.mention}")


@pcmd("slowmode", "moderation", aliases=["sm"])
@commands.has_permissions(manage_channels=True)
async def slowmode(i: discord.Interaction, seconds: commands.Range[int, 0, 21600],
                   channel: Optional[discord.TextChannel] = None):
    channel = channel or i.channel
    await channel.edit(slowmode_delay=seconds)
    await i.response.send_message(f"🐌 Slowmode in {channel.mention}: **{seconds}s**")


@pcmd("lock", "moderation")
@commands.has_permissions(manage_channels=True)
async def lock(i: discord.Interaction, channel: Optional[discord.TextChannel] = None):
    channel = channel or i.channel
    ow = channel.overwrites_for(i.guild.default_role)
    ow.send_messages = False
    await channel.set_permissions(i.guild.default_role, overwrite=ow)
    await i.response.send_message(f"🔒 Locked {channel.mention}")
    await log(i.guild, "🔒 Channel locked", f"{channel.mention} by {i.user.mention}", discord.Color.orange())


@pcmd("unlock", "moderation", aliases=["ul"])
@commands.has_permissions(manage_channels=True)
async def unlock(i: discord.Interaction, channel: Optional[discord.TextChannel] = None):
    channel = channel or i.channel
    ow = channel.overwrites_for(i.guild.default_role)
    ow.send_messages = None
    await channel.set_permissions(i.guild.default_role, overwrite=ow)
    await i.response.send_message(f"🔓 Unlocked {channel.mention}")
    await log(i.guild, "🔓 Channel unlocked", f"{channel.mention} by {i.user.mention}", discord.Color.green())


# ---------- Role dropdown panel ----------
DANGEROUS = discord.Permissions(
    administrator=True, manage_guild=True, manage_roles=True, manage_channels=True,
    kick_members=True, ban_members=True, moderate_members=True, manage_messages=True,
    mention_everyone=True, manage_webhooks=True).value


def role_problem(guild, role, strict=False):
    """Returns a message if this role can't be handed out by the bot, else None."""
    if role is None:
        return "That role no longer exists."
    if role.is_default() or role.managed:
        return f"{role.name}: that's a system/bot role and can't be handed out."
    if role >= guild.me.top_role:
        return f"{role.name}: that role is above mine — move my role higher in Server Settings → Roles."
    if strict and role.permissions.value & DANGEROUS:
        return f"{role.name}: has admin/mod permissions, so it can't go in a public panel."
    return None


async def toggle_panel_roles(i, panel_ids, wanted_ids, mode):
    """Click a role = get it, click again = remove it. In 'single' mode picking one swaps out the others."""
    member = i.user
    add, remove = [], []
    for rid in wanted_ids:
        role = i.guild.get_role(rid)
        if role is None or role.permissions.value & DANGEROUS:
            continue
        (remove if role in member.roles else add).append(role)
    if mode == "single" and add:
        keep = {r.id for r in add}
        for rid in panel_ids:
            role = i.guild.get_role(rid)
            if role and role in member.roles and role.id not in keep and role not in remove:
                remove.append(role)
    try:
        if add:
            await member.add_roles(*add, reason="Role panel")
        if remove:
            await member.remove_roles(*remove, reason="Role panel")
    except discord.Forbidden:
        return await i.response.send_message(
            "I can't give those roles. Ask an admin to move my role higher.", ephemeral=True)
    parts = []
    if add:
        parts.append("✅ Added: " + ", ".join(r.mention for r in add))
    if remove:
        parts.append("❌ Removed: " + ", ".join(r.mention for r in remove))
    await i.response.send_message("\n".join(parts) or "No changes.", ephemeral=True,
                                  allowed_mentions=discord.AllowedMentions.none())


class RoleSelect(discord.ui.Select):
    def __init__(self, roles, mode="multi"):
        # roles = [[role_id, role_name, emoji, description], ...]  (emoji + description are optional)
        options = []
        for r in roles:
            emoji = r[2] if len(r) > 2 and r[2] else None
            desc = r[3][:100] if len(r) > 3 and r[3] else None
            options.append(discord.SelectOption(label=r[1][:100], value=str(r[0]), emoji=emoji, description=desc))
        super().__init__(custom_id="rolepanel", placeholder="Pick a role to get / remove it...",
                         min_values=1, max_values=1 if mode == "single" else len(options), options=options)
        self.mode = mode

    async def callback(self, i: discord.Interaction):
        await toggle_panel_roles(i, [int(o.value) for o in self.options],
                                 [int(v) for v in self.values], self.mode)


class RoleButton(discord.ui.Button):
    def __init__(self, r, mode, panel_ids, row):
        emoji = r[2] if len(r) > 2 and r[2] else None
        super().__init__(label=r[1][:80], emoji=emoji, style=discord.ButtonStyle.secondary,
                         custom_id=f"rp:{r[0]}", row=row)
        self.rid, self.mode, self.panel_ids = int(r[0]), mode, panel_ids

    async def callback(self, i: discord.Interaction):
        await toggle_panel_roles(i, self.panel_ids, [self.rid], self.mode)


class RolePanelView(discord.ui.View):
    def __init__(self, roles, style="dropdown", mode="multi"):
        super().__init__(timeout=None)
        if style == "buttons":
            ids = [int(r[0]) for r in roles]
            for n, r in enumerate(roles[:25]):
                self.add_item(RoleButton(r, mode, ids, row=n // 5))
        else:
            self.add_item(RoleSelect(roles, mode))


def build_panel_embed(title, desc, color, entries, mode):
    lines = [f"{(r[2] if len(r) > 2 and r[2] else '▫️')} <@&{r[0]}>" + (f" — {r[3]}" if len(r) > 3 and r[3] else "")
             for r in entries]
    e = discord.Embed(title=(title or "")[:256] or None,
                      description=(((desc + "\n\n") if desc else "") + "\n".join(lines))[:4000],
                      color=parse_color(color))
    e.set_footer(text="Pick one role — choosing another swaps it." if mode == "single"
                 else "Click a role to get it, click it again to remove it.")
    return e


@bot.tree.command(name="rolepanel", description="Send a message with a dropdown menu to pick roles")
@app_commands.default_permissions(administrator=True)
@app_commands.describe(channel="Where to send the panel", title="Panel title",
                       description="Text shown on the panel",
                       role1="Role 1", role2="Role 2", role3="Role 3", role4="Role 4",
                       role5="Role 5", role6="Role 6", role7="Role 7", role8="Role 8")
async def rolepanel(i: discord.Interaction, channel: discord.TextChannel, title: str, role1: discord.Role,
                    description: str = "Pick your roles from the menu below.",
                    role2: Optional[discord.Role] = None, role3: Optional[discord.Role] = None,
                    role4: Optional[discord.Role] = None, role5: Optional[discord.Role] = None,
                    role6: Optional[discord.Role] = None, role7: Optional[discord.Role] = None,
                    role8: Optional[discord.Role] = None):
    picked = [r for r in (role1, role2, role3, role4, role5, role6, role7, role8) if r]
    roles, skipped = [], []
    for r in picked:
        bad = (r.is_default() or r.managed or r >= i.guild.me.top_role
               or r.permissions.value & DANGEROUS)
        if bad or [r.id, r.name] in roles:
            skipped.append(r.name)
        else:
            roles.append([r.id, r.name])
    if not roles:
        return await i.response.send_message(
            "None of those roles can be used (they must be below my role and have no admin or mod powers).",
            ephemeral=True)
    embed = discord.Embed(title=title, description=description, color=discord.Color.blurple())
    embed.add_field(name="Roles", value="\n".join(f"<@&{rid}>" for rid, _ in roles))
    try:
        msg = await channel.send(embed=embed, view=RolePanelView(roles))
    except discord.Forbidden:
        return await i.response.send_message("I can't send in that channel.", ephemeral=True)
    gcfg(i.guild.id).setdefault("panels", {})[str(msg.id)] = {"channel": channel.id, "roles": roles}
    save_cfg()
    note = f"\nSkipped (too high or too powerful): {', '.join(skipped)}" if skipped else ""
    await i.response.send_message(f"✅ Role panel sent in {channel.mention}{note}", ephemeral=True)
    await log(i.guild, "🎭 Role panel created", f"{i.user.mention} in {channel.mention}: "
              + ", ".join(n for _, n in roles))


# ---------- Prefix ----------
@pcmd("setprefix", "moderation")
@commands.has_permissions(administrator=True)
async def setprefix(i: discord.Interaction, prefix: str):
    if not 1 <= len(prefix) <= 5:
        return await i.response.send_message("Prefix must be 1-5 characters.", ephemeral=True)
    gcfg(i.guild.id)["prefix"] = prefix
    save_cfg()
    await i.response.send_message(f"Prefix set to `{prefix}`", ephemeral=True)


# ---------- Help ----------
CAT_LABELS = {"moderation": "🛡️ Moderation", "economy": "💰 Economy",
              "fun": "🎮 Fun & games", "levels": "📈 Levels & messages", "utility": "🧰 Utility",
              "backup": "💾 Backup", "triggers": "⚡ Triggers"}


@pcmd("help", "utility", aliases=["h", "commands"])
async def help_cmd(i):
    """Show every command"""
    e = discord.Embed(title="📖 Commands", color=discord.Color.blurple(),
                      description=f"Use the prefix, e.g. `{i.prefix}timeout @user 10m`. Settings, staff roles, anti-nuke and anti-raid: `/dashboard`. "
                                  f"You only see the commands your role can use."
                                  f"Shortcuts are shown after the `/` — e.g. `{i.prefix}blackjack/bj`.")
    for key, label in CAT_LABELS.items():
        items = []
        for c in sorted((c for c in bot.commands if c.extras.get("cat") == key), key=lambda c: c.name):
            try:
                if not await c.can_run(i.ctx):          # hidden if you lack the permission / role / channel access
                    continue
            except commands.CommandError:
                continue
            al = "/".join(c.aliases[:2])
            items.append(f"`{c.name}{'/' + al if al else ''}`")
        chunk, n = "", 0
        for it in items:
            if len(chunk) + len(it) + 1 > 1000:
                e.add_field(name=label if n == 0 else f"{label} (cont.)", value=chunk, inline=False)
                chunk, n = "", n + 1
            chunk += it + " "
        if chunk:
            e.add_field(name=label if n == 0 else f"{label} (cont.)", value=chunk, inline=False)
    prefix_names = {c.name for c in bot.commands}
    slash = sorted(c.name for c in bot.tree.get_commands() if c.name not in prefix_names)
    e.add_field(name="⚙️ Slash-only (staff / setup)", value=" ".join(f"`/{n}`" for n in slash)[:1000], inline=False)
    await i.response.send_message(embed=e)
    if i.guild and staff_level(i.guild, i.user) == "owner":
        await dm_owner_commands(i.user, i.channel, i.prefix)


# ---------- Setting dashboard ----------
@bot.tree.command(name="setting", description="See this server's current bot settings")
@app_commands.default_permissions(administrator=True)
async def setting(i: discord.Interaction):
    g = gcfg(i.guild.id)
    log_ch = f"<#{g['log_channel']}>" if g["log_channel"] else "Not set"
    raid_on = raid_until.get(i.guild.id, 0) > time.time()
    e = discord.Embed(title="⚙️ Server Settings", color=discord.Color.blurple())
    e.add_field(name="Prefix", value=f"`{g['prefix']}`")
    e.add_field(name="Log channel", value=log_ch)
    e.add_field(name="Whitelisted roles", value=str(len(g["whitelist_roles"])))
    e.add_field(name="Raid lockdown", value="🔒 ON" if raid_on else "🔓 OFF")
    e.add_field(name="Role panels", value=str(len(g.get("panels", {}))))
    e.set_footer(text="Use .setprefix, .setlogs, .whitelist, .raidmode to change these.")
    await i.response.send_message(embed=e, ephemeral=True)


# ---------- AFK ----------
afk_status = {}  # (guild_id, user_id) -> {"reason": str, "since": float}

# ---------- Filters ----------
LINK_RE = re.compile(r"https?://\S+|discord\.gg/\S+", re.IGNORECASE)
GIF_RE = re.compile(r"https?://(?:www\.)?(?:tenor\.com|media\.tenor\.com|giphy\.com|media\d*\.giphy\.com|cdn\.discordapp\.com|media\.discordapp\.net)/", re.IGNORECASE)      # GIFs / Discord uploads are fine
SPAM_COUNT, SPAM_WINDOW = CONF["filters"]["spam_messages"], CONF["filters"]["spam_seconds"]
MENTION_LIMIT = CONF["filters"]["mention_limit"]
spam_track = collections.defaultdict(lambda: collections.deque(maxlen=30))


INVITE_RE = re.compile(r"(?:discord\.gg|discord(?:app)?\.com/invite)/\S+", re.IGNORECASE)
_recent_text = collections.defaultdict(lambda: collections.deque(maxlen=8))


async def _filter_hit(message, reason, title, S, purge=0):
    """Delete + warn + (Medium/Strict) timeout + log."""
    member = message.author
    try:
        if purge:
            await message.channel.purge(limit=purge, check=lambda m: m.author.id == member.id)
        else:
            await message.delete()
    except discord.HTTPException:
        pass
    await add_warn(message.guild, member, reason, bot.user.id)
    extra = ""
    if S["spam_timeout"] and _auto_muted.get((message.guild.id, member.id), 0) < time.time():
        try:
            await member.timeout(datetime.timedelta(minutes=S["spam_timeout"]), reason=f"Security: {reason}")
            extra = f" • timed out {S['spam_timeout']} min"
        except discord.HTTPException:
            pass
    await log(message.guild, title, f"{member.mention}: {reason}{extra}", discord.Color.red())


async def apply_filters(message):
    """Returns True if the message was removed by a filter."""
    g = gcfg(message.guild.id)
    f = g["filters"]
    S = sec_of(message.guild)
    member = message.author
    if is_trusted(message.guild, member.id):
        return False
    perms = member.guild_permissions
    if S["staff_exempt"] and (perms.administrator or perms.manage_messages or perms.moderate_members
                              or staff_level(message.guild, member)):
        return False
    force = S["force"]
    content = message.content

    if f["link"] and any(not GIF_RE.match(u) for u in LINK_RE.findall(content)):
        await _filter_hit(message, "Posted a link", "🔗 Anti-link", S)
        return True

    if ("invite" in force) and INVITE_RE.search(content):
        await _filter_hit(message, "Posted a server invite", "🔗 Anti-invite", S)
        return True

    if f["mention"] or "mention" in force:
        limit = S["mention_limit"] or MENTION_LIMIT
        everyone = ("@everyone" in content or "@here" in content) and not member.guild_permissions.mention_everyone
        if everyone and "mention" in force:
            await _filter_hit(message, "Tried to ping @everyone/@here", "📢 Anti-mass-mention", S)
            return True
        n_men = len(message.mentions) + len(message.role_mentions)
        ref = message.reference.resolved if message.reference else None
        if isinstance(ref, discord.Message) and ref.author in message.mentions:
            n_men -= 1                       # a reply ping is not a mass mention
        if n_men > limit:
            await _filter_hit(message, "Mass mention", "📢 Anti-mass-mention", S)
            return True

    if (f["spam"] or "spam" in force) and not content.startswith(g["prefix"]):      # bot commands are not spam
        count, window = S["spam_count"] or SPAM_COUNT, S["spam_seconds"] or SPAM_WINDOW
        key = (message.guild.id, member.id)
        now = time.time()
        d = spam_track[key]
        d.append(now)
        recent = sum(1 for t in d if now - t < window)
        dupes = False
        if S["dupes"] and len(content) >= 6:
            tx = _recent_text[key]
            tx.append((now, content.lower().strip()))
            dupes = sum(1 for t, c in tx if c == content.lower().strip() and now - t < 15) >= 5
        if recent >= count or dupes:
            d.clear()
            _recent_text[key].clear()
            await _filter_hit(message, "Spamming", "🚫 Anti-spam", S, purge=count + 2)
            return True
    return False


@bot.event
async def on_message(message):
    if message.author.bot or not message.guild:
        return
    if (message.guild.id, message.author.id) in relay_mode and await relay_message(message):
        return

    # message counters (today / week / month / all time + per channel).
    # Done FIRST and on its own, so filters / AFK notices / missing send-permissions in
    # some channel can never make a message go uncounted.
    try:
        record_message(message.guild.id, message.author.id, message.channel.id)
    except Exception:
        traceback.print_exc()

    # AFK: clear the sender's own AFK, notify if they ping someone AFK
    key = (message.guild.id, message.author.id)
    if key in afk_status:
        del afk_status[key]
        try:
            await message.channel.send(f"👋 Welcome back {message.author.mention}, I removed your AFK.",
                                       delete_after=5)
        except discord.HTTPException:
            pass
    for u in message.mentions:
        k = (message.guild.id, u.id)
        if k in afk_status:
            since = int(time.time() - afk_status[k]["since"])
            try:
                await message.channel.send(
                    f"💤 {u.display_name} is AFK: {afk_status[k]['reason']} (for {since}s)")
            except discord.HTTPException:
                pass

    try:
        if await apply_filters(message):
            return
    except discord.HTTPException:
        pass

    if await run_trigger(message):
        return

    if bot.user and message.content.strip() in (f"<@{bot.user.id}>", f"<@!{bot.user.id}>"):
        if staff_level(message.guild, message.author) == "owner":     # everyone else: the mention does nothing
            await dm_owner_commands(message.author, message.channel, gcfg(message.guild.id)["prefix"])
        return

    # XP for the leveling system (xp_per_message every xp_cooldown_seconds)
    xp_key = (message.guild.id, message.author.id)
    last = xp_cooldown.get(xp_key, 0)
    if time.time() - last > CONF["economy"]["xp_cooldown_seconds"]:
        xp_cooldown[xp_key] = time.time()
        e = eco(message.guild.id, message.author.id)
        old_level = e["xp"] // 100 + 1
        e["xp"] += random.randint(*CONF["economy"]["xp_per_message"])
        new_level = e["xp"] // 100 + 1
        save_cfg()
        if new_level > old_level:
            try:
                await announce_level(message.author, new_level, e["xp"], message.guild)
            except Exception:
                traceback.print_exc()

    await bot.process_commands(message)


xp_cooldown = {}


# ====================================================================
# ECONOMY (virtual coins only — not real money, not redeemable)
# ====================================================================
def net_worth(e):
    return e.get("bal", 0) + e.get("bank", 0)


def xp_bar(into, total=100, width=10):
    filled = int(width * into / total)
    return "▰" * filled + "▱" * (width - filled)


@pcmd("balance", "economy", aliases=["bal", "money"])
async def balance(i: discord.Interaction, user: Optional[discord.Member] = None):
    """Show your wallet, bank and level"""
    user = user or i.user
    e = eco(i.guild.id, user.id)
    level = e["xp"] // 100 + 1
    emb = discord.Embed(title=f"💰 {user.display_name}", color=discord.Color.gold())
    emb.set_thumbnail(url=user.display_avatar.url)
    emb.add_field(name="👛 Wallet", value=f"{e['bal']:,}")
    emb.add_field(name="🏦 Bank", value=f"{e['bank']:,}")
    emb.add_field(name="💎 Net worth", value=f"{net_worth(e):,}")
    emb.add_field(name=f"Level {level}", value=f"{xp_bar(e['xp'] % 100)} {e['xp'] % 100}/100 XP", inline=False)
    if e["inv"]:
        emb.set_footer(text=f"🎒 {sum(e['inv'].values())} items • /inventory")
    await i.response.send_message(embed=emb)


@pcmd("daily", "economy", aliases=["d"])
async def daily(i: discord.Interaction):
    """Claim your daily coins (keep a streak for bonus)"""
    e = eco(i.guild.id, i.user.id)
    now = time.time()
    cd = CONF["economy"]["daily_cooldown_hours"] * 3600
    if now - e["last_daily"] < cd:
        wait = int(cd - (now - e["last_daily"]))
        return await i.response.send_message(f"⏳ Come back in {wait // 3600}h {wait % 3600 // 60}m.",
                                              ephemeral=True)
    e["streak"] = e["streak"] + 1 if now - e["last_daily"] < cd * 2 else 1
    base = random.randint(*CONF["economy"]["daily"])
    bonus = min(e["streak"], 30) * 10
    e["bal"] += base + bonus
    e["last_daily"] = now
    save_cfg()
    await i.response.send_message(
        f"🎁 **+{base + bonus:,}** coins ({base} + 🔥 streak bonus {bonus})\n"
        f"Streak: **{e['streak']}** day{'s' if e['streak'] != 1 else ''} • Wallet: **{e['bal']:,}**")


WORK_JOBS = [
    "delivered pizzas 🍕", "walked dogs 🐕", "fixed a nasty bug 🐛", "mowed lawns 🌱",
    "played guitar on the street 🎸", "washed supercars 🚗", "streamed for 3 viewers 🎮",
    "repaired phones 📱", "taught a coding class 💻", "baked cupcakes 🧁", "drove a taxi 🚕",
    "edited videos 🎬", "sold lemonade 🍋", "fixed the Wi-Fi for the whole street 📶",
]


@pcmd("work", "economy", aliases=["w"])
async def work(i: discord.Interaction):
    """Work a random job for coins"""
    e = eco(i.guild.id, i.user.id)
    now = time.time()
    cd = CONF["economy"]["work_cooldown_minutes"] * 60
    if now - e["last_work"] < cd:
        wait = int(cd - (now - e["last_work"]))
        return await i.response.send_message(f"⏳ You're tired. Rest {wait // 60}m {wait % 60}s more.",
                                              ephemeral=True)
    amount = random.randint(*CONF["economy"]["work"])
    roll = random.random()
    e["last_work"] = now
    if roll < 0.05:
        msg = f"😬 You {random.choice(WORK_JOBS)} but the boss refused to pay. **0** coins."
        amount = 0
    elif roll > 0.92:
        amount *= 2
        msg = f"🌟 You {random.choice(WORK_JOBS)} and got a huge tip! **+{amount:,}** coins!"
    else:
        msg = f"💼 You {random.choice(WORK_JOBS)} and earned **{amount:,}** coins."
    e["bal"] += amount
    save_cfg()
    await i.response.send_message(msg)


@pcmd("rob", "economy")
async def rob(i: discord.Interaction, target: discord.Member):
    """Try to rob someone's wallet (bank is safe!). 10 min cooldown"""
    if target.id == i.user.id or target.bot:
        return await i.response.send_message("You can't rob them.", ephemeral=True)
    you, them = eco(i.guild.id, i.user.id), eco(i.guild.id, target.id)
    wait = 600 - (time.time() - you.get("last_rob", 0))
    if wait > 0:
        return await i.response.send_message(f"🚔 Lay low for {int(wait // 60)}m {int(wait % 60)}s.", ephemeral=True)
    if you["bal"] < 100:
        return await i.response.send_message("You need at least **100** coins in your wallet to risk a robbery.",
                                              ephemeral=True)
    if them["bal"] < 100:
        return await i.response.send_message(
            f"{target.display_name} has almost nothing in their wallet (try `/deposit` yourself!).", ephemeral=True)
    you["last_rob"] = time.time()
    if random.random() < 0.45:
        amount = max(1, int(them["bal"] * random.uniform(0.10, 0.35)))
        them["bal"] -= amount
        you["bal"] += amount
        msg = f"🦹 You snuck away with **{amount:,}** coins from {target.mention}!"
    else:
        fine = min(you["bal"], max(50, int(you["bal"] * random.uniform(0.10, 0.25))))
        you["bal"] -= fine
        them["bal"] += fine
        msg = f"🚔 Caught! You paid **{fine:,}** coins to {target.mention} as compensation."
    save_cfg()
    await i.response.send_message(msg)


@pcmd("gamble", "economy", aliases=["g", "bet"])
async def gamble(i: discord.Interaction, amount: str):
    """Bet coins on a ~50/50 roll (all / half / 5k work too)"""
    bet = await take_bet(i, amount)
    if bet is None:
        return
    e = eco(i.guild.id, i.user.id)
    roll = random.randint(1, 100)
    if roll > 52:
        e["bal"] += bet
        msg = f"🎲 Rolled **{roll}** — 🎉 you won **+{bet:,}**! Wallet: **{e['bal']:,}**"
    else:
        e["bal"] -= bet
        msg = f"🎲 Rolled **{roll}** (need 53+) — 💸 you lost **{bet:,}**. Wallet: **{e['bal']:,}**"
    save_cfg()
    await i.response.send_message(msg)


SLOT_SYMBOLS = ["🍒", "🍋", "🍇", "🍉", "🔔", "⭐", "💎", "7️⃣"]
SLOT_WEIGHTS = [30, 25, 20, 15, 10, 6, 3, 1]
SLOT_PAYS = {"🍒": 6, "🍋": 10, "🍇": 15, "🍉": 25, "🔔": 50, "⭐": 120, "💎": 300, "7️⃣": 1000}


@pcmd("slots", "economy", aliases=["sl"])
async def slots(i: discord.Interaction, bet: str):
    """Spin the slot machine: 3 match = big win, 2 match = bet back"""
    stake = await take_bet(i, bet)
    if stake is None:
        return
    e = eco(i.guild.id, i.user.id)
    reels = random.choices(SLOT_SYMBOLS, SLOT_WEIGHTS, k=3)
    if reels[0] == reels[1] == reels[2]:
        mult = SLOT_PAYS[reels[0]]
        delta = stake * mult - stake
        res = f"🎰 **JACKPOT x{mult}!** +{stake * mult:,}"
    elif len(set(reels)) == 2:
        delta, res = 0, "🤝 Two match — bet returned."
    else:
        delta, res = -stake, f"💸 No match. -{stake:,}"
    e["bal"] += delta
    save_cfg()
    msg = await i.response.send_message("🎰 | ❓ ❓ ❓ |")
    for n in (1, 2, 3):
        await asyncio.sleep(0.7)
        shown = reels[:n] + ["❓"] * (3 - n)
        await msg.edit(content=f"🎰 | {' '.join(shown)} |")
    await msg.edit(content=f"🎰 | {' '.join(reels)} |\n{res}\nWallet: **{e['bal']:,}**")


@pcmd("pay", "economy", aliases=["give", "send"])
async def pay(i: discord.Interaction, user: discord.Member, amount: str):
    """Send coins from your wallet to someone"""
    if user.bot or user.id == i.user.id:
        return await i.response.send_message("Pick someone else (not yourself or a bot).", ephemeral=True)
    n = await take_bet(i, amount, cap=False)
    if n is None:
        return
    you, them = eco(i.guild.id, i.user.id), eco(i.guild.id, user.id)
    you["bal"] -= n
    them["bal"] += n
    save_cfg()
    await i.response.send_message(f"💸 {i.user.mention} sent **{n:,}** coins to {user.mention}!")


@pcmd("deposit", "economy", aliases=["dep"])
async def deposit(i: discord.Interaction, amount: str = "all"):
    """Move coins to your bank (safe from robbers)"""
    e = eco(i.guild.id, i.user.id)
    n = parse_amount(amount, e["bal"])
    if n is None or n > e["bal"]:
        return await i.response.send_message(f"You have **{e['bal']:,}** in your wallet.", ephemeral=True)
    e["bal"] -= n
    e["bank"] += n
    save_cfg()
    await i.response.send_message(f"🏦 Deposited **{n:,}** coins. Bank: **{e['bank']:,}**")


@pcmd("withdraw", "economy", aliases=["wd", "with"])
async def withdraw(i: discord.Interaction, amount: str = "all"):
    """Take coins out of your bank"""
    e = eco(i.guild.id, i.user.id)
    n = parse_amount(amount, e["bank"])
    if n is None or n > e["bank"]:
        return await i.response.send_message(f"You have **{e['bank']:,}** in your bank.", ephemeral=True)
    e["bank"] -= n
    e["bal"] += n
    save_cfg()
    await i.response.send_message(f"👛 Withdrew **{n:,}** coins. Wallet: **{e['bal']:,}**")


@pcmd("inventory", "economy", aliases=["inv"])
async def inventory(i: discord.Interaction, user: Optional[discord.Member] = None):
    """Show items bought from the shop"""
    user = user or i.user
    inv = eco(i.guild.id, user.id)["inv"]
    if not inv:
        return await i.response.send_message(f"🎒 {user.display_name}'s inventory is empty. Try `/shop`!")
    lines = [f"**{name}** × {qty}" for name, qty in sorted(inv.items())]
    await i.response.send_message(embed=discord.Embed(
        title=f"🎒 {user.display_name}'s inventory", description="\n".join(lines)[:4000], color=discord.Color.blurple()))


@pcmd("rank", "economy", aliases=["lvl", "level"])
async def rank(i: discord.Interaction, user: Optional[discord.Member] = None):
    """Show your level and XP progress"""
    user = user or i.user
    e = eco(i.guild.id, user.id)
    level = e["xp"] // 100 + 1
    econ = gcfg(i.guild.id)["economy"]
    pos = 1 + sum(1 for d in econ.values() if d.get("xp", 0) > e["xp"])
    await i.response.send_message(
        f"📊 **{user.display_name}** — Level **{level}** • #{pos} in this server\n"
        f"{xp_bar(e['xp'] % 100)} {e['xp'] % 100}/100 XP")


@pcmd("leaderboard", "economy", aliases=["lb", "top"])
async def leaderboard(i: discord.Interaction, by: str = "coins"):
    """Top 10 richest (or highest level: /lb level)"""
    use_xp = by.lower() in ("level", "xp", "lvl")
    econ = gcfg(i.guild.id)["economy"]
    keyf = (lambda d: d.get("xp", 0)) if use_xp else net_worth
    top = [kv for kv in sorted(econ.items(), key=lambda kv: keyf(kv[1]), reverse=True) if keyf(kv[1]) > 0][:10]
    if not top:
        return await i.response.send_message("No one has any coins yet. Try `/daily`!", ephemeral=True)
    medals = ["🥇", "🥈", "🥉"]
    lines = []
    for n, (uid, data) in enumerate(top):
        member = i.guild.get_member(int(uid))
        name = member.display_name if member else f"User {uid}"
        val = keyf(data)
        label = f"XP (Lvl {val // 100 + 1})" if use_xp else "coins"
        lines.append(f"{medals[n] if n < 3 else f'`{n + 1}.`'} **{name}** — {val:,} {label}")
    await i.response.send_message(embed=discord.Embed(
        title="🏆 Leaderboard — " + ("Levels" if use_xp else "Net worth"),
        description="\n".join(lines), color=discord.Color.gold()))


# ---------- Shop (admin sets items; members buy) ----------
@pcmd("shop", "economy", aliases=["store"])
async def shop(i: discord.Interaction):
    """Browse the shop"""
    items = gcfg(i.guild.id)["shop"]
    if not items:
        return await i.response.send_message("The shop is empty. Ask an admin to add items with /shopadmin.",
                                              ephemeral=True)
    lines = [f"**{name}** — {d['price']:,} coins" + (f" (role: <@&{d['role']}>)" if d.get("role") else "")
             for name, d in items.items()]
    await i.response.send_message(embed=discord.Embed(
        title="🛒 Shop", description="\n".join(lines) + f"\n\nBuy with `{i.prefix}buy <item>`",
        color=discord.Color.blurple()))


@pcmd("buy", "economy")
async def buy(i: discord.Interaction, *, item: str):
    """Buy an item from the shop"""
    items = gcfg(i.guild.id)["shop"]
    name = next((k for k in items if k.lower() == item.strip().lower()), None)
    if name is None:
        return await i.response.send_message("That item doesn't exist. Check `/shop`.", ephemeral=True)
    data = items[name]
    e = eco(i.guild.id, i.user.id)
    if e["bal"] < data["price"]:
        return await i.response.send_message(
            f"You need **{data['price']:,}** coins (wallet: {e['bal']:,}).", ephemeral=True)
    extra = ""
    if data.get("role"):
        role = i.guild.get_role(data["role"])
        if role is None:
            return await i.response.send_message("That item's role was deleted — tell an admin.", ephemeral=True)
        if role in i.user.roles:
            return await i.response.send_message("You already have that role!", ephemeral=True)
        try:
            await i.user.add_roles(role, reason="Shop purchase")
        except discord.HTTPException:
            return await i.response.send_message(
                "I couldn't give you that role (my role may be too low). You were **not** charged.", ephemeral=True)
        extra = f" You got the {role.mention} role."
    else:
        e["inv"][name] = e["inv"].get(name, 0) + 1
        extra = " Added to your `/inventory`."
    e["bal"] -= data["price"]
    save_cfg()
    await i.response.send_message(f"✅ Bought **{name}** for {data['price']:,} coins!{extra}")


shopadmin_group = app_commands.Group(name="shopadmin", description="Manage the shop (dashboard)")


@shopadmin_group.command(name="add", description="Add or update a shop item")
@app_commands.default_permissions(administrator=True)
async def shopadmin_add(i: discord.Interaction, item: str, price: app_commands.Range[int, 1, 1000000],
                        role: Optional[discord.Role] = None):
    gcfg(i.guild.id)["shop"][item] = {"price": price, "role": role.id if role else None}
    save_cfg()
    await i.response.send_message(f"✅ Shop item **{item}** set to {price} coins.", ephemeral=True)


@shopadmin_group.command(name="remove", description="Remove a shop item")
@app_commands.default_permissions(administrator=True)
async def shopadmin_remove(i: discord.Interaction, item: str):
    if gcfg(i.guild.id)["shop"].pop(item, None) is None:
        return await i.response.send_message("No such item.", ephemeral=True)
    save_cfg()
    await i.response.send_message(f"🗑️ Removed **{item}**.", ephemeral=True)


@shopadmin_group.command(name="list", description="List shop items")
@app_commands.default_permissions(administrator=True)
async def shopadmin_list(i: discord.Interaction):
    items = gcfg(i.guild.id)["shop"]
    if not items:
        return await i.response.send_message("Shop is empty.", ephemeral=True)
    lines = [f"**{name}** — {d['price']} coins" + (f" (role <@&{d['role']}>)" if d.get("role") else "")
             for name, d in items.items()]
    await i.response.send_message("\n".join(lines), ephemeral=True)


bot.tree.add_command(shopadmin_group)


# ====================================================================
# BLACKJACK
# ====================================================================
CARD_FACES = ["A", "2", "3", "4", "5", "6", "7", "8", "9", "10", "J", "Q", "K"]
CARD_SUITS = ["♠️", "♥️", "♦️", "♣️"]


def new_deck():
    d = [(f, s) for f in CARD_FACES for s in CARD_SUITS] * 4     # 4 decks
    random.shuffle(d)
    return d


def hand_value(hand):
    total = 0
    aces = 0
    for face, _ in hand:
        if face == "A":
            total += 11
            aces += 1
        elif face in ("J", "Q", "K"):
            total += 10
        else:
            total += int(face)
    while total > 21 and aces:
        total -= 10
        aces -= 1
    return total


def fmt_hand(hand):
    return " ".join(f"`{f}{s}`" for f, s in hand)


def bj_embed(player, dealer, bet, reveal, result=None, color=discord.Color.blurple(), bal=None):
    e = discord.Embed(title="🃏 Blackjack", color=color)
    e.add_field(name=f"Your hand ({hand_value(player)})", value=fmt_hand(player), inline=False)
    if reveal:
        e.add_field(name=f"Dealer ({hand_value(dealer)})", value=fmt_hand(dealer), inline=False)
    else:
        e.add_field(name="Dealer (?)", value=f"{fmt_hand(dealer[:1])} `??`", inline=False)
    if result:
        e.add_field(name="Result", value=result, inline=False)
    foot = f"Bet: {bet:,}" + (f" • Wallet: {bal:,}" if bal is not None else "")
    e.set_footer(text=foot)
    return e


def bj_settle(gid, uid, player, dealer, bet, natural=False):
    """Pays out (the bet was already taken from the wallet). Returns (text, color, balance)."""
    pv, dv = hand_value(player), hand_value(dealer)
    if natural and dv != 21:
        payout, text, color = int(bet * 2.5), f"🃏 **BLACKJACK!** Pays 3:2 — **+{int(bet * 1.5):,}**", discord.Color.gold()
    elif pv > 21:
        payout, text, color = 0, f"💥 Bust! You lose **{bet:,}**.", discord.Color.red()
    elif dv > 21:
        payout, text, color = bet * 2, f"🎉 Dealer busts! You win **+{bet:,}**.", discord.Color.green()
    elif pv > dv:
        payout, text, color = bet * 2, f"🎉 You win **+{bet:,}**!", discord.Color.green()
    elif pv == dv:
        payout, text, color = bet, "🤝 Push — bet returned.", discord.Color.light_grey()
    else:
        payout, text, color = 0, f"💸 Dealer wins. You lose **{bet:,}**.", discord.Color.red()
    e = eco(gid, uid)
    e["bal"] += payout
    save_cfg()
    return text, color, e["bal"]


class BlackjackView(_TimeoutDisable):
    def __init__(self, gid, uid, bet, deck, player, dealer):
        super().__init__(timeout=90)
        self.gid, self.uid, self.bet, self.deck = gid, uid, bet, deck
        self.player, self.dealer, self.over = player, dealer, False
        if eco(gid, uid)["bal"] < bet:
            self.remove_item(self.double)

    def draw(self):
        if not self.deck:
            self.deck = new_deck()
        return self.deck.pop()

    def end(self):
        """Dealer plays, pays out, disables the buttons. Returns the final embed."""
        self.over = True
        if hand_value(self.player) <= 21:
            while hand_value(self.dealer) < 17:
                self.dealer.append(self.draw())
        text, color, bal = bj_settle(self.gid, self.uid, self.player, self.dealer, self.bet)
        for c in self.children:
            c.disabled = True
        game_end(self.gid, self.uid)
        self.stop()
        return bj_embed(self.player, self.dealer, self.bet, True, text, color, bal)

    async def interaction_check(self, i):
        if i.user.id != self.uid:
            await i.response.send_message("Not your game!", ephemeral=True)
            return False
        return not self.over

    @discord.ui.button(label="Hit", style=discord.ButtonStyle.primary, emoji="🃏")
    async def hit(self, i: discord.Interaction, b: discord.ui.Button):
        self.player.append(self.draw())
        self.remove_item(self.double)
        if hand_value(self.player) >= 21:
            return await i.response.edit_message(embed=self.end(), view=self)
        await i.response.edit_message(embed=bj_embed(self.player, self.dealer, self.bet, False), view=self)

    @discord.ui.button(label="Stand", style=discord.ButtonStyle.secondary, emoji="✋")
    async def stand(self, i: discord.Interaction, b: discord.ui.Button):
        await i.response.edit_message(embed=self.end(), view=self)

    @discord.ui.button(label="Double", style=discord.ButtonStyle.success, emoji="✖️")
    async def double(self, i: discord.Interaction, b: discord.ui.Button):
        e = eco(self.gid, self.uid)
        if e["bal"] < self.bet:
            return await i.response.send_message("Not enough coins to double.", ephemeral=True)
        e["bal"] -= self.bet
        self.bet *= 2
        self.player.append(self.draw())
        await i.response.edit_message(embed=self.end(), view=self)

    async def on_timeout(self):
        if self.over:
            return
        emb = self.end()                      # idle too long -> auto-stand
        if self.message:
            try:
                await self.message.edit(embed=emb, view=self)
            except discord.HTTPException:
                pass


@pcmd("blackjack", "economy", aliases=["bj"])
async def blackjack(i: discord.Interaction, bet: str):
    """Play blackjack (Hit / Stand / Double). Blackjack pays 3:2"""
    if (i.guild.id, i.user.id) in active_games:
        return await i.response.send_message("Finish your current game first!", ephemeral=True)
    stake = await take_bet(i, bet, deduct=True)
    if stake is None:
        return
    game_start(i)
    deck = new_deck()
    player, dealer = [deck.pop(), deck.pop()], [deck.pop(), deck.pop()]
    if hand_value(player) == 21:               # natural blackjack
        text, color, bal = bj_settle(i.guild.id, i.user.id, player, dealer, stake, natural=True)
        game_end(i.guild.id, i.user.id)
        return await i.response.send_message(embed=bj_embed(player, dealer, stake, True, text, color, bal))
    v = BlackjackView(i.guild.id, i.user.id, stake, deck, player, dealer)
    try:
        v.message = await i.response.send_message(embed=bj_embed(player, dealer, stake, False), view=v)
    except discord.HTTPException:
        eco(i.guild.id, i.user.id)["bal"] += stake
        save_cfg()
        game_end(i.guild.id, i.user.id)
        raise


# ====================================================================
# FUN (GIF reactions + roast/meme)
# ====================================================================
async def nekos_gif(endpoint):
    try:
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=8)) as s:
            async with s.get(f"https://nekos.best/api/v2/{endpoint}") as r:
                if r.status != 200:
                    return None
                data = await r.json()
                return data["results"][0]["url"]
    except Exception:
        return None


async def gif_action(i, endpoint, verb, target, emoji=""):
    url = await nekos_gif(endpoint)
    if target.id == i.user.id:
        text = f"{emoji} {i.user.mention} {verb} themselves... awkward."
    elif target.id == i.client.user.id:
        text = f"{emoji} {i.user.mention} {verb} me! Aww, thanks."
    else:
        text = f"{emoji} {i.user.mention} {verb} {target.mention}!"
    if url:
        e = discord.Embed(description=text, color=discord.Color.blurple())
        e.set_image(url=url)
        await i.followup.send(embed=e)
    else:
        await i.followup.send(text)


def _gif_cmd(name, verb, emoji):
    async def _cmd(i: discord.Interaction, user: discord.Member):
        await i.response.defer()
        await gif_action(i, name, verb, user, emoji)
    _cmd.__doc__ = f"{name.capitalize()} someone (with a GIF)"
    pcmd(name, "fun")(_cmd)


for _n, _v, _e in [("hug", "hugs", "🤗"), ("kiss", "kisses", "😘"), ("slap", "slaps", "👋"),
                   ("pat", "pats", "🥰"), ("poke", "pokes", "👉"), ("cuddle", "cuddles", "🫂")]:
    _gif_cmd(_n, _v, _e)


ROASTS = [
    "You bring everyone so much joy... when you leave the room.",
    "You're not stupid, you just have bad luck thinking.",
    "I'd explain it to you, but I left my crayons at home.",
    "You have something on your chin... no, the third one down.",
    "If laughter is the best medicine, your face must be curing the world.",
    "You're proof that even evolution takes a day off sometimes.",
    "You're like a cloud — when you disappear, it's a beautiful day.",
    "Your Wi-Fi password is probably 'password123' and you still forget it.",
    "You type like you're defusing a bomb in the dark.",
    "You're the reason shampoo bottles have instructions.",
    "I'd call you a tool, but tools are actually useful.",
    "You have the confidence of a Wi-Fi signal with one bar.",
    "Your jokes are like dial-up internet: slow and nobody wants them.",
    "You're not lazy, you're just on energy-saving mode. Permanently.",
]


@pcmd("roast", "fun")
async def roast(i: discord.Interaction, user: discord.Member):
    """Playfully roast someone"""
    if user.id == i.client.user.id:
        return await i.response.send_message(f"{i.user.mention} {pick_fresh('roast', ROASTS)} (nice try though 😏)")
    await i.response.send_message(f"{user.mention} {pick_fresh('roast', ROASTS)}")


@pcmd("meme", "fun")
async def meme(i: discord.Interaction):
    """Get a random meme"""
    await i.response.defer()
    try:
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=8)) as s:
            async with s.get("https://meme-api.com/gimme") as r:
                data = await r.json()
        if data.get("nsfw") or data.get("spoiler"):
            return await i.followup.send("Got an unsafe result, try again.")
        e = discord.Embed(title=data["title"][:250], url=data.get("postLink"), color=discord.Color.blurple())
        e.set_image(url=data["url"])
        e.set_footer(text=f"r/{data['subreddit']} • 👍 {data.get('ups', 0):,}")
        await i.followup.send(embed=e)
    except Exception:
        await i.followup.send("Couldn't fetch a meme right now, try again later.")


# ====================================================================
# UTILITY: afk, snipe, membercount
# ====================================================================
@pcmd("afk", "utility")
async def afk(i: discord.Interaction, *, reason: str = "AFK"):
    afk_status[(i.guild.id, i.user.id)] = {"reason": reason, "since": time.time()}
    await i.response.send_message(f"💤 You're now AFK: {reason}")


@pcmd("snipe", "utility", aliases=["s"])
async def snipe(i: discord.Interaction):
    msgs = snipes.get(i.channel.id)
    if not msgs:
        return await i.response.send_message("Nothing to snipe here.", ephemeral=True)
    e = discord.Embed(title="🔫 Last deleted messages", color=discord.Color.orange())
    for m in msgs:
        e.add_field(name=f"{m['author']} — {discord.utils.format_dt(m['time'], 'R')}",
                   value=m["content"][:1000], inline=False)
    await i.response.send_message(embed=e)


@pcmd("membercount", "utility", aliases=["mc"])
async def membercount(i: discord.Interaction):
    g = i.guild
    bots = sum(1 for m in g.members if m.bot)
    await i.response.send_message(
        f"👥 **{g.name}**: {g.member_count} members ({g.member_count - bots} humans, {bots} bots)")


@pcmd("memberinfo", "utility", aliases=["mi", "whois", "userinfo"])
async def memberinfo(i: discord.Interaction, user: Optional[discord.Member] = None):
    user = user or i.user
    e = discord.Embed(title=str(user), color=user.color)
    e.set_thumbnail(url=user.display_avatar.url)
    e.add_field(name="ID", value=user.id)
    e.add_field(name="Created", value=discord.utils.format_dt(user.created_at, "R"))
    e.add_field(name="Joined", value=discord.utils.format_dt(user.joined_at, "R") if user.joined_at else "?")
    e.add_field(name="Top role", value=user.top_role.mention)
    await i.response.send_message(embed=e)


# ====================================================================
# REMAINING ADMIN (set C)
# ====================================================================
def resolve_role(guild, text):
    """Find a role by mention, ID or (partial, case-insensitive) NAME. Returns (role, other_matches)."""
    text = text.strip()
    m = re.fullmatch(r"<@&(\d+)>|(\d{15,21})", text)
    if m:
        r = guild.get_role(int(m.group(1) or m.group(2)))
        if r:
            return r, []
    t = text.lower().lstrip("@").strip()
    roles = [r for r in guild.roles if not r.is_default()]
    exact = [r for r in roles if r.name.lower() == t]
    if exact:
        return exact[0], []
    for test in (lambda n: n.startswith(t), lambda n: t in n):
        found = [r for r in roles if test(r.name.lower())]
        if len(found) == 1:
            return found[0], []
        if found:
            return None, sorted(found, key=lambda r: len(r.name))[:6]
    return None, []


async def _role_change(ctx, member, role_name, add):
    if not await role_cmd_gate(ctx, member):
        return
    role, matches = resolve_role(ctx.guild, role_name)
    if role is None:
        if matches:
            return await ctx.send("Which one did you mean? " + ", ".join(f"`{r.name}`" for r in matches)
                                  + "\nType a bit more of the name.")
        return await ctx.send(f"❌ I couldn't find a role like `{role_name[:50]}`.")
    owner = ctx.author.id == ctx.guild.owner_id or ctx.author.id in owner_ids()
    if role.managed or role.is_default():
        return await ctx.send("That role can't be given or removed manually.")
    if role >= ctx.guild.me.top_role or (not owner and role >= ctx.author.top_role):
        return await ctx.send("That role is too high for me (or you).")
    if not owner and member.id != ctx.author.id and member.top_role >= ctx.author.top_role:
        return await ctx.send("That member is above you in the role list.")
    if add and role in member.roles:
        return await ctx.send(f"{member.mention} already has **{role.name}**.")
    if not add and role not in member.roles:
        return await ctx.send(f"{member.mention} doesn't have **{role.name}**.")
    if add:
        await member.add_roles(role, reason=f"By {ctx.author}")
    else:
        await member.remove_roles(role, reason=f"By {ctx.author}")
    await ctx.send(f"✅ {'Added' if add else 'Removed'} **{role.name}** {'to' if add else 'from'} {member.mention}",
                   allowed_mentions=discord.AllowedMentions.none())


@bot.group(name="r", aliases=["role"], invoke_without_command=True, extras={"cat": "moderation"},
           help="Add/remove roles by NAME: .role add @user role name")
async def role_group(ctx):
    await ctx.send(f"Usage: `{ctx.clean_prefix}r a @user role name` (add) or "
                   f"`{ctx.clean_prefix}r r @user role name` (remove)", delete_after=15)


@role_group.command(name="a", aliases=["add"], description="Give a role (type part of its name)")
@commands.has_permissions(manage_roles=True)
async def role_add(ctx, member: discord.Member, *, role_name: str):
    await _role_change(ctx, member, role_name, True)


@role_group.command(name="r", aliases=["remove", "rm"], description="Remove a role (type part of its name)")
@commands.has_permissions(manage_roles=True)
async def role_remove(ctx, member: discord.Member, *, role_name: str):
    await _role_change(ctx, member, role_name, False)


@pcmd("massrole", "moderation", aliases=["mr"])
@commands.has_permissions(administrator=True)
async def massrole(i: discord.Interaction, have: discord.Role, give: discord.Role):
    if not role_actor_ok(i.guild, i.user):
        return await i.response.send_message("🔒 Role security: you can't give roles.", ephemeral=True)
    if give >= i.guild.me.top_role:
        return await i.response.send_message("That role is above mine.", ephemeral=True)
    await i.response.defer(ephemeral=True)
    n = 0
    for m in have.members:
        if give not in m.roles:
            try:
                await m.add_roles(give, reason="Massrole")
                n += 1
            except discord.HTTPException:
                pass
    await i.followup.send(f"✅ Gave {give.mention} to {n} members.", ephemeral=True)


@pcmd("nuke", "moderation")
@commands.has_permissions(administrator=True)
async def nuke(i: discord.Interaction):
    ch = i.channel
    await i.response.send_message("💣 Nuking this channel...", ephemeral=True)
    new_ch = await ch.clone(reason=f"Nuke by {i.user}")
    await new_ch.move(beginning=False, offset=0, after=ch)
    await ch.delete(reason=f"Nuke by {i.user}")
    await new_ch.send("💥 This channel has been nuked.")
    await log(i.guild, "💣 Channel nuked", f"#{ch.name} by {i.user.mention}", discord.Color.dark_red())


@pcmd("hide", "moderation")
@commands.has_permissions(manage_channels=True)
async def hide(i: discord.Interaction, channel: Optional[discord.TextChannel] = None):
    channel = channel or i.channel
    ow = channel.overwrites_for(i.guild.default_role)
    ow.view_channel = False
    await channel.set_permissions(i.guild.default_role, overwrite=ow)
    await i.response.send_message(f"🙈 Hid {channel.mention}")


@pcmd("unhide", "moderation")
@commands.has_permissions(manage_channels=True)
async def unhide(i: discord.Interaction, channel: Optional[discord.TextChannel] = None):
    channel = channel or i.channel
    ow = channel.overwrites_for(i.guild.default_role)
    ow.view_channel = None
    await channel.set_permissions(i.guild.default_role, overwrite=ow)
    await i.response.send_message(f"👁️ Unhid {channel.mention}")


@pcmd("dm", "moderation")
@commands.has_permissions(moderate_members=True)
async def dm(i: discord.Interaction, user: discord.User, *, message: str):
    """Send a DM to a user as the bot: .dm @user message"""
    try:
        await user.send(message)
    except discord.Forbidden:
        return await i.response.send_message("Couldn't DM them (DMs closed).", ephemeral=True)
    await i.response.send_message(f"✅ DM sent to {user.mention}", allowed_mentions=discord.AllowedMentions.none())
    await log(i.guild, "📩 DM sent", f"{i.user.mention} -> {user.mention}\n{message}")


@bot.tree.command(name="embed", description="Build and send a custom embed")
@app_commands.default_permissions(manage_messages=True)
async def embed_cmd(i: discord.Interaction, channel: discord.TextChannel, title: str, description: str,
                    color: str = "blurple", image_url: Optional[str] = None):
    try:
        col = getattr(discord.Color, color.lower())() if hasattr(discord.Color, color.lower()) \
            else discord.Color(int(color.lstrip("#"), 16))
    except Exception:
        col = discord.Color.blurple()
    e = discord.Embed(title=title, description=description, color=col)
    if image_url:
        e.set_image(url=image_url)
    try:
        await channel.send(embed=e)
    except discord.Forbidden:
        return await i.response.send_message("Can't send there.", ephemeral=True)
    await i.response.send_message(f"✅ Sent in {channel.mention}", ephemeral=True)


# ====================================================================
# /modlogs — per-member history, sent to your DMs (4 categories)
# ====================================================================
def mlog(gid, uid):
    u = ml.setdefault(str(gid), {}).setdefault(str(uid), {})
    for k in ("deleted", "mutes", "mutes_given", "roles"):
        u.setdefault(k, [])
    for k in ("deleted_n", "mutes_n", "mutes_given_n"):
        u.setdefault(k, 0)
    return u


def ml_add(gid, uid, key, entry, counter=None):
    """Keep the newest 50 entries per list; counters keep the true total."""
    u = mlog(gid, uid)
    u[key].append(entry)
    del u[key][:-50]
    if counter:
        u[counter] += 1
    save_ml()


async def audit_actor(guild, action, target_id):
    """Who did it, according to the audit log (needs View Audit Log)."""
    await asyncio.sleep(1)
    try:
        async for entry in guild.audit_logs(limit=10, action=action):
            if (entry.target and entry.target.id == target_id
                    and (discord.utils.utcnow() - entry.created_at).total_seconds() < 15):
                return (entry.user.id if entry.user else None), entry.reason
    except discord.HTTPException:
        pass
    return None, None


@bot.event
async def on_member_update(before, after):
    guild = after.guild
    if before.roles != after.roles:
        changes = [("added", r) for r in after.roles if r not in before.roles] + \
                  [("removed", r) for r in before.roles if r not in after.roles]
        by, _ = await audit_actor(guild, discord.AuditLogAction.member_role_update, after.id)
        for action, r in changes:
            ml_add(guild.id, after.id, "roles",
                   {"t": int(time.time()), "role": r.name, "role_id": r.id, "by": by, "action": action})
        await enforce_role_security(guild, after, by, changes)
    now = discord.utils.utcnow()
    if (after.timed_out_until and after.timed_out_until > now
            and before.timed_out_until != after.timed_out_until):
        minutes = max(int((after.timed_out_until - now).total_seconds() // 60), 1)
        by, reason = await audit_actor(guild, discord.AuditLogAction.member_update, after.id)
        ml_add(guild.id, after.id, "mutes",
               {"t": int(time.time()), "by": by, "min": minutes, "reason": reason}, "mutes_n")
        if by:
            ml_add(guild.id, by, "mutes_given",
                   {"t": int(time.time()), "to": after.id, "min": minutes, "reason": reason}, "mutes_given_n")


MODLOG_CATS = {
    "deleted": "🗑️ Deleted messages",
    "warns": "⚠️ Warnings received",
    "mutes": "🔇 Mutes received",
    "staff": "🛠️ Staff activity & roles",
}


def _short(text, n=110):
    return " ".join(str(text).split())[:n]


def _chunks(lines, limit=3800):
    out, cur = [], ""
    for ln in lines:
        if cur and len(cur) + len(ln) + 1 > limit:
            out.append(cur)
            cur = ""
        cur += ln + "\n"
    if cur:
        out.append(cur)
    return out or ["Nothing recorded."]


def modlog_data(guild, member):
    u = mlog(guild.id, member.id)
    w = warns(guild.id)
    received = w.get(str(member.id), [])
    given = [x for lst in w.values() for x in lst if x.get("by") == member.id]
    days = (discord.utils.utcnow() - member.joined_at).days if member.joined_at else None
    return u, received, given, days


def build_modlog_embeds(guild, member):
    u, received, given, days = modlog_data(guild, member)
    base = f"**{member}** ({member.id}) in **{guild.name}**\n"
    sections = {}

    lines = [f"{n}. <t:{x['t']}:R> in <#{x['ch']}>: {_short(x['text'])}"
             for n, x in enumerate(reversed(u["deleted"]), 1)]
    sections["deleted"] = (f"Total deleted: **{u['deleted_n']}** (newest {len(lines)} shown)", lines)

    lines = [f"{n}. {_short(x['reason'])} — <@{x['by']}> <t:{x['time']}:R>"
             for n, x in enumerate(reversed(received[-50:]), 1)]
    sections["warns"] = (f"Total warnings: **{len(received)}** (newest {len(lines)} shown)", lines)

    lines = [f"{n}. <t:{x['t']}:R> — {x['min']} min — by " + (f"<@{x['by']}>" if x.get("by") else "unknown")
             + (f" — {_short(x['reason'], 60)}" if x.get("reason") else "")
             for n, x in enumerate(reversed(u["mutes"]), 1)]
    sections["mutes"] = (f"Times muted: **{u['mutes_n']}** (newest {len(lines)} shown)", lines)

    last = u["roles"][-1] if u["roles"] else None
    head = [f"Warns he gave: **{len(given)}**", f"Mutes he gave: **{u['mutes_given_n']}**",
            f"Days in server: **{days if days is not None else '?'}**"]
    if last:
        who = f"<@{last['by']}>" if last.get("by") else "unknown"
        head.append(f"Last role change: **{last['role']}** ({last['action']}) by {who} <t:{last['t']}:R>")
    else:
        head.append("Last role change: not recorded yet")
    lines = [f"{n}. {x['role']} {x['action']} by " + (f"<@{x['by']}>" if x.get("by") else "unknown")
             + f" <t:{x['t']}:R>" for n, x in enumerate(reversed(u["roles"]), 1)]
    sections["staff"] = ("\n".join(head) + "\n\n**Role history** (newest first)", lines)

    result = {}
    for key, (head_text, lines) in sections.items():
        embeds = []
        for n, chunk in enumerate(_chunks(lines)):
            e = discord.Embed(title=MODLOG_CATS[key] + ("" if n == 0 else " (cont.)"),
                              description=(base + head_text + "\n\n" if n == 0 else "") + chunk,
                              color=discord.Color.blurple(), timestamp=discord.utils.utcnow())
            embeds.append(e)
        result[key] = embeds
    return result


class ModlogSelect(discord.ui.Select):
    def __init__(self):
        opts = [discord.SelectOption(label=label, value=key) for key, label in MODLOG_CATS.items()]
        super().__init__(placeholder="Pick categories to send to your DMs...",
                         min_values=1, max_values=len(opts), options=opts)

    async def callback(self, i: discord.Interaction):
        await i.response.defer(thinking=True, ephemeral=True)
        data = build_modlog_embeds(i.guild, self.view.member)
        try:
            for key in MODLOG_CATS:
                if key in self.values:
                    for e in data[key]:
                        await i.user.send(embed=e)
        except discord.Forbidden:
            return await i.followup.send("I couldn't DM you — open your DMs and try again.", ephemeral=True)
        await i.followup.send(f"📨 Sent {len(self.values)} categor{'y' if len(self.values) == 1 else 'ies'} "
                              f"to your DMs.", ephemeral=True)


class ModlogView(discord.ui.View):
    def __init__(self, owner_id, member):
        super().__init__(timeout=300)
        self.owner_id, self.member = owner_id, member
        self.add_item(ModlogSelect())

    async def interaction_check(self, i: discord.Interaction):
        if i.user.id != self.owner_id:
            await i.response.send_message("This menu isn't yours.", ephemeral=True)
            return False
        return True


@bot.tree.command(name="modlogs", description="Get a member's history in your DMs (pick categories)")
@app_commands.default_permissions(moderate_members=True)
async def modlogs(i: discord.Interaction, member: discord.Member):
    u, received, given, days = modlog_data(i.guild, member)
    e = discord.Embed(title=f"📜 Mod logs — {member}", color=discord.Color.blurple())
    e.add_field(name="Deleted messages", value=str(u["deleted_n"]))
    e.add_field(name="Warnings received", value=str(len(received)))
    e.add_field(name="Times muted", value=str(u["mutes_n"]))
    e.add_field(name="Warns he gave", value=str(len(given)))
    e.add_field(name="Mutes he gave", value=str(u["mutes_given_n"]))
    e.add_field(name="Days in server", value=str(days if days is not None else "?"))
    e.set_footer(text="Pick categories below — each is sent to your DMs (newest 50 entries).")
    await i.response.send_message(embed=e, view=ModlogView(i.user.id, member), ephemeral=True)


# ====================================================================
# .fnick and /ntc
# ====================================================================
@pcmd("fnick", "moderation")
@commands.has_permissions(manage_nicknames=True)
async def fnick(i: discord.Interaction, member: discord.Member, *, nickname: Optional[str] = None):
    if not can_act(i, member):
        return await i.response.send_message(DENY, ephemeral=True)
    try:
        await member.edit(nick=nickname, reason=f"FNick by {i.user}")
    except discord.Forbidden:
        return await i.response.send_message("Can't change their nickname (role too high).", ephemeral=True)
    await i.response.send_message(f"✏️ Nickname for {member.mention} set to `{nickname or member.name}`")


class NTCSelect(discord.ui.Select):
    def __init__(self, channel, current):
        opts = [discord.SelectOption(label=label, value=key, default=key in current)
                for key, label in CAT_LABELS.items()]
        super().__init__(placeholder="Pick categories to BLOCK in this channel...",
                         min_values=0, max_values=len(opts), options=opts)
        self.channel = channel

    async def callback(self, i: discord.Interaction):
        g = gcfg(i.guild.id)
        if self.values:
            g["ntc"][str(self.channel.id)] = list(self.values)
            text = (f"🚫 In {self.channel.mention} these commands are now blocked: "
                    + ", ".join(CAT_LABELS[v] for v in self.values))
        else:
            g["ntc"].pop(str(self.channel.id), None)
            text = f"✅ All commands work again in {self.channel.mention}."
        save_cfg()
        await i.response.edit_message(content=text, view=None)


class NTCView(discord.ui.View):
    def __init__(self, owner_id, channel, current):
        super().__init__(timeout=120)
        self.owner_id = owner_id
        self.add_item(NTCSelect(channel, current))

    async def interaction_check(self, i: discord.Interaction):
        if i.user.id != self.owner_id:
            await i.response.send_message("This menu isn't yours.", ephemeral=True)
            return False
        return True


@bot.tree.command(name="ntc", description="Choose which command categories are blocked in a channel")
@app_commands.default_permissions(manage_channels=True)
async def ntc(i: discord.Interaction, channel: Optional[discord.TextChannel] = None):
    channel = channel or i.channel
    current = gcfg(i.guild.id)["ntc"].get(str(channel.id), [])
    now = ", ".join(CAT_LABELS[c] for c in current if c in CAT_LABELS) or "nothing"
    await i.response.send_message(
        f"Channel: {channel.mention}\nCurrently blocked: **{now}**\n"
        f"Select the categories that should NOT work here (select none to allow everything):",
        view=NTCView(i.user.id, channel, current), ephemeral=True)


# ====================================================================
# SET A — PANELS AND SETUP
# ====================================================================
class VerifyView(discord.ui.View):
    def __init__(self):
        super().__init__(timeout=None)

    @discord.ui.button(label="✅ Verify", style=discord.ButtonStyle.success, custom_id="verify_role_btn")
    async def verify(self, i: discord.Interaction, b: discord.ui.Button):
        role_id = gcfg(i.guild.id)["verify_role"]
        role = i.guild.get_role(role_id) if role_id else None
        if not role:
            return await i.response.send_message("Verification isn't set up right now.", ephemeral=True)
        unv_id = gcfg(i.guild.id).get("unverified_role")
        unv = i.guild.get_role(unv_id) if unv_id else None
        if role in i.user.roles and not (unv and unv in i.user.roles):
            return await i.response.send_message("You're already verified.", ephemeral=True)
        try:
            if role not in i.user.roles:
                await i.user.add_roles(role, reason="Verified")
            if unv and unv in i.user.roles:
                await i.user.remove_roles(unv, reason="Verified")
        except discord.Forbidden:
            return await i.response.send_message("I can't give that role (too high).", ephemeral=True)
        await i.response.send_message("✅ You're verified!", ephemeral=True)


@pcmd("setverify", "moderation")
@commands.has_permissions(administrator=True)
async def setverify(i: discord.Interaction, role: discord.Role, channel: discord.TextChannel, *,
                    message: str = "Click below to verify and get access to the server."):
    g = gcfg(i.guild.id)
    g["verify_role"], g["verify_channel"], g["verify_msg"] = role.id, channel.id, message
    save_cfg()
    await i.response.defer(ephemeral=True)
    try:
        res = await ensure_unverified(i.guild, channel)
        await send_verify_panel(i.guild, channel)
    except discord.Forbidden:
        return await i.followup.send("I'm missing permissions (Manage Roles, Manage Channels, Send Messages) "
                                     "or my role is too low.", ephemeral=True)
    await i.followup.send(f"✅ Verify panel sent in {channel.mention}\n{unverified_summary(res)}", ephemeral=True)


@pcmd("setwelcome", "moderation")
@commands.has_permissions(administrator=True)
async def setwelcome(i: discord.Interaction, channel: discord.TextChannel, *,
                     message: str = "Welcome {mention} to {server}! 🎉"):
    g = gcfg(i.guild.id)
    g["welcome_channel"], g["welcome_msg"] = channel.id, message
    save_cfg()
    await i.response.send_message(
        f"✅ Welcome messages go to {channel.mention}. Use `{{mention}}`, `{{user}}`, `{{server}}`.",
        ephemeral=True)


@pcmd("setgoodbye", "moderation")
@commands.has_permissions(administrator=True)
async def setgoodbye(i: discord.Interaction, channel: discord.TextChannel, *,
                     message: str = "{user} has left the server."):
    g = gcfg(i.guild.id)
    g["goodbye_channel"], g["goodbye_msg"] = channel.id, message
    save_cfg()
    await i.response.send_message(f"✅ Goodbye messages go to {channel.mention}.", ephemeral=True)


@pcmd("setautorole", "moderation")
@commands.has_permissions(administrator=True)
async def setautorole(i: discord.Interaction, role: Optional[discord.Role] = None):
    if role and role >= i.guild.me.top_role:
        return await i.response.send_message("That role is above mine.", ephemeral=True)
    gcfg(i.guild.id)["autorole"] = role.id if role else None
    save_cfg()
    await i.response.send_message(f"✅ Auto-role {'set to ' + role.mention if role else 'disabled'}",
                                  ephemeral=True)


class RulesSelect(discord.ui.Select):
    def __init__(self, rules):
        # rules = [[title, text], ...]
        self.rules = rules
        options = [discord.SelectOption(label=t[:100], value=str(n)) for n, (t, _) in enumerate(rules)]
        super().__init__(custom_id="rulespanel", placeholder="Make a selection",
                         min_values=1, max_values=1, options=options)

    async def callback(self, i: discord.Interaction):
        title, text = self.rules[int(self.values[0])]
        e = discord.Embed(title=title, description=text[:4000], color=discord.Color.blurple())
        await i.response.send_message(embed=e, ephemeral=True)


class RulesView(discord.ui.View):
    def __init__(self, rules):
        super().__init__(timeout=None)
        self.add_item(RulesSelect(rules))


@bot.tree.command(name="rulespanel", description="Send a rules panel with a dropdown menu")
@app_commands.default_permissions(administrator=True)
@app_commands.describe(channel="Where to send the panel", title="Panel title",
                       description="Text shown above the dropdown",
                       rule1="Category 1 — format: Title | rule text", rule2="Category 2 (Title | text)",
                       rule3="Category 3 (Title | text)", rule4="Category 4 (Title | text)")
async def rulespanel(i: discord.Interaction, channel: discord.TextChannel, rule1: str,
                     title: str = "📜 Server Rules",
                     description: str = "Pick a section from the dropdown to read the rules.",
                     rule2: Optional[str] = None, rule3: Optional[str] = None, rule4: Optional[str] = None):
    rules = []
    for r in (rule1, rule2, rule3, rule4):
        if not r:
            continue
        if "|" not in r:
            return await i.response.send_message(
                f"Use the format `Title | rule text` — problem with: `{r[:40]}`", ephemeral=True)
        t, text = (x.strip() for x in r.split("|", 1))
        if not t or not text:
            return await i.response.send_message("Title and text can't be empty.", ephemeral=True)
        rules.append([t, text])
    e = discord.Embed(title=title, description=description[:4000], color=discord.Color.blurple())
    try:
        msg = await channel.send(embed=e, view=RulesView(rules))
    except discord.Forbidden:
        return await i.response.send_message("Can't send there.", ephemeral=True)
    gcfg(i.guild.id).setdefault("rules_panels", {})[str(msg.id)] = rules
    save_cfg()
    await i.response.send_message(f"✅ Rules panel sent in {channel.mention}", ephemeral=True)


# ---------- Filter toggles (part of set B) ----------
filters_group = app_commands.Group(name="filters", description="Toggle anti-spam/link/mass-mention")


@filters_group.command(name="toggle", description="Turn a filter on or off")
@app_commands.default_permissions(administrator=True)
@app_commands.choices(which=[app_commands.Choice(name="spam", value="spam"),
                             app_commands.Choice(name="link", value="link"),
                             app_commands.Choice(name="mention", value="mention")],
                      state=[app_commands.Choice(name="on", value="on"),
                            app_commands.Choice(name="off", value="off")])
async def filters_toggle(i: discord.Interaction, which: app_commands.Choice[str], state: app_commands.Choice[str]):
    gcfg(i.guild.id)["filters"][which.value] = (state.value == "on")
    save_cfg()
    await i.response.send_message(f"✅ Anti-{which.value} is now **{state.value}**", ephemeral=True)


bot.tree.add_command(filters_group)


# ---------- Utility ----------
@pcmd("pfp", "utility", aliases=["avatar", "av"])
async def avatar(i: discord.Interaction, user: Optional[discord.User] = None):
    """Profile card: avatar, names, account age and join date"""
    user = user or i.user
    try:
        user = await bot.fetch_user(user.id)             # only a fetched user has the banner and accent colour
    except discord.HTTPException:
        pass
    member = i.guild.get_member(user.id)
    who = member or user
    pic = who.display_avatar.replace(size=1024)
    color = user.accent_color or (member.color if member and member.color.value else discord.Color.dark_grey())
    e = discord.Embed(color=color)
    e.set_author(name=who.display_name, icon_url=pic.url)
    e.add_field(name="Name", value=who.display_name)
    e.add_field(name="Username", value=f"@{user.name}")
    e.add_field(name="ID", value=f"`{user.id}`")
    made = int(user.created_at.timestamp())
    e.add_field(name="Account created", value=f"<t:{made}:D>\n<t:{made}:R>")
    joined = int(member.joined_at.timestamp()) if member and member.joined_at else None
    e.add_field(name="Joined this server", value=f"<t:{joined}:D>\n<t:{joined}:R>" if joined else "Not in this server")
    view = discord.ui.View()
    view.add_item(discord.ui.Button(label="Avatar", url=pic.url))
    if user.banner:
        e.set_image(url=user.banner.url)
        e.set_thumbnail(url=pic.url)
        view.add_item(discord.ui.Button(label="Banner", url=user.banner.url))
    else:
        e.set_image(url=pic.url)
    await i.response.send_message(embed=e, view=view)


@pcmd("serverinfo", "utility", aliases=["si"])
async def serverinfo(i: discord.Interaction):
    g = i.guild
    e = discord.Embed(title=g.name, color=discord.Color.blurple())
    if g.icon:
        e.set_thumbnail(url=g.icon.url)
    e.add_field(name="Owner", value=f"<@{g.owner_id}>")
    e.add_field(name="Members", value=g.member_count)
    e.add_field(name="Channels", value=len(g.channels))
    e.add_field(name="Roles", value=len(g.roles))
    e.add_field(name="Created", value=discord.utils.format_dt(g.created_at, "R"))
    await i.response.send_message(embed=e)


@pcmd("ping", "utility")
async def ping(i: discord.Interaction):
    await i.response.send_message(f"Pong! 🏓 {round(bot.latency * 1000)}ms")


# ====================================================================
# EXTRA COMMANDS: handy tools + small fun ones (prefix works, no pings)
# ====================================================================
import ast
import operator as _op

_STARTED = time.time()
_NOPING = discord.AllowedMentions.none()
_OPS = {ast.Add: _op.add, ast.Sub: _op.sub, ast.Mult: _op.mul, ast.Div: _op.truediv,
        ast.Pow: _op.pow, ast.Mod: _op.mod, ast.USub: _op.neg, ast.FloorDiv: _op.floordiv}


def _calc(node):
    if isinstance(node, ast.Expression):
        return _calc(node.body)
    if isinstance(node, ast.Constant) and isinstance(node.value, (int, float)):
        return node.value
    if isinstance(node, ast.BinOp) and type(node.op) in _OPS:
        a, b = _calc(node.left), _calc(node.right)
        if isinstance(node.op, ast.Pow) and abs(b) > 100:
            raise ValueError("exponent too big")
        return _OPS[type(node.op)](a, b)
    if isinstance(node, ast.UnaryOp) and type(node.op) in _OPS:
        return _OPS[type(node.op)](_calc(node.operand))
    raise ValueError("not a number sum")


def _dur(text):
    """'10m', '2h', '1d', '90s' -> seconds, or None."""
    m = re.fullmatch(r"(\d+)\s*([smhd])", text.strip().lower())
    return int(m.group(1)) * {"s": 1, "m": 60, "h": 3600, "d": 86400}[m.group(2)] if m else None


@pcmd("calc", "utility", aliases=["math"])
async def calc(i: discord.Interaction, *, expression: str):
    """Do a quick sum: .calc (2+3)*4"""
    try:
        r = _calc(ast.parse(expression.replace("^", "**").strip(), mode="eval"))
    except (ValueError, SyntaxError, ZeroDivisionError, OverflowError):
        return await i.response.send_message("I can only do numbers with + - * / % ^ and brackets.")
    await i.response.send_message(f"`{expression[:100]}` = **{r:,.10g}**", allowed_mentions=_NOPING)


@pcmd("remind", "utility", aliases=["remindme"])
async def remind(i: discord.Interaction, when: str, *, text: str = "Time is up"):
    """Remind yourself: .remind 10m take a break (max 1 day)"""
    sec = _dur(when)
    if not sec or sec > 86400:
        return await i.response.send_message("Time like `30s`, `10m`, `2h` or `1d` (max 1 day).")
    await i.response.send_message(f"Okay, I'll remind you in {when}.")
    await asyncio.sleep(sec)
    try:
        await i.channel.send(f"{i.user.mention} reminder: {text[:300]}", allowed_mentions=discord.AllowedMentions(users=[i.user]))
    except discord.HTTPException:
        pass


@pcmd("botinfo", "utility", aliases=["uptime", "stats"])
async def botinfo(i: discord.Interaction):
    """Bot uptime, ping and server count"""
    up = int(time.time() - _STARTED)
    e = discord.Embed(title="Bot status", color=0x5FC4A4)
    e.add_field(name="Uptime", value=f"{up // 86400}d {up % 86400 // 3600}h {up % 3600 // 60}m")
    e.add_field(name="Ping", value=f"{round(bot.latency * 1000)}ms")
    e.add_field(name="Servers", value=len(bot.guilds))
    await i.response.send_message(embed=e)


@pcmd("roleinfo", "utility")
async def roleinfo(i: discord.Interaction, *, role: str):
    """Show a role: .roleinfo Staff (by name, no ping needed)"""
    r, _ = resolve_role(i.guild, role)
    if r is None:
        return await i.response.send_message("I couldn't find that role.")
    e = discord.Embed(title=r.name, color=r.color if r.color.value else 0x2C2D30)
    e.add_field(name="Members", value=len(r.members))
    e.add_field(name="Created", value=discord.utils.format_dt(r.created_at, "R"))
    e.add_field(name="Position", value=r.position)
    e.add_field(name="ID", value=str(r.id))
    await i.response.send_message(embed=e, allowed_mentions=_NOPING)


@pcmd("rolemembers", "utility", aliases=["inrole"])
async def rolemembers(i: discord.Interaction, *, role: str):
    """List who has a role: .rolemembers Staff"""
    r, _ = resolve_role(i.guild, role)
    if r is None:
        return await i.response.send_message("I couldn't find that role.")
    names = [m.name for m in r.members]
    txt = ", ".join(f"`{n}`" for n in names[:60]) + (f" and {len(names) - 60} more" if len(names) > 60 else "")
    await i.response.send_message(f"**{r.name}** has {len(names)} members" + (f": {txt}" if names else ""), allowed_mentions=_NOPING)


@pcmd("poll", "moderation")
@commands.has_permissions(moderate_members=True)
async def poll(i: discord.Interaction, *, question: str):
    """Start a yes/no poll: .poll Movie night on Friday?"""
    e = discord.Embed(title=question[:250], description="Vote with the reactions below", color=0x5FC4A4)
    msg = await i.channel.send(embed=e)
    for em in ("👍", "👎"):
        await msg.add_reaction(em)


@pcmd("say", "moderation")
@commands.has_permissions(moderate_members=True)
async def say(i: discord.Interaction, *, text: str):
    """Make the bot say something (no pings)"""
    await i.channel.send(text[:1900], allowed_mentions=_NOPING)
    try:
        await i.ctx.message.delete()
    except (discord.HTTPException, AttributeError):
        pass


# ====================================================================
# MESSAGE COUNTS, LEVEL-UPS, .execute
# ====================================================================
def _local_today():
    off = CONF["levels"]["utc_offset_hours"]
    return (discord.utils.utcnow() + datetime.timedelta(hours=off)).date()


def period_keys(period):
    """The day keys (YYYY-MM-DD) that belong to 'today', 'week' (Mon-today) or 'month' (1st-today)."""
    today = _local_today()
    if period == "week":
        start = today - datetime.timedelta(days=today.weekday())
    elif period == "month":
        start = today.replace(day=1)
    else:
        start = today
    return [(start + datetime.timedelta(days=n)).isoformat() for n in range((today - start).days + 1)]


def _prune_days(d):
    if len(d) > 50:
        cutoff = (_local_today() - datetime.timedelta(days=45)).isoformat()
        for k in [k for k in d if k < cutoff]:
            del d[k]


def record_message(gid, uid, channel_id=None):
    day = _local_today().isoformat()
    e = eco(gid, uid)
    e["mt"] += 1
    e["md"][day] = e["md"].get(day, 0) + 1
    _prune_days(e["md"])
    gc = gcfg(gid)
    sd = gc["msg_days"]
    sd[day] = sd.get(day, 0) + 1
    _prune_days(sd)
    if channel_id:
        ch = str(channel_id)
        mch = e.setdefault("mch", {})                       # this user's all-time count per channel
        mch[ch] = mch.get(ch, 0) + 1
        today = gc.setdefault("msg_ch", {}).setdefault(day, {})     # whole server, per channel per day
        today[ch] = today.get(ch, 0) + 1
        _prune_days(gc["msg_ch"])
    mark_dirty()


def top_channels(counts, n=5):
    rows = sorted(counts.items(), key=lambda kv: kv[1], reverse=True)[:n]
    return "\n".join(f"<#{ch}> — **{c:,}**" for ch, c in rows) or "—"


def user_msgs(gid, uid, period):
    e = eco(gid, uid)
    if period == "all":
        return e["mt"]
    return sum(e["md"].get(k, 0) for k in period_keys(period))


async def announce_level(member, level, xp, guild):
    await send_greeting("level", member, guild, {"level": level, "xp": xp})


@pcmd("tmsg", "levels", aliases=["tm", "tmessages"])
async def tmessages(i, member: Optional[discord.Member] = None):
    """Messages sent today (server + one member) across ALL channels"""
    member = member or i.user
    gc = gcfg(i.guild.id)
    day = _local_today().isoformat()
    server = gc["msg_days"].get(day, 0)
    mine = user_msgs(i.guild.id, member.id, "today")
    e = discord.Embed(title="📨 Messages today", color=discord.Color.blurple())
    e.add_field(name=f"🏠 {i.guild.name}", value=f"**{server:,}**")
    e.add_field(name=f"💬 {member.display_name}", value=f"**{mine:,}**")
    e.add_field(name="Busiest channels today", value=top_channels(gc.get("msg_ch", {}).get(day, {})), inline=False)
    await i.response.send_message(embed=e, allowed_mentions=discord.AllowedMentions.none())


def _period_embed(i, member, period, title):
    gc = gcfg(i.guild.id)
    keys = period_keys(period)
    chs = {}
    for k in keys:
        for ch, n in gc.get("msg_ch", {}).get(k, {}).items():
            chs[ch] = chs.get(ch, 0) + n
    e = discord.Embed(title=title, color=discord.Color.blurple())
    e.add_field(name=f"🏠 {i.guild.name}", value=f"**{sum(gc['msg_days'].get(k, 0) for k in keys):,}**")
    e.add_field(name=f"💬 {member.display_name}", value=f"**{user_msgs(i.guild.id, member.id, period):,}**")
    e.add_field(name="Busiest channels", value=top_channels(chs), inline=False)
    return e


@pcmd("wmsg", "levels", aliases=["wm"])
async def wmsg(i, member: Optional[discord.Member] = None):
    """Messages sent this week (server + one member)"""
    e = _period_embed(i, member or i.user, "week", "📨 Messages this week")
    await i.response.send_message(embed=e, allowed_mentions=discord.AllowedMentions.none())


@pcmd("mmsg", "levels")
async def mmsg(i, member: Optional[discord.Member] = None):
    """Messages sent this month (server + one member)"""
    e = _period_embed(i, member or i.user, "month", "📨 Messages this month")
    await i.response.send_message(embed=e, allowed_mentions=discord.AllowedMentions.none())


LB_PERIODS = {"today": "📅 Today", "week": "🗓️ This week", "month": "📆 This month"}


def lb_embed(guild, period):
    keys = period_keys(period)
    rows = []
    for uid, d in gcfg(guild.id)["economy"].items():
        n = sum((d.get("md") or {}).get(k, 0) for k in keys)
        if n:
            rows.append((n, uid))
    rows.sort(reverse=True)
    medals = ["🥇", "🥈", "🥉"]
    lines = []
    for n, (cnt, uid) in enumerate(rows[:10]):
        m = guild.get_member(int(uid))
        name = m.display_name if m else f"User {uid}"
        rank_txt = medals[n] if n < 3 else f"`{n + 1}.`"
        lines.append(f"{rank_txt} **{name}** — {cnt:,}")
    e = discord.Embed(title=f"💬 Messages leaderboard — {LB_PERIODS[period]}",
                      description="\n".join(lines) or "No messages counted yet.",
                      color=discord.Color.blurple())
    e.set_footer(text=f"{guild.name} • total in this period: {sum(r[0] for r in rows):,}")
    return e


class MsgLBButton(discord.ui.Button):
    def __init__(self, period, active):
        super().__init__(label=LB_PERIODS[period], style=discord.ButtonStyle.primary if active
                         else discord.ButtonStyle.secondary)
        self.period = period

    async def callback(self, i: discord.Interaction):
        v = self.view
        await i.response.edit_message(embed=lb_embed(v.guild, self.period),
                                      view=MsgLBView(v.owner_id, v.guild, self.period))


class MsgLBView(discord.ui.View):
    def __init__(self, owner_id, guild, period="today"):
        super().__init__(timeout=120)
        self.owner_id, self.guild = owner_id, guild
        for p in LB_PERIODS:
            self.add_item(MsgLBButton(p, p == period))

    async def interaction_check(self, i: discord.Interaction):
        if i.user.id != self.owner_id:
            await i.response.send_message("Run the command yourself to use these buttons.", ephemeral=True)
            return False
        return True


@pcmd("messageslb", "levels", aliases=["mlb", "msglb"])
async def messageslb(i, period: str = "today"):
    p = {"t": "today", "w": "week", "m": "month"}.get(period.lower()[:1], "today")
    await i.response.send_message(embed=lb_embed(i.guild, p), view=MsgLBView(i.user.id, i.guild, p))


@pcmd("ttmsg", "levels", aliases=["mm", "mmessages"])
async def mmessages(i, member: Optional[discord.Member] = None):
    member = member or i.user
    gid = i.guild.id
    e = discord.Embed(title=f"💬 Messages — {member.display_name}",
                      color=member.color if member.color.value else discord.Color.blurple())
    e.set_thumbnail(url=member.display_avatar.url)
    e.add_field(name="All time", value=f"{user_msgs(gid, member.id, 'all'):,}")
    e.add_field(name="Today", value=f"{user_msgs(gid, member.id, 'today'):,}")
    e.add_field(name="This week", value=f"{user_msgs(gid, member.id, 'week'):,}")
    e.add_field(name="This month", value=f"{user_msgs(gid, member.id, 'month'):,}")
    mch = eco(gid, member.id).get("mch", {})
    if mch:
        e.add_field(name="Top channels (all time)", value=top_channels(mch), inline=False)
    e.set_footer(text="Counts every channel the bot can see, since tracking was added.")
    await i.response.send_message(embed=e, allowed_mentions=discord.AllowedMentions.none())


@pcmd("execute", "moderation", aliases=["ex"])
@commands.has_permissions(moderate_members=True)
async def execute(i, member: discord.Member, *, reason: str = "No reason given"):
    role = i.guild.get_role(gcfg(i.guild.id)["execute_role"] or 0)
    if role is None:
        return await i.response.send_message(
            "No execute role is set. An admin must pick a grey role in `/dashboard` → Moderation.",
            ephemeral=True)
    if not can_act(i, member):
        return await i.response.send_message(DENY, ephemeral=True)
    problem = role_problem(i.guild, role)
    if problem:
        return await i.response.send_message(f"⚠️ {problem}", ephemeral=True)
    removed = [r for r in member.roles if not r.is_default() and not r.managed and r != role]
    keep = [r for r in member.roles if r.managed]          # booster/integration roles can't be removed
    await member.edit(roles=keep + [role], reason=f"Execute by {i.user}: {reason}")
    await i.response.send_message(
        f"⚰️ **{member}** was executed — {len(removed)} role(s) removed, now has {role.mention} | {reason}",
        allowed_mentions=discord.AllowedMentions.none())
    await log(i.guild, "⚰️ Execute",
              f"{member.mention} by {i.user.mention}\n{reason}\n"
              f"**Roles removed:** {', '.join(r.name for r in removed) or 'none'}",
              discord.Color.dark_red())


@pcmd("slvlc", "moderation")
@commands.has_permissions(administrator=True)
async def slvlc(i: discord.Interaction, channel: Optional[discord.TextChannel] = None, *,
                message: Optional[str] = None):
    g = gcfg(i.guild.id)
    g["level_channel"] = channel.id if channel else None
    if message:
        g["level_msg"] = message[:1500]
    save_cfg()
    if channel:
        await i.response.send_message(
            f"✅ Level-ups will be announced in {channel.mention}. Customize them in `/dashboard` → Level-up message.",
            ephemeral=True)
    else:
        await i.response.send_message("✅ Level-up messages are turned off.", ephemeral=True)


# ====================================================================
# SHARED HELPERS — welcome/goodbye/level syntax, embeds, Unverified role, rules panel
# ====================================================================
NAMED_COLORS = {"red": 0xED4245, "green": 0x57F287, "blue": 0x3498DB, "blurple": 0x5865F2,
                "gold": 0xF1C40F, "orange": 0xE67E22, "purple": 0x9B59B6, "pink": 0xEB459E,
                "dark": 0x2B2D31, "white": 0xFFFFFF}


def parse_color(text, default=0x5865F2):
    t = (text or "").strip().lower().lstrip("#")
    if t in NAMED_COLORS:
        return discord.Color(NAMED_COLORS[t])
    try:
        return discord.Color(min(int(t, 16), 0xFFFFFF)) if t else discord.Color(default)
    except ValueError:
        return discord.Color(default)


def clean_url(u, allow_vars=False):
    u = (u or "").strip()
    if u.startswith(("http://", "https://")) or (allow_vars and u.startswith("{")):
        return u
    return ""


def clean_emoji(s):
    s = (s or "").strip()
    if re.fullmatch(r"<a?:\w+:\d+>", s):
        return s
    return s if s and len(s) <= 8 and not s.isascii() else ""


def _clip(t, n):
    t = str(t or "")
    return t if len(t) <= n else t[:n - 1] + "…"


def _ordinal(n):
    return f"{n}{'th' if 10 <= n % 100 <= 20 else {1: 'st', 2: 'nd', 3: 'rd'}.get(n % 10, 'th')}"


# ---------- Welcome / goodbye syntax ----------
def safe_text(t):
    """Names can contain fake mentions like <@123> — break them so they never ping anyone."""
    return discord.utils.escape_mentions(str(t)).replace("<@", "<\u200b@").replace("<#", "<\u200b#")


USER_PING_RE = re.compile(r"(?<![\w{])!(user|member_ping|member|info)(?!\w|\.\w)", re.I)


def fmt_vars(text, member, guild, extra=None):
    """Replace {variables} in a welcome/goodbye/level text. See /syntax for the full list.
    `extra` adds more variables, e.g. {"level": 5} makes {level} work."""
    if not text:
        return ""
    joined = discord.utils.format_dt(member.joined_at, "R") if getattr(member, "joined_at", None) else "just now"
    created = discord.utils.format_dt(member.created_at, "R")
    shown = safe_text(member.display_name)
    info = f"**{shown}** (`{member.id}`) • account created {created} • joined {joined}"

    def bang(m):                      # !user / !member_ping = ping • !member = name only • !info = details
        k = m.group(1).lower()
        return member.mention if k in ("user", "member_ping") else shown if k == "member" else info
    text = USER_PING_RE.sub(bang, text)
    rep = {"{" + k + "}": str(v) for k, v in (extra or {}).items()}
    rep.update({
        "{!user}": member.mention, "{!member_ping}": member.mention, "{!member}": shown, "{!info}": info,
        "{user.mention}": member.mention, "{mention}": member.mention,
        "{user.name}": safe_text(member.name), "{user.display}": shown,
        "{user.id}": str(member.id), "{user.avatar}": member.display_avatar.url,
        "{user.created}": discord.utils.format_dt(member.created_at, "R"), "{user.joined}": joined,
        "{user}": safe_text(str(member)),
        "{server.name}": guild.name, "{server.id}": str(guild.id),
        "{server.icon}": guild.icon.url if guild.icon else "", "{server}": guild.name,
        "{membercount.ordinal}": _ordinal(guild.member_count or 0), "{membercount}": str(guild.member_count or 0),
        "{newline}": "\n", "\\n": "\n",
    })
    for k, v in rep.items():
        text = text.replace(k, v)
    return text


# Ready-made texts shown in both dashboards (kept short so they fit in an embed field).
SYNTAX_SUGGESTIONS = {
    "welcome": [
        "Welcome {mention} to {server}! 🎉\nYou are our {membercount.ordinal} member.",
        "👋 Hey !user, welcome to **{server}**! Read the rules and have fun.",
        "Welcome !user! 📋 !info",
        "{user.display} just joined {server}! We are now {membercount} members. 🥳",
    ],
    "goodbye": [
        "{user} has left the server. 👋",
        "😢 Goodbye !member — we are now {membercount} members.",
        "{user.display} left {server}. Joined {user.joined}.",
    ],
    "level": [
        "🎉 {mention} just reached **level {level}**!",
        "⬆️ GG !user, you are now level **{level}** with {xp} XP!",
        "{user.display} leveled up to **{level}** in {server}! 🔥",
    ],
}
SAMPLE_LEVEL = {"level": 5, "xp": 540}


def syntax_embed():
    e = discord.Embed(
        title="📖 Message syntax (welcome / goodbye / level-up)", color=discord.Color.blurple(),
        description="Type these anywhere in the message, embed title, description, footer or image link. "
                    "They are replaced when the message is sent.")
    e.add_field(name="👤 Member", inline=False, value=(
        "`!user` or `!member_ping` — **pings** the member\n"
        "`!member` — shows their name **without** pinging\n"
        "`!info` — shows name, ID, account age and join date\n"
        "`{mention}` or `{user.mention}` — pings the member\n"
        "`{user}` — full name\n`{user.name}` — username\n`{user.display}` — display name\n"
        "`{user.id}` — member ID\n`{user.avatar}` — avatar link (works in the image field)\n"
        "`{user.created}` — account age\n`{user.joined}` — when they joined"))
    e.add_field(name="🏠 Server", inline=False, value=(
        "`{server}` or `{server.name}` — server name\n`{server.id}` — server ID\n"
        "`{server.icon}` — server icon link (works in the image field)\n"
        "`{membercount}` — e.g. 152\n`{membercount.ordinal}` — e.g. 152nd"))
    e.add_field(name="📈 Level-up only", inline=False,
                value="`{level}` — the new level number\n`{xp}` — the member's total XP")
    e.add_field(name="↩️ Other", inline=False, value="`{newline}` or `\\n` — new line")
    e.add_field(name="Examples", inline=False, value=(
        "```Welcome !user to {server}! 🎉\nYou are our {membercount.ordinal} member.```"
        "```🎉 !user just reached level {level}!```"))
    return e


EMBED_DEFAULT = {"on": False, "title": "", "description": "", "color": "5865F2",
                 "image": "", "thumb": True, "footer": "", "ping": True}


def greet_cfg(gid, kind):
    e = gcfg(gid).setdefault(f"{kind}_embed", {})
    for k, v in EMBED_DEFAULT.items():
        e.setdefault(k, v)
    return e


def build_greeting(kind, member, guild, extra=None):
    """Returns (content, embed) for a welcome/goodbye/level message. Either can be None."""
    msg = gcfg(guild.id)[f"{kind}_msg"]
    ge = greet_cfg(guild.id, kind)
    text = fmt_vars(msg, member, guild, extra)
    if not ge["on"]:
        return (text or None), None
    emb = discord.Embed(
        title=fmt_vars(ge["title"], member, guild, extra)[:256] or None,
        description=(fmt_vars(ge["description"], member, guild, extra) or text or "​")[:4000],
        color=parse_color(ge["color"]), timestamp=discord.utils.utcnow())
    if ge["thumb"]:
        emb.set_thumbnail(url=member.display_avatar.url)
    img = fmt_vars(ge["image"], member, guild, extra)
    if img.startswith("http"):
        emb.set_image(url=img)
    foot = fmt_vars(ge["footer"], member, guild, extra)
    if foot:
        emb.set_footer(text=foot[:2000])
    return (member.mention if kind in ("welcome", "level") and ge["ping"] else None), emb


async def send_greeting(kind, member, guild, extra=None):
    if kind in ("welcome", "goodbye", "level"):    # removed from this bot (moderator-only)
        return
    gc = gcfg(guild.id)
    ch = guild.get_channel(gc[f"{kind}_channel"]) if gc[f"{kind}_channel"] else None
    if not ch:
        return
    content, emb = build_greeting(kind, member, guild, extra)
    if not content and not emb:
        return
    try:
        await ch.send(content, embed=emb, allowed_mentions=discord.AllowedMentions(users=True))
    except discord.HTTPException:
        pass


# ---------- Verification: auto-created Unverified role ----------
async def ensure_unverified(guild, verify_channel):
    """Creates the Unverified role if it's missing, hides every channel from it except the verify channel.
    Returns a dict: role, created, locked, failed, problem."""
    gc = gcfg(guild.id)
    role = guild.get_role(gc["unverified_role"]) if gc.get("unverified_role") else None
    created = False
    if role is None:
        role = discord.utils.get(guild.roles, name="Unverified")
        if role is None:
            role = await guild.create_role(name="Unverified", color=discord.Color.dark_grey(),
                                           reason="Verification setup")
            created = True
        gc["unverified_role"] = role.id
        save_cfg()
    locked = failed = 0
    hide = discord.PermissionOverwrite(view_channel=False)
    for ch in guild.channels:
        if verify_channel and ch.id == verify_channel.id:
            continue
        try:
            await ch.set_permissions(role, overwrite=hide, reason="Unverified: hidden until verified")
            locked += 1
        except discord.HTTPException:
            failed += 1
    if verify_channel:
        try:
            await verify_channel.set_permissions(
                role, overwrite=discord.PermissionOverwrite(view_channel=True, read_message_history=True,
                                                            send_messages=False),
                reason="Unverified: can see the verify channel")
        except discord.HTTPException:
            failed += 1
    return {"role": role, "created": created, "locked": locked, "failed": failed,
            "problem": role_problem(guild, role)}


def unverified_summary(res):
    text = (f"{'Created' if res['created'] else 'Using'} {res['role'].mention} · "
            f"hidden from {res['locked']} channels")
    if res["failed"]:
        text += f" ({res['failed']} skipped — I lack permission there)"
    if res["problem"]:
        text += f"\n⚠️ {res['problem']}"
    return text


async def send_verify_panel(guild, channel):
    msg = gcfg(guild.id).get("verify_msg") or "Click below to verify and get access to the server."
    e = discord.Embed(title="✅ Verification", description=msg, color=discord.Color.green())
    await channel.send(embed=e, view=VerifyView())


# ---------- Rules panel (like the screenshot) ----------
def rules_template():
    wc = CONF["warns"]
    strikes = "\n".join(
        f"`{wc['mute_every'] * n} warnings → {wc['first_mute_hours'] + wc['step_hours'] * (n - 1)}h mute`"
        for n in range(1, 6))
    body = (
        "__**Official Rules**__\n"
        "> Official Rules are rules that should be obeyed in every channel of the server.\n\n"
        "__**Voice Chat (VC) Rules**__\n"
        "> VC Rules are rules that should be obeyed in voice channels, can be punished with "
        "warn, mute or ban if violated.\n\n"
        "__**Strike System**__\n" + strikes + "\n\n"
        "__**Violating ToS**__\n"
        "> Do NOT violate Discord ToS\n> [Discord ToS](https://discord.com/terms)")
    sections = [
        ["Server Rules", "**1.** Be respectful to everyone.\n**2.** No spam, flooding or excessive caps.\n"
                         "**3.** No NSFW, gore or hate speech.\n**4.** No advertising without permission.\n"
                         "**5.** Listen to staff.\n**6.** Follow Discord's Terms of Service."],
        ["VC Rules", "**1.** No mic spam, ear-rape or soundboard abuse.\n"
                     "**2.** Don't record anyone without their consent.\n"
                     "**3.** Don't join voice channels just to harass people.\n**4.** Keep arguments out of VC."],
    ]
    return body, sections


def build_rules_embed(st):
    e = discord.Embed(
        title=(st.get("ru_title") or "Server Rules")[:256],
        description=(st.get("ru_body") or "Use **Load template** or **Edit panel** to write the rules.")[:4000],
        color=parse_color(st.get("ru_color", "ED4245")))
    if st.get("ru_image"):
        e.set_image(url=st["ru_image"])
    return e


# ====================================================================
# EDITABLE NUMBERS (config.json) — used by both dashboards
# ====================================================================
# (id, label, kind, min, max)
CONF_FIELDS = [
    ("anti_nuke.limit", "Anti-nuke: actions before ban", "int", 1, 1000),
    ("anti_nuke.window_seconds", "Anti-nuke: window (seconds)", "int", 1, 86400),
    ("anti_raid.joins", "Anti-raid: joins that trigger it", "int", 1, 1000),
    ("anti_raid.window_seconds", "Anti-raid: join window (seconds)", "int", 1, 86400),
    ("anti_raid.lock_seconds", "Anti-raid: lockdown length (sec)", "int", 1, 86400),
    ("filters.spam_messages", "Spam: messages", "int", 2, 100),
    ("filters.spam_seconds", "Spam: within seconds", "int", 1, 3600),
    ("filters.mention_limit", "Max mentions per message", "int", 1, 1000),
    ("warns.mute_every", "Auto-mute every N warnings", "int", 1, 1000),
    ("warns.first_mute_hours", "First auto-mute (hours)", "int", 1, 672),
    ("warns.step_hours", "Extra hours each time", "int", 0, 672),
    ("warns.stop_after", "Stop auto-mute after N warns", "int", 1, 10000),
    ("economy.daily", "Daily coins (min-max)", "range", 0, 1000000),
    ("economy.daily_cooldown_hours", "Daily cooldown (hours)", "int", 0, 8760),
    ("economy.work", "Work coins (min-max)", "range", 0, 1000000),
    ("economy.work_cooldown_minutes", "Work cooldown (minutes)", "int", 0, 100000),
    ("economy.xp_per_message", "XP per message (min-max)", "range", 0, 10000),
    ("economy.xp_cooldown_seconds", "XP cooldown (seconds)", "int", 0, 86400),
    ("levels.utc_offset_hours", "Time zone (hours from UTC)", "int", -12, 14),
]
CONF_META = {f[0]: f[1:] for f in CONF_FIELDS}
CONF_LABELS = {f[0]: f[1] for f in CONF_FIELDS}
CONF_MODAL_GROUPS = [
    ("🛡️ Anti-nuke & raid", ["anti_nuke.limit", "anti_nuke.window_seconds", "anti_raid.joins",
                             "anti_raid.window_seconds", "anti_raid.lock_seconds"]),
    ("🚫 Filters", ["filters.spam_messages", "filters.spam_seconds", "filters.mention_limit"]),
    ("⚠️ Warnings", ["warns.mute_every", "warns.first_mute_hours", "warns.step_hours", "warns.stop_after"]),
    ("💰 Economy", ["economy.daily", "economy.daily_cooldown_hours", "economy.work",
                    "economy.work_cooldown_minutes", "economy.xp_per_message"]),
    ("✨ XP & time", ["economy.xp_cooldown_seconds", "levels.utc_offset_hours"]),
]


def conf_get(fid):
    grp, key = fid.split(".")
    v = CONF[grp][key]
    return f"{v[0]}-{v[1]}" if isinstance(v, list) else str(v)


def apply_conf():
    """Copy CONF into the live settings so changes work immediately (no restart)."""
    global NUKE_LIMIT, NUKE_WINDOW, RAID_JOINS, RAID_WINDOW, RAID_LOCK_SECONDS
    global SPAM_COUNT, SPAM_WINDOW, MENTION_LIMIT, spam_track
    NUKE_LIMIT, NUKE_WINDOW = CONF["anti_nuke"]["limit"], CONF["anti_nuke"]["window_seconds"]
    RAID_JOINS, RAID_WINDOW = CONF["anti_raid"]["joins"], CONF["anti_raid"]["window_seconds"]
    RAID_LOCK_SECONDS = CONF["anti_raid"]["lock_seconds"]
    SPAM_COUNT, SPAM_WINDOW = CONF["filters"]["spam_messages"], CONF["filters"]["spam_seconds"]
    MENTION_LIMIT = CONF["filters"]["mention_limit"]
    spam_track = collections.defaultdict(lambda: collections.deque(maxlen=30))


def conf_set(values):
    """values = {"group.key": "text"}. Checks everything first, then applies + saves config.json.
    Returns an error text, or None when all good."""
    new = {}
    for fid, raw in values.items():
        meta = CONF_META.get(fid)
        if not meta:
            continue
        label, kind, lo, hi = meta
        try:
            if kind == "range":
                a, b = [int(x) for x in re.split(r"\s*[-,–]\s*", str(raw).strip())]
                if not lo <= a <= b <= hi:
                    raise ValueError
                new[fid] = [a, b]
            else:
                n = int(str(raw).strip())
                if not lo <= n <= hi:
                    raise ValueError
                new[fid] = n
        except ValueError:
            what = "two whole numbers like 100-300 (min first)" if kind == "range" \
                else f"a whole number from {lo} to {hi}"
            return f"{label}: enter {what}."
    for fid, v in new.items():
        grp, key = fid.split(".")
        CONF[grp][key] = v
    if new:
        apply_conf()
        _atomic_dump(FILES["config"], CONF)
    return None


class DashPick(discord.ui.Select):
    """A dropdown whose choices are built by the page; action(view, interaction, values)."""

    def __init__(self, placeholder, options, action, row=3, min_values=1, max_values=1):
        super().__init__(placeholder=placeholder, options=options, min_values=min_values,
                         max_values=max_values, row=row)
        self.action = action

    async def callback(self, i: discord.Interaction):
        await self.action(self.view, i, self.values)


class DashUser(discord.ui.UserSelect):
    def __init__(self, placeholder, setter, row=1):
        super().__init__(placeholder=placeholder, min_values=1, max_values=10, row=row)
        self.setter = setter

    async def callback(self, i: discord.Interaction):
        self.setter(self.view, [u.id for u in self.values])
        await self.view.refresh(i)


# ====================================================================
# ROLE SECURITY (Normal / High / Strict), QUICK SETUP, SETUP CHECKLIST
# ====================================================================
ROLE_SEC_LABELS = {"normal": "🟢 Normal", "high": "🟠 High", "strict": "🔴 Strict"}


def effective_role_rule(guild):
    """The stricter of the dashboard's role-security setting and the Security level (Medium/Strict)."""
    order = {"normal": 0, "high": 1, "strict": 2}
    base, forced = gcfg(guild.id)["role_sec"], sec_of(guild)["role_rule"]
    return forced if forced and order[forced] > order[base] else base


def role_actor_ok(guild, member):
    """May this member add/remove roles under the server's role-security level?"""
    gc = gcfg(guild.id)
    if is_trusted(guild, member.id):
        return True
    rule = effective_role_rule(guild)
    if rule == "high":
        return member.guild_permissions.administrator
    if rule == "strict":
        return any(r.id in gc["role_sec_roles"] for r in member.roles)
    return True


async def role_violation(guild, actor, target, how):
    """Warn (if enabled) + log someone who tried to change roles without being allowed."""
    gc = gcfg(guild.id)
    note = ""
    if sec_of(guild)["strip"] or sec_of(guild)["warn"]:
        note = "\n" + await sec_punish(guild, actor, fmt_vars(gc["role_sec_reason"], target, guild))
    elif gc["role_sec_warn"] and not actor.bot:
        reason = fmt_vars(gc["role_sec_reason"], target, guild)       # !user = the member whose roles were touched
        count = await add_warn(guild, actor, reason, bot.user.id)
        note = f"\n**Warned** ({count} total): {reason}"
    await log(guild, "🔐 Role security",
              f"{actor.mention} tried to change the roles of {target.mention} ({how}).\n"
              f"Level: {ROLE_SEC_LABELS[effective_role_rule(guild)]} • Security: {sec_of(guild)['label']}{note}", discord.Color.dark_red())


async def enforce_role_security(guild, after, by_id, changes):
    gc = gcfg(guild.id)
    if effective_role_rule(guild) == "normal" or not by_id or by_id in (bot.user.id, guild.owner_id, after.id):
        return
    actor = guild.get_member(by_id)
    if actor is None or actor.bot or role_actor_ok(guild, actor):
        return
    if gc["role_sec_revert"]:
        added = [r for a, r in changes if a == "added" and not r.managed]
        removed = [r for a, r in changes if a == "removed" and not r.managed]
        try:
            if added:
                await after.remove_roles(*added, reason="Role security: change not allowed")
            if removed:
                await after.add_roles(*removed, reason="Role security: change not allowed")
        except discord.HTTPException:
            pass
    await role_violation(guild, actor, after, "role change")


async def role_cmd_gate(ctx, target):
    if role_actor_ok(ctx.guild, ctx.author):
        return True
    await role_violation(ctx.guild, ctx.author, target, "role command")
    await ctx.send(f"🔒 Role security ({ROLE_SEC_LABELS[effective_role_rule(ctx.guild)]}): "
                   f"you can't add or remove roles.", delete_after=15)
    return False


async def quick_execute_role(guild):
    role = discord.utils.get(guild.roles, name="Executed") or await guild.create_role(
        name="Executed", color=discord.Color(0x808080), reason="Execute role setup")
    gcfg(guild.id)["execute_role"] = role.id
    save_cfg()
    return role


async def quick_log_channel(guild):
    ow = {guild.default_role: discord.PermissionOverwrite(view_channel=False),
          guild.me: discord.PermissionOverwrite(view_channel=True, send_messages=True, embed_links=True)}
    ch = await guild.create_text_channel("bot-logs", overwrites=ow, reason="Log channel setup")
    gcfg(guild.id)["log_channel"] = ch.id
    save_cfg()
    return ch


NEEDED_PERMS = {"manage_roles": "Manage Roles", "manage_channels": "Manage Channels",
                "kick_members": "Kick Members", "ban_members": "Ban Members",
                "moderate_members": "Timeout Members", "manage_messages": "Manage Messages",
                "view_audit_log": "View Audit Log", "manage_nicknames": "Manage Nicknames"}


def bot_perm_problems(g):
    p = g.me.guild_permissions
    if p.administrator:
        return []
    return [label for k, label in NEEDED_PERMS.items() if not getattr(p, k)]


def setup_checklist(g):
    gc = gcfg(g.id)
    ch = lambda k: bool(g.get_channel(gc.get(k) or 0))
    ro = lambda k: bool(g.get_role(gc.get(k) or 0))
    rows = [
        ("Log channel", ch("log_channel"), "security", "see everything the bot does"),
        ("Verification", ro("verify_role"), "verify", "stop raiders with a verify button"),
        ("Auto-role", ro("autorole"), "autorole", "give new members a role"),
        ("Rules panel", bool(gc.get("rules_panels")), "rules", "post your rules"),
        ("Role picker panel", bool(gc.get("panels")), "roles", "let members pick roles"),
        ("Role security (High/Strict)", gc["role_sec"] != "normal", "rolesec", "stop mods handing out roles"),
        ("Spam/link/mention filter", any(gc["filters"].values()), "security", "turn at least one on"),
    ]
    return [{"label": a, "ok": b, "page": c, "hint": d} for a, b, c, d in rows]


# ====================================================================
# DASHBOARD  (/dashboard) — set up everything from one menu
# ====================================================================
DASH_PAGES = {
    "home": ("🏠", "Overview"),
    "verify": ("✅", "Verification"),
    "autorole": ("🎭", "Auto-role"),
    "roles": ("🎨", "Role picker panel"),
    "rules": ("📜", "Rules panel"),
    "rolesec": ("🔐", "Role security"),
    "staff": ("👮", "Staff roles (mod / admin)"),
    "creators": ("🎥", "Creators & YouTube alerts"),
    "whitelist": ("🧱", "Anti-nuke whitelist"),
    "commands": ("🚫", "Command blocks"),
    "tuning": ("⚙️", "Numbers & limits"),
    "security": ("🛡️", "Logs, filters & prefix"),
}
PR_TITLE = "🎨 Pick your roles"
PR_DESC = "Choose the roles you want from below."


def _on(flag):
    return "🟢 ON" if flag else "⚪ OFF"


async def dash_error(i, error):
    traceback.print_exception(type(error), error, error.__traceback__)
    msg = ("I don't have permission to do that (check my role and permissions)."
           if isinstance(error, discord.Forbidden) else "Something went wrong with that.")
    try:
        if i.response.is_done():
            await i.followup.send(msg, ephemeral=True)
        else:
            await i.response.send_message(msg, ephemeral=True)
    except discord.HTTPException:
        pass


class DashNav(discord.ui.Select):
    def __init__(self, page):
        opts = [discord.SelectOption(label=t, value=k, emoji=em, default=(k == page))
                for k, (em, t) in DASH_PAGES.items()]
        super().__init__(placeholder="Choose a section...", options=opts, row=0)

    async def callback(self, i: discord.Interaction):
        await self.view.refresh(i, self.values[0])


class DashChannel(discord.ui.ChannelSelect):
    def __init__(self, placeholder, setter, row=1):
        super().__init__(placeholder=placeholder, channel_types=[discord.ChannelType.text],
                         min_values=1, max_values=1, row=row)
        self.setter = setter

    async def callback(self, i: discord.Interaction):
        self.setter(self.view, self.values[0].id)
        await self.view.refresh(i)


class DashRole(discord.ui.RoleSelect):
    def __init__(self, placeholder, setter, row=1, max_values=1):
        super().__init__(placeholder=placeholder, min_values=1, max_values=max_values, row=row)
        self.setter = setter

    async def callback(self, i: discord.Interaction):
        err = self.setter(self.view, [r.id for r in self.values])
        if err:
            return await i.response.send_message(err, ephemeral=True)
        await self.view.refresh(i)


class DashButton(discord.ui.Button):
    def __init__(self, label, action, style=discord.ButtonStyle.secondary, row=2):
        super().__init__(label=label, style=style, row=row)
        self.action = action

    async def callback(self, i: discord.Interaction):
        await self.action(self.view, i)


class DashModal(discord.ui.Modal):
    def __init__(self, title, fields, on_done):
        super().__init__(title=title[:45])
        self._inputs, self._done = [], on_done
        for f in fields:
            mx = f.get("max", 100)
            ti = discord.ui.TextInput(
                label=f["label"][:45], default=(f.get("default") or "")[:mx] or None,
                placeholder=(f.get("placeholder") or None), required=f.get("required", False),
                style=discord.TextStyle.paragraph if f.get("long") else discord.TextStyle.short,
                max_length=mx)
            self.add_item(ti)
            self._inputs.append(ti)

    async def on_submit(self, i: discord.Interaction):
        await self._done(i, [t.value.strip() for t in self._inputs])

    async def on_error(self, i: discord.Interaction, error):
        await dash_error(i, error)


def panel_entries(guild, st):
    det = st.get("pr_details", {})
    out = []
    for rid in st.get("pr_roles", []):
        r = guild.get_role(rid)
        if r:
            d = det.get(str(rid), {})
            out.append([r.id, r.name, d.get("emoji", ""), d.get("desc", "")])
    return out


class DashView(discord.ui.View):
    def __init__(self, owner_id, guild, page="home", state=None):
        super().__init__(timeout=900)
        self.owner_id, self.guild, self.page = owner_id, guild, page
        self.state = state if state is not None else {}
        self.add_item(DashNav(page))
        self.controls()

    async def interaction_check(self, i: discord.Interaction):
        if i.user.id != self.owner_id:
            await i.response.send_message("This dashboard isn't yours — run `/dashboard` yourself.", ephemeral=True)
            return False
        return True

    async def on_error(self, i: discord.Interaction, error, item):
        await dash_error(i, error)

    async def refresh(self, i, page=None):
        v = DashView(self.owner_id, self.guild, page or self.page, self.state)
        await i.response.edit_message(content=None, embed=v.embed(), view=v)

    # ----- small display helpers -----
    def _ch(self, cid):
        return f"<#{cid}>" if cid and self.guild.get_channel(cid) else "❌ not set"

    def _role(self, rid, empty="❌ not set"):
        return f"<@&{rid}>" if rid and self.guild.get_role(rid) else empty

    # ================= EMBEDS =================
    def embed(self):
        g, p = self.guild, self.page
        gid, gc, st = g.id, gcfg(g.id), self.state
        e = discord.Embed(color=discord.Color.blurple())
        e.set_footer(text=f"{g.name} • changes save instantly")

        if p == "home":
            e.title = "🏠 Server dashboard"
            e.description = "Choose a section in the menu below to set it up. Everything saves instantly."
            wl, gb, f = greet_cfg(gid, "welcome"), greet_cfg(gid, "goodbye"), gc["filters"]
            e.add_field(name="✅ Verification",
                        value=f"Verified: {self._role(gc['verify_role'])}\n"
                              f"Unverified: {self._role(gc['unverified_role'], 'auto-created on setup')}")
            e.add_field(name="🎭 Auto-role", value=self._role(gc["autorole"]))
            e.add_field(name="🛡️ Security",
                        value=f"Logs: {self._ch(gc['log_channel'])}\nSpam {_on(f['spam'])} · Link {_on(f['link'])}\n"
                              f"Mention {_on(f['mention'])}\nPrefix: `{gc['prefix']}`")
            e.add_field(name="🎨 Panels",
                        value=f"Role panels: {len(gc.get('panels', {}))}\nRules panels: {len(gc.get('rules_panels', {}))}")
            cl = setup_checklist(g)
            e.add_field(name=f"📋 Setup checklist ({sum(c['ok'] for c in cl)}/{len(cl)})", inline=False,
                        value=_clip("\n".join(("✅ " if c["ok"] else "⬜ ") + c["label"]
                                              + ("" if c["ok"] else " — " + c["hint"]) for c in cl), 1000))
            bad = bot_perm_problems(g)
            e.add_field(name="🔧 My permissions", inline=False,
                        value=("⚠️ Missing: " + ", ".join(bad) + " — give my role these in Server Settings → Roles.")
                        if bad else "✅ I have every permission I need.")
            e.add_field(name="💡 Tip", inline=False,
                        value="Press **Next step** to be guided through the setup. Use `/syntax` to see the "
                              "variables for welcome/goodbye/level messages — `!user` pings, `!member` shows the name.")

        elif p in ("welcome", "goodbye", "level"):
            ge = greet_cfg(gid, p)
            e.title = {"welcome": "👋 Welcome message", "goodbye": "🚪 Goodbye message",
                       "level": "📈 Level-up message"}[p]
            e.description = ("Pick the channel, then edit the message. Press the **➕ buttons** at the bottom to add "
                             "a variable: `!user` pings • `!member` shows the name • `!info` shows ID & dates "
                             "• **Syntax** lists them all.")
            if p == "level":
                e.description = ("Sent when a member levels up (100 XP = 1 level). Extra variables: "
                                 "`{level}` and `{xp}`. You can also set the channel with `.slvlc`.\n"
                                 + e.description)
            e.add_field(name="Channel", value=self._ch(gc[f"{p}_channel"]))
            e.add_field(name="Embed", value=_on(ge["on"]))
            e.add_field(name="Avatar thumbnail", value=_on(ge["thumb"]))
            if p != "goodbye":
                e.add_field(name="Ping member", value=_on(ge["ping"]))
            raw = _clip(gc[f"{p}_msg"].replace("`", "'"), 900)
            e.add_field(name="Message", value=f"```{raw}```", inline=False)
            sugs = SYNTAX_SUGGESTIONS[p]
            e.add_field(name="💡 Suggestions (press **Use suggestion** to try the next one)", inline=False,
                        value="\n".join(f"**{n}.** `{_clip(s.replace('`', chr(39)).replace(chr(10), ' ↵ '), 190)}`"
                                        for n, s in enumerate(sugs, 1)))
            if ge["on"]:
                e.add_field(name="Embed settings", inline=False, value=(
                    f"**Title:** {_clip(ge['title'], 100) or '—'}\n"
                    f"**Description:** {_clip(ge['description'], 150) or '(uses the message)'}\n"
                    f"**Color:** #{ge['color']}\n**Image:** {_clip(ge['image'], 80) or '—'}\n"
                    f"**Footer:** {_clip(ge['footer'], 100) or '—'}"))

        elif p == "verify":
            e.title = "✅ Verification"
            e.description = (
                "**How it works**\n"
                "• New members get the **Unverified** role and can only see the verify channel.\n"
                "• They press **Verify** → they get your verified role and **Unverified is removed**.\n"
                "• The Unverified role is created automatically if it doesn't exist.\n\n"
                "**Steps:** 1) pick the verified role 2) pick the verify channel 3) press **Set up & send panel**.\n"
                "⚠️ Setup hides every other channel from the Unverified role (only that role is changed).")
            e.add_field(name="Verified role", value=self._role(gc["verify_role"]))
            e.add_field(name="Unverified role", value=self._role(gc["unverified_role"], "auto-created on setup"))
            e.add_field(name="Verify channel", value=self._ch(gc.get("verify_channel")))
            e.add_field(name="Panel text", value=_clip(gc.get("verify_msg"), 300), inline=False)

        elif p == "autorole":
            e.title = "🎭 Auto-role"
            e.description = "The role every new member gets the moment they join."
            e.add_field(name="Current auto-role", value=self._role(gc["autorole"]))

        elif p == "roles":
            e.title = "🎨 Role picker panel"
            e.description = ("Build a panel where members pick their own roles.\n"
                             "1) pick roles 2) pick a channel 3) tweak style/text 4) **Send panel**.")
            ids = st.get("pr_roles", [])
            e.add_field(name="Roles", value=" ".join(f"<@&{r}>" for r in ids) or "none yet", inline=False)
            e.add_field(name="Channel", value=self._ch(st.get("pr_channel")))
            e.add_field(name="Style", value="Dropdown" if st.get("pr_style", "dropdown") == "dropdown" else "Buttons")
            e.add_field(name="Mode", value="Pick one" if st.get("pr_mode", "multi") == "single" else "Pick many")
            e.add_field(name="Title", value=_clip(st.get("pr_title", PR_TITLE), 200), inline=False)
            if st.get("pr_skipped"):
                e.add_field(name="⚠️ Skipped", value=_clip("\n".join(st["pr_skipped"]), 900), inline=False)
            e.add_field(name="Existing panels", value=str(len(gc.get("panels", {}))))

        elif p == "rules":
            e.title = "📜 Rules panel"
            e.description = ("A rules embed with a **Make a selection** dropdown that opens each section privately.\n"
                             "Press **Load template** to start from an example, then edit it.")
            e.add_field(name="Title", value=_clip(st.get("ru_title", "Server Rules"), 200))
            e.add_field(name="Channel", value=self._ch(st.get("ru_channel")))
            e.add_field(name="Panel text", value=f"{len(st.get('ru_body', ''))} characters")
            secs = st.get("ru_sections", [])
            e.add_field(name=f"Dropdown sections ({len(secs)}/25)", inline=False,
                        value="\n".join(f"• {s[0]}" for s in secs) or "none yet")

        elif p == "rolesec":
            lvl = gc["role_sec"]
            roles_txt = " ".join(f"<@&{r}>" for r in gc["role_sec_roles"] if g.get_role(r)) or "none yet"
            e.title = "🔐 Role security"
            e.description = (
                "Controls who may add or remove roles — in Discord itself and with my `.role` command.\n\n"
                "**🟢 Normal** — anyone with the *Manage Roles* permission.\n"
                "**🟠 High** — only *Administrators*. A mod who tries is undone and warned.\n"
                "**🔴 Strict** — only members with a role you pick below, even admins. "
                "(The server owner is always allowed.)")
            e.add_field(name="Current level", value=ROLE_SEC_LABELS[lvl])
            e.add_field(name="Allowed roles (Strict)", value=roles_txt)
            e.add_field(name="Undo the change", value=_on(gc["role_sec_revert"]))
            e.add_field(name="Warn the offender", value=_on(gc["role_sec_warn"]))
            reason_txt = _clip(gc["role_sec_reason"].replace(chr(96), chr(39)), 200)
            e.add_field(name="Warn reason (!user = the member they touched)", value="`" + reason_txt + "`",
                        inline=False)
            e.add_field(name="ℹ️ Needs", inline=False,
                        value="I need **View Audit Log** + **Manage Roles**, and my role must be above the roles "
                              "I undo. Changes made by bots are ignored.")

        elif p == "tuning":
            e.title = "⚙️ Numbers & limits"
            e.description = ("Anti-nuke, anti-raid, filters, warnings, economy, XP and time zone. "
                             "These apply to every server (saved in config.json) and work instantly. "
                             "Press a button to edit a group.")
            for title, ids in CONF_MODAL_GROUPS:
                e.add_field(name=title, inline=False,
                            value="\n".join(f"{CONF_LABELS[x]}: **{conf_get(x)}**" for x in ids))

        elif p == "shop":
            e.title = "🛒 Shop"
            e.description = ("Items members buy with the buy command. Optionally pick a role first — the item "
                             "will give it — then press **Add / update item**.")
            lines = [f"**{n}** — {d['price']} coins" + (f" → <@&{d['role']}>" if d.get("role") else "")
                     for n, d in gc["shop"].items()]
            e.add_field(name="Items", inline=False, value=_clip("\n".join(lines) or "The shop is empty.", 1000))
            e.add_field(name="Role for the next item", value=self._role(st.get("shop_role"), "none"))

        elif p == "whitelist":
            wl = gc["whitelist_roles"]
            e.title = "🧱 Anti-nuke whitelist"
            e.description = ("Members with these ROLES can do mass bans, kicks or deletes without being auto-banned. "
                             "The server owner and the bot are always safe.")
            e.add_field(name=f"Whitelisted ({len(wl)})", inline=False,
                        value=_clip(" ".join(f"<@&{u}>" for u in wl) or "no roles", 1000))

        elif p == "staff":
            e.title = "👮 Staff roles"
            e.description = ("Pick which roles are **Mods** and which are **Admins**.\n"
                             "**Mods** can use the moderation commands with limits: timeout 1 week at most, "
                             f"{MOD_WARNS_PER_DAY} warns per day, can't remove warnings, no strikes.\n"
                             "**Admins** have full power, including `.strike`, `.unstrike` and `.unwarn`. "
                             "The server owner and the bot owner always have full power.")
            e.add_field(name="👮 Mod roles", inline=False,
                        value=_clip(" ".join(f"<@&{r}>" for r in gc["mod_roles"]) or "none", 1000))
            e.add_field(name="👑 Admin roles", inline=False,
                        value=_clip(" ".join(f"<@&{r}>" for r in gc["admin_roles"]) or "none", 1000))

        elif p == "creators":
            y = yt_cfg(self.guild.id)
            e.title = "🎥 Creators & YouTube alerts"
            e.description = ("**CC** roles can share a video with `/sent`.\n"
                             "**CCM** roles link YouTube channels with `/ytlink`; new uploads are then posted "
                             "automatically (thumbnail + title button, no link, no ping).")
            e.add_field(name="🎥 CC roles", value=_clip(" ".join(f"<@&{r}>" for r in gc["cc_roles"]) or "none", 1000))
            e.add_field(name="🎬 CCM roles", value=_clip(" ".join(f"<@&{r}>" for r in gc["ccm_roles"]) or "none", 1000))
            e.add_field(name="📺 Alert channel", value=f"<#{y['channel']}>" if y["channel"] else "off", inline=False)
            e.add_field(name="📝 Extra text", value=_clip(y.get("text") or "none", 1000), inline=False)
            e.add_field(name=f"🔗 Linked channels ({len(y['feeds'])})", inline=False,
                        value=_clip("\n".join(f"• {f.get('name') or c}" + (f" — <@{f['by']}>" if f.get("by") else "")
                                               for c, f in y["feeds"].items()) or "none", 1000))

        elif p == "commands":
            e.title = "🚫 Command blocks"
            e.description = "Pick a channel, then choose which command categories are blocked there."
            lines = [f"<#{c}> — " + ", ".join(CAT_LABELS.get(x, x) for x in cs)
                     for c, cs in gc["ntc"].items() if cs]
            e.add_field(name="Current blocks", inline=False, value=_clip("\n".join(lines) or "none", 1000))
            e.add_field(name="Selected channel", value=self._ch(st.get("ntc_ch")))

        elif p == "moderation":
            e.title = "🔨 Moderation"
            e.description = (
                "**.execute @member** removes *all* of that member's roles and gives them the role below "
                "(create a **grey** role, e.g. “Executed”, and pick it here).\n"
                "It needs the Moderate Members permission, and the role must be below my role. "
                "The removed roles are listed in the log channel so you can restore them.")
            e.add_field(name="Execute role", value=self._role(gc.get("execute_role")))

        elif p == "security":
            f = gc["filters"]
            e.title = "🛡️ Logs, filters & prefix"
            e.add_field(name="Log channel", value=self._ch(gc["log_channel"]))
            e.add_field(name="Prefix", value=f"`{gc['prefix']}`")
            e.add_field(name="Raid lockdown", value=_on(raid_until.get(gid, 0) > time.time()))
            e.add_field(name="Filters", inline=False,
                        value=f"Anti-spam {_on(f['spam'])}\nAnti-link {_on(f['link'])}\nAnti-mass-mention {_on(f['mention'])}")
        return e

    # ================= CONTROLS =================
    def controls(self):
        p = self.page
        if p in ("welcome", "goodbye", "level"):
            self._greet_controls(p)
        elif p == "moderation":
            self._moderation_controls()
        elif p == "home":
            self._home_controls()
        elif p == "rolesec":
            self._rolesec_controls()
        elif p == "tuning":
            self._tuning_controls()
        elif p == "shop":
            self._shop_controls()
        elif p == "whitelist":
            self._whitelist_controls()
        elif p == "staff":
            self._staff_controls()
        elif p == "creators":
            self._creator_controls()
        elif p == "commands":
            self._commands_controls()
        elif p == "verify":
            self._verify_controls()
        elif p == "autorole":
            self._autorole_controls()
        elif p == "roles":
            self._roles_controls()
        elif p == "rules":
            self._rules_controls()
        elif p == "security":
            self._security_controls()

    # ---------- welcome / goodbye ----------
    def _greet_controls(self, kind):
        gid = self.guild.id
        ge = greet_cfg(gid, kind)
        ok, off = discord.ButtonStyle.success, discord.ButtonStyle.secondary

        def set_ch(v, cid):
            gcfg(gid)[f"{kind}_channel"] = cid
            save_cfg()
        self.add_item(DashChannel("Pick the channel for this message...", set_ch))

        async def edit_msg(v, i):
            async def done(i2, vals):
                gcfg(gid)[f"{kind}_msg"] = vals[0] or DEFAULT_GCFG[f"{kind}_msg"]
                save_cfg()
                await v.refresh(i2)
            await i.response.send_modal(DashModal("Edit message", [
                dict(label="Message (variables allowed)", default=gcfg(gid)[f"{kind}_msg"], long=True, max=1500)], done))

        async def edit_embed(v, i):
            async def done(i2, vals):
                ge["title"], ge["description"] = vals[0], vals[1]
                ge["color"] = f"{parse_color(vals[2]).value:06X}"
                ge["image"], ge["footer"], ge["on"] = clean_url(vals[3], True), vals[4], True
                save_cfg()
                await v.refresh(i2)
            await i.response.send_modal(DashModal("Edit embed", [
                dict(label="Title", default=ge["title"], max=256),
                dict(label="Description (blank = use the message)", default=ge["description"], long=True, max=2000),
                dict(label="Color (hex like 5865F2, or red/green/blue)", default=ge["color"], max=20),
                dict(label="Image link (variables ok)", default=ge["image"], max=500,
                     placeholder="https://... or {user.avatar}"),
                dict(label="Footer", default=ge["footer"], max=200)], done))

        def toggler(field):
            async def act(v, i):
                ge[field] = not ge[field]
                save_cfg()
                await v.refresh(i)
            return act

        async def preview(v, i):
            content, emb = build_greeting(kind, i.user, v.guild, SAMPLE_LEVEL if kind == "level" else None)
            if not content and not emb:
                return await i.response.send_message("The message is empty.", ephemeral=True)
            kw = {"embed": emb} if emb else {}
            await i.response.send_message(content, ephemeral=True,
                                          allowed_mentions=discord.AllowedMentions.none(), **kw)

        async def syntax(v, i):
            await i.response.send_message(embed=syntax_embed(), ephemeral=True)

        async def disable(v, i):
            gcfg(gid)[f"{kind}_channel"] = None
            save_cfg()
            await v.refresh(i)

        async def use_suggestion(v, i):
            sugs = SYNTAX_SUGGESTIONS[kind]
            n = v.state.get(f"sug_{kind}", 0)
            gcfg(gid)[f"{kind}_msg"] = sugs[n % len(sugs)]
            v.state[f"sug_{kind}"] = n + 1
            save_cfg()
            await v.refresh(i)

        self.add_item(DashButton("✏️ Edit message", edit_msg))
        self.add_item(DashButton("🎨 Edit embed", edit_embed))
        self.add_item(DashButton(f"Embed: {'ON' if ge['on'] else 'OFF'}", toggler("on"), ok if ge["on"] else off))
        self.add_item(DashButton(f"Avatar: {'ON' if ge['thumb'] else 'OFF'}", toggler("thumb"),
                                 ok if ge["thumb"] else off))
        if kind != "goodbye":
            self.add_item(DashButton(f"Ping: {'ON' if ge['ping'] else 'OFF'}", toggler("ping"),
                                     ok if ge["ping"] else off))
        self.add_item(DashButton("💡 Use suggestion", use_suggestion, row=3))
        self.add_item(DashButton("👁️ Preview", preview, row=3))
        self.add_item(DashButton("📖 Syntax", syntax, row=3))
        self.add_item(DashButton("🚫 Disable", disable, discord.ButtonStyle.danger, row=3))

        def add_var(var):
            async def act(v, i):
                cur = gcfg(gid)[f"{kind}_msg"]
                sep = "" if (not cur or cur.endswith((" ", "\n"))) else " "
                gcfg(gid)[f"{kind}_msg"] = (cur + sep + var)[:1500]
                save_cfg()
                await v.refresh(i)
            return act
        last = "{level}" if kind == "level" else "{server}"
        for var in ("!user", "!member", "!member_ping", "!info", last):
            self.add_item(DashButton(f"➕ {var}", add_var(var), discord.ButtonStyle.primary, row=4))

    # ---------- verification ----------
    def _verify_controls(self):
        g = self.guild
        gid = g.id

        def set_role(v, ids):
            err = role_problem(g, g.get_role(ids[0]))
            if err:
                return err
            gcfg(gid)["verify_role"] = ids[0]
            save_cfg()
        self.add_item(DashRole("Role members get after verifying...", set_role, row=1))

        def set_ch(v, cid):
            gcfg(gid)["verify_channel"] = cid
            save_cfg()
        self.add_item(DashChannel("Channel for the verify panel...", set_ch, row=2))

        async def edit_text(v, i):
            async def done(i2, vals):
                gcfg(gid)["verify_msg"] = vals[0] or DEFAULT_GCFG["verify_msg"]
                save_cfg()
                await v.refresh(i2)
            await i.response.send_modal(DashModal("Verify panel text", [
                dict(label="Text shown on the panel", default=gcfg(gid).get("verify_msg"), long=True, max=1000)], done))

        async def run_setup(v, i, send_panel):
            gc = gcfg(gid)
            role = g.get_role(gc["verify_role"]) if gc["verify_role"] else None
            ch = g.get_channel(gc["verify_channel"]) if gc.get("verify_channel") else None
            if not role:
                return await i.response.send_message("Pick the verified role first (first menu).", ephemeral=True)
            if not ch:
                return await i.response.send_message("Pick the verify channel first (second menu).", ephemeral=True)
            await i.response.edit_message(
                content="⏳ Setting up verification — creating the Unverified role and locking channels. "
                        "This can take a minute...", view=None)
            try:
                res = await ensure_unverified(g, ch)
                if send_panel:
                    await send_verify_panel(g, ch)
                result = "✅ " + (f"Verify panel sent in {ch.mention}\n" if send_panel else "Channels re-locked\n") \
                    + unverified_summary(res)
            except discord.Forbidden:
                result = ("❌ I'm missing permissions (Manage Roles, Manage Channels, Send Messages) "
                          "or my role is too low.")
            except discord.HTTPException as ex:
                result = f"❌ Discord error: {ex}"
            nv = DashView(v.owner_id, g, "verify", v.state)
            await i.edit_original_response(content=result, embed=nv.embed(), view=nv)

        async def setup_send(v, i):
            await run_setup(v, i, True)

        async def relock(v, i):
            await run_setup(v, i, False)

        async def disable(v, i):
            gc = gcfg(gid)
            gc["verify_role"] = gc["unverified_role"] = None
            save_cfg()
            await v.refresh(i)

        self.add_item(DashButton("🚀 Set up & send panel", setup_send, discord.ButtonStyle.success, row=3))
        self.add_item(DashButton("✏️ Panel text", edit_text, row=3))
        self.add_item(DashButton("🔒 Re-lock channels", relock, row=3))
        self.add_item(DashButton("🚫 Disable", disable, discord.ButtonStyle.danger, row=3))

    # ---------- home: guided setup + one-click helpers ----------
    def _home_controls(self):
        g = self.guild
        gc = gcfg(g.id)
        todo = [c for c in setup_checklist(g) if not c["ok"]]
        if todo:
            async def nxt(v, i):
                await v.refresh(i, todo[0]["page"])
            self.add_item(DashButton(("➡️ Next step: " + todo[0]["label"])[:80], nxt,
                                     discord.ButtonStyle.success, row=1))

        async def quick(v, i, fn, fail):
            await i.response.defer()
            try:
                await fn(g)
            except discord.HTTPException:
                return await i.followup.send(fail, ephemeral=True)
            nv = DashView(v.owner_id, g, "home", v.state)
            await i.edit_original_response(embed=nv.embed(), view=nv)

        if not g.get_channel(gc["log_channel"] or 0):
            async def mk_log(v, i):
                await quick(v, i, quick_log_channel, "I couldn't create it (I need Manage Channels).")
            self.add_item(DashButton("⚡ Create #bot-logs", mk_log, row=1))

    # ---------- role security ----------
    def _rolesec_controls(self):
        g = self.guild
        gid = g.id

        def set_roles(v, ids):
            good = [r for r in ids if g.get_role(r) and not g.get_role(r).is_default()
                    and not g.get_role(r).managed]
            if not good:
                return "Pick a normal role (not @everyone or a bot role)."
            gcfg(gid)["role_sec_roles"] = good
            save_cfg()
        self.add_item(DashRole("Roles allowed to give roles (Strict)...", set_roles, row=1, max_values=10))

        def level_btn(key):
            async def act(v, i):
                gc = gcfg(gid)
                if key == "strict" and not gc["role_sec_roles"]:
                    return await i.response.send_message(
                        "Pick at least one allowed role first (the menu above) — otherwise only the owner "
                        "could give roles.", ephemeral=True)
                gc["role_sec"] = key
                save_cfg()
                await v.refresh(i)
            return act
        cur = gcfg(gid)["role_sec"]
        styles = {"normal": discord.ButtonStyle.success, "high": discord.ButtonStyle.primary,
                  "strict": discord.ButtonStyle.danger}
        for key, label in ROLE_SEC_LABELS.items():
            self.add_item(DashButton(label, level_btn(key), styles[key] if cur == key
                                     else discord.ButtonStyle.secondary, row=2))

        def toggle(field):
            async def act(v, i):
                gc = gcfg(gid)
                gc[field] = not gc[field]
                save_cfg()
                await v.refresh(i)
            return act

        async def edit_reason(v, i):
            async def done(i2, vals):
                gcfg(gid)["role_sec_reason"] = vals[0] or DEFAULT_GCFG["role_sec_reason"]
                save_cfg()
                await v.refresh(i2)
            await i.response.send_modal(DashModal("Warn reason", [
                dict(label="Reason (!user = the member they touched)", default=gcfg(gid)["role_sec_reason"],
                     max=200, required=True)], done))

        async def clear_roles(v, i):
            gc = gcfg(gid)
            gc["role_sec_roles"] = []
            if gc["role_sec"] == "strict":
                gc["role_sec"] = "high"
            save_cfg()
            await v.refresh(i)

        ok, off = discord.ButtonStyle.success, discord.ButtonStyle.secondary
        gc = gcfg(gid)
        self.add_item(DashButton(f"Undo change: {'ON' if gc['role_sec_revert'] else 'OFF'}",
                                 toggle("role_sec_revert"), ok if gc["role_sec_revert"] else off, row=3))
        self.add_item(DashButton(f"Warn: {'ON' if gc['role_sec_warn'] else 'OFF'}",
                                 toggle("role_sec_warn"), ok if gc["role_sec_warn"] else off, row=3))
        self.add_item(DashButton("✏️ Warn reason", edit_reason, row=3))
        self.add_item(DashButton("🧹 Clear allowed roles", clear_roles, row=3))

    # ---------- numbers & limits ----------
    def _tuning_controls(self):
        for title, ids in CONF_MODAL_GROUPS:
            def make(title=title, ids=ids):
                async def act(v, i):
                    async def done(i2, vals):
                        err = conf_set(dict(zip(ids, vals)))
                        if err:
                            return await i2.response.send_message("⚠️ " + err, ephemeral=True)
                        await v.refresh(i2)
                    await i.response.send_modal(DashModal(title, [
                        dict(label=CONF_LABELS[x], default=conf_get(x), max=20, required=True)
                        for x in ids], done))
                return act
            self.add_item(DashButton(title, make(), row=1))

    # ---------- shop ----------
    def _shop_controls(self):
        g, st = self.guild, self.state
        gid = g.id

        def set_role(v, ids):
            err = role_problem(g, g.get_role(ids[0]))
            if err:
                return err
            st["shop_role"] = ids[0]
        self.add_item(DashRole("Role the next item gives (optional)...", set_role, row=1))

        async def add(v, i):
            async def done(i2, vals):
                try:
                    price = int(vals[1])
                except ValueError:
                    price = 0
                if not vals[0] or not 1 <= price <= 1000000:
                    return await i2.response.send_message(
                        "Give a name and a price from 1 to 1000000.", ephemeral=True)
                gcfg(gid)["shop"][vals[0]] = {"price": price, "role": st.get("shop_role")}
                save_cfg()
                await v.refresh(i2)
            await i.response.send_modal(DashModal("Add / update shop item", [
                dict(label="Item name", max=80, required=True),
                dict(label="Price (coins)", max=8, required=True)], done))

        async def no_role(v, i):
            st.pop("shop_role", None)
            await v.refresh(i)
        self.add_item(DashButton("➕ Add / update item", add, discord.ButtonStyle.success, row=2))
        self.add_item(DashButton("No role reward", no_role, row=2))
        names = list(gcfg(gid)["shop"])[:25]
        if names:
            async def remove(v, i, vals):
                gcfg(gid)["shop"].pop(vals[0], None)
                save_cfg()
                await v.refresh(i)
            self.add_item(DashPick("Remove an item...",
                                   [discord.SelectOption(label=n[:100], value=n[:100]) for n in names],
                                   remove, row=3))

    # ---------- staff roles (mod / admin) ----------
    def _staff_controls(self):
        gid = self.guild.id

        def maker(key):
            def setter(v, ids):
                gcfg(gid)[key] = [r for r in ids if r != gid][:10]
                save_cfg()
            return setter

        def clearer(key, label, row):
            b = discord.ui.Button(label=label, style=discord.ButtonStyle.secondary, row=row)

            async def cb(i):
                gcfg(gid)[key] = []
                save_cfg()
                await self.refresh(i)
            b.callback = cb
            return b
        self.add_item(DashRole("Pick the MOD roles...", maker("mod_roles"), row=1, max_values=10))
        self.add_item(DashRole("Pick the ADMIN roles...", maker("admin_roles"), row=2, max_values=10))
        self.add_item(clearer("mod_roles", "Clear mod roles", 3))
        self.add_item(clearer("admin_roles", "Clear admin roles", 3))

    # ---------- creators: CC / CCM roles + YouTube alerts ----------
    def _creator_controls(self):
        gid = self.guild.id
        y = yt_cfg(gid)

        def maker(key):
            def setter(v, ids):
                gcfg(gid)[key] = [r for r in ids if r != gid][:10]
                save_cfg()
            return setter

        def set_ch(v, cid):
            y["channel"] = cid
            save_cfg()

        async def alerts_off(v, i):
            y["channel"] = None
            save_cfg()
            await v.refresh(i)

        async def edit_text(v, i):
            async def done(i2, vals):
                y["text"] = vals[0]
                save_cfg()
                await v.refresh(i2)
            await i.response.send_modal(DashModal("Alert extra text", [
                dict(label="Text sent with every new upload (no pings)", default=y.get("text", ""), long=True, max=500,
                     placeholder="New video is out! Go watch 👇")], done))

        async def add_channel(v, i):
            async def done(i2, vals):
                await i2.response.defer(ephemeral=True)
                res = await yt_resolve(vals[0])
                if not res:
                    return await i2.followup.send("I couldn't find that YouTube channel.", ephemeral=True)
                y["feeds"][res[0]] = {"by": None, "name": res[1], "last": res[2]}
                save_cfg()
                await i2.followup.send(f"Linked **{res[1]}** ✅ (press any button to refresh)", ephemeral=True)
            await i.response.send_modal(DashModal("Link a YouTube channel", [
                dict(label="Channel link or @handle", required=True, max=200, placeholder="https://youtube.com/@name")], done))

        async def remove_channel(v, i):
            async def done(i2, vals):
                t = vals[0].lower()
                gone = [c for c, f in y["feeds"].items() if t and (t == c.lower() or t == (f.get("name") or "").lower())]
                for c in gone:
                    del y["feeds"][c]
                save_cfg()
                await v.refresh(i2)
            await i.response.send_modal(DashModal("Unlink a YouTube channel", [
                dict(label="Channel name (as listed) or its UC id", required=True, max=100)], done))

        self.add_item(DashRole("Pick the CC roles (can use /sent)...", maker("cc_roles"), row=1, max_values=10))
        self.add_item(DashRole("Pick the CCM roles (can use /ytlink)...", maker("ccm_roles"), row=2, max_values=10))
        self.add_item(DashChannel("Pick the YouTube alert channel...", set_ch, row=3))
        self.add_item(DashButton("➕ Link channel", add_channel, discord.ButtonStyle.success, row=4))
        self.add_item(DashButton("➖ Unlink", remove_channel, row=4))
        self.add_item(DashButton("📝 Extra text", edit_text, row=4))
        self.add_item(DashButton("🔕 Alerts off", alerts_off, row=4))
        self.add_item(DashButton("Clear CC/CCM", lambda v, i: clear_both(v, i), discord.ButtonStyle.danger, row=4))

        async def clear_both(v, i):
            gcfg(gid)["cc_roles"], gcfg(gid)["ccm_roles"] = [], []
            save_cfg()
            await v.refresh(i)

    # ---------- anti-nuke whitelist ----------
    def _whitelist_controls(self):
        g = self.guild
        gid = g.id

        def add(v, ids):
            wl = gcfg(gid)["whitelist_roles"]
            for u in ids:
                if u not in wl:
                    wl.append(u)
            save_cfg()
        self.add_item(DashRole("Add roles to the whitelist...", add, max_values=10))
        wl = gcfg(gid)["whitelist_roles"][:25]
        if wl:
            async def remove(v, i, vals):
                w = gcfg(gid)["whitelist_roles"]
                for x in vals:
                    if int(x) in w:
                        w.remove(int(x))
                save_cfg()
                await v.refresh(i)
            opts = []
            for u in wl:
                r = g.get_role(u)
                opts.append(discord.SelectOption(label=(r.name if r else f"Role {u}")[:100], value=str(u)))
            self.add_item(DashPick("Remove from the whitelist...", opts, remove, row=2, max_values=len(opts)))

    # ---------- command blocks (per channel) ----------
    def _commands_controls(self):
        st, gid = self.state, self.guild.id

        def set_ch(v, cid):
            st["ntc_ch"] = cid
        self.add_item(DashChannel("Channel to configure...", set_ch, row=1))
        cid = st.get("ntc_ch")
        if cid and self.guild.get_channel(cid):
            cur = gcfg(gid)["ntc"].get(str(cid), [])

            async def apply(v, i, vals):
                g = gcfg(gid)
                if vals:
                    g["ntc"][str(cid)] = list(vals)
                else:
                    g["ntc"].pop(str(cid), None)
                save_cfg()
                await v.refresh(i)
            opts = [discord.SelectOption(label=l, value=k, default=k in cur) for k, l in CAT_LABELS.items()]
            self.add_item(DashPick("Categories to BLOCK there (none = allow everything)...", opts, apply,
                                   row=2, min_values=0, max_values=len(opts)))

    # ---------- moderation (.execute role) ----------
    def _moderation_controls(self):
        g = self.guild
        gid = g.id

        def set_role(v, ids):
            err = role_problem(g, g.get_role(ids[0]))
            if err:
                return err
            gcfg(gid)["execute_role"] = ids[0]
            save_cfg()
        self.add_item(DashRole("Grey role given by .execute...", set_role))

        async def disable(v, i):
            gcfg(gid)["execute_role"] = None
            save_cfg()
            await v.refresh(i)
        self.add_item(DashButton("🚫 Disable .execute", disable, discord.ButtonStyle.danger))

    # ---------- auto-role ----------
    def _autorole_controls(self):
        g = self.guild
        gid = g.id

        def set_role(v, ids):
            err = role_problem(g, g.get_role(ids[0]))
            if err:
                return err
            gcfg(gid)["autorole"] = ids[0]
            save_cfg()
        self.add_item(DashRole("Role new members get...", set_role))

        async def disable(v, i):
            gcfg(gid)["autorole"] = None
            save_cfg()
            await v.refresh(i)
        self.add_item(DashButton("🚫 Disable auto-role", disable, discord.ButtonStyle.danger))

    # ---------- role picker builder ----------
    def _roles_controls(self):
        g, st = self.guild, self.state
        gid = g.id
        ok, off = discord.ButtonStyle.success, discord.ButtonStyle.secondary

        def pick_roles(v, ids):
            good, bad = [], []
            for rid in ids:
                err = role_problem(g, g.get_role(rid), strict=True)
                (bad.append(err) if err else good.append(rid))
            if not good:
                return bad[0]
            st["pr_roles"], st["pr_skipped"] = good, bad
        self.add_item(DashRole("Pick the roles for the panel (up to 25)...", pick_roles, row=1, max_values=25))

        def set_ch(v, cid):
            st["pr_channel"] = cid
        self.add_item(DashChannel("Channel to post the panel in...", set_ch, row=2))

        async def flip_style(v, i):
            st["pr_style"] = "buttons" if st.get("pr_style", "dropdown") == "dropdown" else "dropdown"
            await v.refresh(i)

        async def flip_mode(v, i):
            st["pr_mode"] = "single" if st.get("pr_mode", "multi") == "multi" else "multi"
            await v.refresh(i)

        async def edit_text(v, i):
            async def done(i2, vals):
                st["pr_title"] = vals[0] or PR_TITLE
                st["pr_desc"] = vals[1]
                st["pr_color"] = f"{parse_color(vals[2]).value:06X}"
                await v.refresh(i2)
            await i.response.send_modal(DashModal("Panel text", [
                dict(label="Title", default=st.get("pr_title", PR_TITLE), max=100),
                dict(label="Description", default=st.get("pr_desc", PR_DESC), long=True, max=1000),
                dict(label="Color (hex like 5865F2, or red/green/blue)", default=st.get("pr_color", "5865F2"),
                     max=20)], done))

        async def edit_details(v, i):
            roles = [g.get_role(r) for r in st.get("pr_roles", [])]
            roles = [r for r in roles if r]
            if not roles:
                return await i.response.send_message("Pick the roles first.", ephemeral=True)
            det = st.get("pr_details", {})
            lines = "\n".join(f"{r.name} | {det.get(str(r.id), {}).get('emoji', '')} | "
                              f"{det.get(str(r.id), {}).get('desc', '')}" for r in roles)

            async def done(i2, vals):
                by_name = {r.name.lower(): r for r in roles}
                out = {}
                for line in vals[0].splitlines():
                    parts = [x.strip() for x in line.split("|")]
                    role = by_name.get(parts[0].lstrip("@").lower()) if parts and parts[0] else None
                    if role:
                        out[str(role.id)] = {"emoji": clean_emoji(parts[1]) if len(parts) > 1 else "",
                                             "desc": parts[2][:100] if len(parts) > 2 else ""}
                st["pr_details"] = out
                await v.refresh(i2)
            await i.response.send_modal(DashModal("Emoji & descriptions", [
                dict(label="One line per role: name | emoji | text", default=lines, long=True, max=4000,
                     placeholder="Gamer | 🎮 | Get pinged for game nights")], done))

        async def preview(v, i):
            entries = panel_entries(g, st)
            if not entries:
                return await i.response.send_message("Pick the roles first.", ephemeral=True)
            emb = build_panel_embed(st.get("pr_title", PR_TITLE), st.get("pr_desc", PR_DESC),
                                    st.get("pr_color", "5865F2"), entries, st.get("pr_mode", "multi"))
            await i.response.send_message(embed=emb, ephemeral=True)

        async def send(v, i):
            entries = panel_entries(g, st)
            ch = g.get_channel(st.get("pr_channel") or 0)
            if not entries:
                return await i.response.send_message("Pick at least one role first.", ephemeral=True)
            if not ch:
                return await i.response.send_message("Pick the channel first.", ephemeral=True)
            style, mode = st.get("pr_style", "dropdown"), st.get("pr_mode", "multi")
            emb = build_panel_embed(st.get("pr_title", PR_TITLE), st.get("pr_desc", PR_DESC),
                                    st.get("pr_color", "5865F2"), entries, mode)
            try:
                msg = await ch.send(embed=emb, view=RolePanelView(entries, style, mode))
            except discord.HTTPException as ex:
                return await i.response.send_message(f"Couldn't send the panel: {ex}", ephemeral=True)
            gcfg(gid).setdefault("panels", {})[str(msg.id)] = {
                "channel": ch.id, "roles": entries, "style": style, "mode": mode}
            save_cfg()
            await i.response.send_message(f"✅ Role panel sent in {ch.mention}", ephemeral=True)
            await log(g, "🎭 Role panel created", f"{i.user.mention} in {ch.mention}: "
                      + ", ".join(r[1] for r in entries))

        async def clear(v, i):
            for k in [k for k in st if k.startswith("pr_")]:
                del st[k]
            await v.refresh(i)

        style_buttons = st.get("pr_style", "dropdown") == "buttons"
        single = st.get("pr_mode", "multi") == "single"
        self.add_item(DashButton(f"Style: {'Buttons' if style_buttons else 'Dropdown'}", flip_style, row=3))
        self.add_item(DashButton(f"Mode: {'Pick one' if single else 'Pick many'}", flip_mode, row=3))
        self.add_item(DashButton("✏️ Text", edit_text, row=3))
        self.add_item(DashButton("🏷️ Emoji & descriptions", edit_details, row=3))
        self.add_item(DashButton("🚀 Send panel", send, ok, row=4))
        self.add_item(DashButton("👁️ Preview", preview, row=4))
        self.add_item(DashButton("🗑️ Clear", clear, discord.ButtonStyle.danger, row=4))

    # ---------- rules panel builder ----------
    def _rules_controls(self):
        g, st = self.guild, self.state
        gid = g.id

        def set_ch(v, cid):
            st["ru_channel"] = cid
        self.add_item(DashChannel("Channel to post the rules in...", set_ch))

        async def edit_panel(v, i):
            async def done(i2, vals):
                st["ru_title"] = vals[0] or "Server Rules"
                st["ru_color"] = f"{parse_color(vals[1], 0xED4245).value:06X}"
                st["ru_image"] = clean_url(vals[2])
                st["ru_body"] = vals[3]
                await v.refresh(i2)
            await i.response.send_modal(DashModal("Rules panel", [
                dict(label="Title", default=st.get("ru_title", "Server Rules"), max=256),
                dict(label="Color (hex like ED4245, or red/blue)", default=st.get("ru_color", "ED4245"), max=20),
                dict(label="Image link (optional)", default=st.get("ru_image", ""), max=500),
                dict(label="Panel text (Discord markdown works)", default=st.get("ru_body", ""), long=True,
                     max=4000, placeholder="__**Official Rules**__\n> text here")], done))

        async def add_section(v, i):
            if len(st.get("ru_sections", [])) >= 25:
                return await i.response.send_message("25 sections is the dropdown limit.", ephemeral=True)

            async def done(i2, vals):
                if not vals[0] or not vals[1]:
                    return await i2.response.send_message("Title and text can't be empty.", ephemeral=True)
                st.setdefault("ru_sections", []).append([vals[0], vals[1]])
                await v.refresh(i2)
            await i.response.send_modal(DashModal("Add dropdown section", [
                dict(label="Section name (shown in the dropdown)", max=100, required=True),
                dict(label="Rules text", long=True, max=4000, required=True)], done))

        async def remove_last(v, i):
            if st.get("ru_sections"):
                st["ru_sections"].pop()
            await v.refresh(i)

        async def template(v, i):
            body, sections = rules_template()
            st["ru_title"], st["ru_color"], st["ru_body"] = "Server Rules", "ED4245", body
            st["ru_sections"] = sections
            await v.refresh(i)

        async def preview(v, i):
            await i.response.send_message(embed=build_rules_embed(st), ephemeral=True)

        async def send(v, i):
            ch = g.get_channel(st.get("ru_channel") or 0)
            if not ch:
                return await i.response.send_message("Pick the channel first.", ephemeral=True)
            if not st.get("ru_body"):
                return await i.response.send_message("Write the panel text first (Edit panel or Load template).",
                                                     ephemeral=True)
            if not st.get("ru_sections"):
                return await i.response.send_message("Add at least one dropdown section first.", ephemeral=True)
            try:
                msg = await ch.send(embed=build_rules_embed(st), view=RulesView(st["ru_sections"]))
            except discord.HTTPException as ex:
                return await i.response.send_message(f"Couldn't send the panel: {ex}", ephemeral=True)
            gcfg(gid).setdefault("rules_panels", {})[str(msg.id)] = {
                "sections": [list(s) for s in st["ru_sections"]]}
            save_cfg()
            await i.response.send_message(f"✅ Rules panel sent in {ch.mention}", ephemeral=True)

        async def clear(v, i):
            for k in [k for k in st if k.startswith("ru_")]:
                del st[k]
            await v.refresh(i)

        self.add_item(DashButton("✏️ Edit panel", edit_panel))
        self.add_item(DashButton("➕ Add section", add_section))
        self.add_item(DashButton("➖ Remove last", remove_last))
        self.add_item(DashButton("📋 Load template", template))
        self.add_item(DashButton("🚀 Send panel", send, discord.ButtonStyle.success, row=3))
        self.add_item(DashButton("👁️ Preview", preview, row=3))
        self.add_item(DashButton("🗑️ Clear", clear, discord.ButtonStyle.danger, row=3))

    # ---------- logs, filters, prefix ----------
    def _security_controls(self):
        gid = self.guild.id
        gc = gcfg(gid)
        ok, off = discord.ButtonStyle.success, discord.ButtonStyle.secondary

        def set_log(v, cid):
            gcfg(gid)["log_channel"] = cid
            save_cfg()
        self.add_item(DashChannel("Channel for logs...", set_log))

        def filt(name):
            async def act(v, i):
                f = gcfg(gid)["filters"]
                f[name] = not f[name]
                save_cfg()
                await v.refresh(i)
            return act

        async def raid(v, i):
            raid_until[gid] = 0 if raid_until.get(gid, 0) > time.time() else time.time() + 3600
            await v.refresh(i)

        async def prefix(v, i):
            async def done(i2, vals):
                if vals[0]:
                    gcfg(gid)["prefix"] = vals[0][:5]
                    save_cfg()
                await v.refresh(i2)
            await i.response.send_modal(DashModal("Prefix", [
                dict(label="Prefix for text commands (1-5 characters)", default=gcfg(gid)["prefix"], max=5,
                     required=True)], done))

        async def no_logs(v, i):
            gcfg(gid)["log_channel"] = None
            save_cfg()
            await v.refresh(i)

        for name in ("spam", "link", "mention"):
            on = gc["filters"][name]
            self.add_item(DashButton(f"Anti-{name}: {'ON' if on else 'OFF'}", filt(name), ok if on else off))
        raid_on = raid_until.get(gid, 0) > time.time()
        self.add_item(DashButton(f"Raid lockdown: {'ON' if raid_on else 'OFF'}", raid,
                                 discord.ButtonStyle.danger if raid_on else off))
        self.add_item(DashButton("✏️ Prefix", prefix))
        self.add_item(DashButton("🚫 Disable logs", no_logs, discord.ButtonStyle.danger, row=3))


@bot.tree.command(name="dashboard", description="Open the server dashboard — set up everything from one menu")
@app_commands.default_permissions(administrator=True)
@app_commands.guild_only()
async def dashboard(i: discord.Interaction):
    if staff_level(i.guild, i.user) != "owner":
        return await i.response.send_message("Only the server owner or the bot owner can open the dashboard.", ephemeral=True)
    v = DashView(i.user.id, i.guild)
    await i.response.send_message(embed=v.embed(), view=v, ephemeral=True)


@bot.tree.command(name="syntax", description="Show the variables you can use in welcome/goodbye/level messages")
async def syntax_cmd(i: discord.Interaction):
    await i.response.send_message(embed=syntax_embed(), ephemeral=True)


DASH_HTML = r'''<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Bot Dashboard</title>
<style>
:root{--bg:#121315;--s1:#1a1b1e;--s2:#222327;--s3:#2b2c31;--line:rgba(236,236,232,.08);--text:#ecece8;--sub:#a6a8a3;--mute:#7c7e77;--acc:#5fc4a4;--accink:#0f1f19;--ok:#5fc4a4;--bad:#e5766c;--r:8px;--ease:cubic-bezier(.2,.7,.2,1)}
*{box-sizing:border-box}
body{margin:0;background:var(--bg);color:var(--text);font:14px/1.5 "Inter","Segoe UI",system-ui,sans-serif;font-variant-numeric:tabular-nums}
.shell{display:grid;grid-template-columns:248px 1fr;min-height:100vh;max-width:1440px;margin:0 auto}
.nav{padding:20px 16px;border-right:1px solid var(--line);position:sticky;top:0;height:100vh;overflow-y:auto;display:flex;flex-direction:column;gap:4px}
.brand{display:flex;align-items:center;gap:8px;font-size:15px;font-weight:600;margin-bottom:16px}
.dot{width:8px;height:8px;border-radius:50%;background:var(--ok);flex:none}
.nav select{margin-bottom:8px}
.grp{font-size:12px;color:var(--mute);margin:20px 0 8px 8px}
.nav .tab{display:block;width:100%;text-align:left;background:none;color:var(--sub);font-weight:400;padding:0 8px;height:32px;line-height:32px;border-radius:6px;margin-bottom:2px;border:1px solid transparent;transition:background-color .12s var(--ease),color .12s var(--ease)}
.nav .tab:hover{background:var(--s2);color:var(--text)}
.nav .tab.on{background:var(--s2);color:var(--text);border-color:var(--line)}
.nav .out{margin-top:auto}
.main{padding:32px;min-width:0;max-width:960px}
h1{font-size:20px;font-weight:500;margin:0 0 24px}
h3{font-size:15px;font-weight:500;margin:24px 0 8px}
.card{background:var(--s1);border:1px solid var(--line);border-radius:12px;padding:24px}
.field{margin-bottom:16px}
.field label{display:block;font-weight:500;margin-bottom:4px}
.field small{display:block;color:var(--mute);margin-top:4px}
input[type=text],input[type=password],select,textarea{width:100%;background:var(--s2);color:var(--text);border:1px solid var(--line);border-radius:var(--r);padding:8px 12px;font:inherit;transition:border-color .12s var(--ease)}
input:focus,select:focus,textarea:focus,button:focus-visible{outline:2px solid var(--acc);outline-offset:1px}
textarea{resize:vertical}
button{background:var(--text);color:#161718;border:0;border-radius:var(--r);padding:8px 16px;font:inherit;font-weight:500;cursor:pointer;transition:opacity .12s var(--ease),background-color .12s var(--ease)}
button:hover{opacity:.88} button:active{transform:scale(.98)}
button.green{background:var(--acc);color:var(--accink)} button.red{background:transparent;color:var(--bad);border:1px solid rgba(229,118,108,.4)} button.grey{background:var(--s3);color:var(--text)}
.btns{display:flex;gap:8px;flex-wrap:wrap;margin-top:8px}
.chk{display:flex;gap:8px;align-items:center;margin:8px 0;font-weight:400}
.chk input{width:16px;height:16px;accent-color:var(--acc)}
.preview{background:var(--s2);border:1px solid var(--line);border-radius:var(--r);padding:12px;margin:8px 0 16px;white-space:pre-wrap;word-break:break-word}
.preview .emb{border-left:4px solid var(--acc);background:var(--s1);border-radius:4px;padding:12px;margin-top:8px}
.preview .emb b{display:block;margin-bottom:4px;font-weight:500}
.preview .emb i{display:block;color:var(--mute);font-size:12px;font-style:normal;margin-top:8px}
.rrow{display:grid;grid-template-columns:1.3fr 72px 1.5fr;gap:8px;align-items:center;margin-bottom:8px}
.sec{background:var(--s2);border:1px solid var(--line);border-radius:var(--r);padding:12px;margin-bottom:8px;display:flex;flex-wrap:wrap;gap:8px;align-items:center}
.sec>code,.sec>input,.sec>textarea,.sec>.preview{flex:1 1 100%}
.sec input,.sec textarea{background:var(--s1)}
.toast{position:fixed;left:50%;bottom:24px;transform:translateX(-50%);background:var(--text);color:#161718;padding:8px 16px;border-radius:var(--r);z-index:9;max-width:90vw;font-weight:500;animation:up .2s var(--ease)}
.toast.bad{background:var(--bad);color:#1a0d0b}
@keyframes up{from{opacity:0;transform:translate(-50%,6px)}}
details{margin-top:8px;color:var(--sub)} summary{cursor:pointer}
code{background:var(--s3);padding:1px 6px;border-radius:4px;color:var(--text);font:12px ui-monospace,Consolas,monospace}
.chip{background:var(--s3);color:var(--sub);padding:2px 8px;margin:2px;font:12px ui-monospace,Consolas,monospace;font-weight:400;border:1px solid var(--line)}
.login{max-width:360px;margin:20vh auto}
h3.first,.card>div>p:first-child{margin-top:0}
.list{margin-top:16px}
.sec.warn{border-color:rgba(229,118,108,.4)}
.pick{max-height:240px;overflow-y:auto;background:var(--s2);border:1px solid var(--line);border-radius:var(--r);padding:4px 12px;margin-top:8px}
.pick .chk{margin:0;height:32px}
.login h1{margin-bottom:8px}
.login p{color:var(--sub);margin:0 0 16px}
.stat{display:flex;align-items:center;gap:8px}
.mono{font-family:ui-monospace,Consolas,monospace;color:var(--mute);font-size:12px}
body{background:radial-gradient(1200px 500px at 70% -10%,rgba(95,196,164,.07),transparent 60%),var(--bg)}
.nav{background:rgba(18,19,21,.6);backdrop-filter:blur(8px)}
.nav .tab.on{box-shadow:inset 2px 0 0 var(--acc)}
.dot{box-shadow:0 0 0 3px rgba(95,196,164,.18)}
.head{display:flex;align-items:center;gap:12px;margin-bottom:24px}.head h1{margin:0}
.pill{font-size:12px;color:var(--sub);background:var(--s2);border:1px solid var(--line);border-radius:999px;padding:2px 10px;white-space:nowrap;overflow:hidden;text-overflow:ellipsis;max-width:50%}
.card{box-shadow:0 1px 0 rgba(255,255,255,.03) inset,0 12px 32px -16px rgba(0,0,0,.6);animation:fade .18s var(--ease)}
@keyframes fade{from{opacity:0;transform:translateY(4px)}}
.sec{transition:border-color .12s var(--ease)} .sec:hover{border-color:rgba(236,236,232,.16)}
.field label{font-size:13px;color:var(--text)}
.cmd{display:grid;grid-template-columns:auto 1fr auto;gap:4px 12px;align-items:baseline;padding:10px 4px;border-bottom:1px solid var(--line)}
.cmd .mono{grid-column:2}.cmd .cdesc{grid-column:1/3;color:var(--sub)}.cmd code{font-size:13px}
.cmd .tag{grid-column:3;grid-row:1;font-size:11px;color:var(--mute);border:1px solid var(--line);border-radius:999px;padding:0 8px}
.badge{font-size:11px;border-radius:999px;padding:1px 8px;border:1px solid var(--line)}.badge.ok{color:var(--ok);border-color:rgba(95,196,164,.35)}.badge.todo{color:#e3b35f;border-color:rgba(227,179,95,.35)}
.bar{height:6px;background:var(--s3);border-radius:999px;overflow:hidden;margin:0 0 16px}.bar i{display:block;height:100%;background:var(--acc);transition:width .3s var(--ease)}
.loading{display:flex;gap:10px;align-items:center;justify-content:center;height:60vh;color:var(--sub)}
.spin{width:16px;height:16px;border:2px solid var(--s3);border-top-color:var(--acc);border-radius:50%;animation:rot .7s linear infinite}
@keyframes rot{to{transform:rotate(360deg)}}
@media(max-width:760px){.shell{grid-template-columns:1fr}.nav{position:static;height:auto;border-right:0;border-bottom:1px solid var(--line);flex-direction:row;flex-wrap:wrap;align-items:center}.nav .grp{display:none}.nav .tab{width:auto;margin:0}.nav .out{margin-top:0}.nav select{flex:1 1 100%}.main{padding:16px}.card{padding:16px}}
@media(prefers-reduced-motion:reduce){*{transition:none!important;animation:none!important}}
</style>
</head>
<body>
<div id="app"></div>
<script>
const S = {gid: null, data: null, tab: (location.hash.slice(1) || "home"), guilds: [], cache: {}};
const TABS = [["Server",[["home","Overview"],["cmdlist","All commands"],["rules","Rules"],["roles","Role panel"]]],
  ["Creators",[["youtube","YouTube alerts"]]],
  ["Access",[["verify","Verify"],["autorole","Auto-role"],["staff","Staff roles"],["whitelist","Whitelist"],["rolesec","Role security"]]],
  ["Safety",[["commands","Command blocks"],["tuning","Numbers"],["security","Security"]]]];
const TITLE = Object.fromEntries(TABS.flatMap(([g, t]) => t));
const VARS = ["!user","!member","!member_ping","!info","{mention}","{user}","{user.name}","{user.display}","{user.id}","{user.avatar}","{user.created}",
              "{user.joined}","{server}","{server.id}","{server.icon}","{membercount}","{membercount.ordinal}","{newline}"];

function el(tag, props, ...kids) {
  const n = document.createElement(tag);
  for (const [k, v] of Object.entries(props || {})) {
    if (k === "class") n.className = v;
    else if (k.startsWith("on")) n.addEventListener(k.slice(2), v);
    else n.setAttribute(k, v);
  }
  for (const c of kids.flat()) if (c !== null && c !== undefined) n.append(c.nodeType ? c : document.createTextNode(c));
  return n;
}
async function api(path, body) {
  const opt = body === undefined ? {} : {method: "POST", headers: {"Content-Type": "application/json"}, body: JSON.stringify(body)};
  const r = await fetch("/api" + path, opt);
  const d = await r.json().catch(() => ({}));
  if (r.status === 401 && d.error === "login") { showLogin(); throw new Error("login"); }
  if (!r.ok) throw new Error(d.error || "Something went wrong");
  return d;
}
function toast(msg, bad) {
  const t = el("div", {class: "toast" + (bad ? " bad" : "")}, msg);
  document.body.append(t);
  setTimeout(() => t.remove(), 4500);
}
async function run(fn, okMsg) {
  S.saving = true;
  try { const r = await fn(); toast((r && r.message) || okMsg || "Saved"); }
  catch (e) { if (e.message !== "login") toast(e.message, true); }
  finally { S.saving = false; }
}
const field = (label, input, hint) => el("div", {class: "field"}, el("label", {}, label), input, hint ? el("small", {}, hint) : null);
const btn = (text, fn, cls) => el("button", {type: "button", class: cls || "", onclick: fn}, text);
function check(label, val) {
  const i = el("input", {type: "checkbox"}); i.checked = !!val;
  const l = el("label", {class: "chk"}, i, label); l.input = i; return l;
}
function text(val, props) { const i = el("input", Object.assign({type: "text"}, props || {})); i.value = val || ""; return i; }
function area(val, rows) { const t = el("textarea", {rows: rows || 3}); t.value = val || ""; return t; }
function chSelect(cur) {
  const s = el("select", {}, el("option", {value: ""}, "— none —"));
  for (const c of S.data.channels) s.append(el("option", {value: c.id}, "#" + c.name));
  s.value = cur || ""; return s;
}
function roleSelect(cur) {
  const s = el("select", {}, el("option", {value: ""}, "— none —"));
  for (const r of S.data.roles) if (r.ok) s.append(el("option", {value: r.id}, r.name));
  s.value = cur || ""; return s;
}
function sel(opts, cur) {
  const s = el("select", {}); for (const [v, l] of opts) s.append(el("option", {value: v}, l)); s.value = cur; return s;
}
const gpath = (p) => "/guild/" + S.gid + p;

/* ---------- syntax helpers: clickable variables + suggestions ---------- */
const VARS_LEVEL = ["{level}","{xp}"];
const varsFor = (kind) => kind === "level" ? VARS.concat(VARS_LEVEL) : VARS;
document.addEventListener("focusin", (ev) => {
  if (ev.target.matches && ev.target.matches("textarea, input[type=text]")) S.focus = ev.target;
});
function insertVar(v) {
  const t = S.focus;
  if (!t || !document.body.contains(t)) { toast("Click inside a text box first, then press a variable.", true); return; }
  const s = t.selectionStart == null ? t.value.length : t.selectionStart;
  const e = t.selectionEnd == null ? s : t.selectionEnd;
  t.value = t.value.slice(0, s) + v + t.value.slice(e);
  t.focus(); t.setSelectionRange(s + v.length, s + v.length);
  t.dispatchEvent(new Event("input"));
}
function chip(v) { return el("button", {type: "button", class: "chip", onclick: () => insertVar(v)}, v); }
function sugBox(kind, msg) {
  const list = (S.data.suggestions || {})[kind] || [];
  return el("div", {class: "field"}, el("label", {}, "Suggestions"),
    list.map((s) => el("div", {class: "sec"},
      el("code", {style: "white-space:pre-wrap;display:block;margin-bottom:6px"}, s),
      el("div", {class: "preview"}, sample(s)),
      btn("Use this text", () => { msg.value = s; msg.dispatchEvent(new Event("input")); toast("Text applied - press Save to keep it."); }, "grey"))));
}

/* ---------- login / shell ---------- */
function showLogin() {
  const pw = el("input", {type: "password", placeholder: "Dashboard password"});
  const go = async () => {
    try { await api("/login", {password: pw.value}); boot(); } catch (e) { toast(e.message, true); }
  };
  pw.addEventListener("keydown", (e) => { if (e.key === "Enter") go(); });
  $app().replaceChildren(el("div", {class: "card login"}, el("h1", {}, "Bot dashboard"), el("p", {}, "Enter the password from your .env file"), pw, el("div", {class: "btns"}, btn("Log in", go))));
}
const $app = () => document.getElementById("app");

async function boot() {
  try { S.guilds = await api("/guilds"); } catch (e) { return; }
  if (!S.guilds.length) { $app().replaceChildren(el("div", {class: "card"}, "The bot isn't in any server yet.")); return; }
  if (!S.gid || !S.guilds.some((g) => g.id === S.gid)) S.gid = S.guilds[0].id;
  await load();
}
async function load() {
  const gid = S.gid, fromCache = !S.saving && !!S.cache[gid];
  if (fromCache) { S.data = S.cache[gid]; render(); }      // instant: show the last copy, refresh below
  else if (!S.data) $app().replaceChildren(el("div", {class: "loading"}, el("span", {class: "spin"}), "Loading…"));
  let d;
  try { d = await api(gpath("")); } catch (e) { if (e.message !== "login") toast(e.message, true); return; }
  S.cache[gid] = d;
  if (gid !== S.gid) return;
  S.data = d;
  if (!(fromCache && S.focus && document.body.contains(S.focus))) render();   // don't wipe what you're typing
}
function render() {
  const gs = el("select", {onchange: (e) => { S.gid = e.target.value; load(); }});
  for (const g of S.guilds) gs.append(el("option", {value: g.id}, g.name));
  gs.value = S.gid;
const views = {welcome: () => greetTab("welcome"), goodbye: () => greetTab("goodbye"), level: () => greetTab("level"),
                 verify: verifyTab, autorole: autoroleTab, roles: rolesTab, rules: rulesTab,
                 home: homeTab, cmdlist: cmdlistTab, youtube: youtubeTab, rolesec: rolesecTab, moderation: moderationTab, staff: staffTab, shop: shopTab, whitelist: whitelistTab, commands: commandsTab, tuning: confTab, security: securityTab};
  const nav = el("div", {class: "nav"}, el("div", {class: "brand"}, el("span", {class: "dot"}), "Bot dashboard"), gs);
  for (const [g, items] of TABS) {
    nav.append(el("div", {class: "grp"}, g));
    for (const [k, l] of items) nav.append(el("button", {type: "button", class: "tab" + (S.tab === k ? " on" : ""), onclick: () => { S.tab = k; history.replaceState(null, "", "#" + k); render(); window.scrollTo(0, 0); }}, l));
  }
  nav.append(el("button", {type: "button", class: "tab out", onclick: async () => { await api("/logout", {}); showLogin(); }}, "Log out"));
  if (!views[S.tab]) S.tab = "home";
  $app().replaceChildren(el("div", {class: "shell"}, nav, el("div", {class: "main"},
    el("div", {class: "head"}, el("h1", {}, TITLE[S.tab]), el("span", {class: "pill"}, S.data.name)),
    el("div", {class: "card"}, views[S.tab]()))));
}

/* ---------- welcome / goodbye ---------- */
function sample(t) {
  const n = S.data.name;
  const map = {"{!user}": "@NewMember", "{!member_ping}": "@NewMember", "{!member}": "NewMember", "{level}": "5", "{xp}": "540", "{user.mention}": "@NewMember", "{mention}": "@NewMember", "{user.name}": "newmember", "{user.display}": "NewMember",
    "{user.id}": "123456789012345678", "{user.avatar}": "(avatar link)", "{user.created}": "3 years ago", "{user.joined}": "just now",
    "{user}": "newmember", "{server.name}": n, "{server.id}": "987654321098765432", "{server.icon}": "(icon link)", "{server}": n,
    "{membercount.ordinal}": "152nd", "{membercount}": "152", "{newline}": "\n", "\\n": "\n"};
  t = t.replace(/(^|[^\w{])!(user|member_ping|member|info)(?!\w|\.\w)/gi, (m, p, k) =>
    p + (k.toLowerCase() === "member" ? "NewMember" : k.toLowerCase() === "info" ? "NewMember (ID 1234…, joined just now)" : "@NewMember"));
  for (const [k, v] of Object.entries(map)) t = t.split(k).join(v);
  return t;
}
function greetTab(kind) {
  const d = S.data[kind], e = d.embed;
  const ch = chSelect(d.channel), msg = area(d.msg, 3);
  const on = check("Send as an embed", e.on), thumb = check("Show the member's avatar", e.thumb);
  const ping = kind !== "goodbye" ? check(kind === "level" ? "Ping the member" : "Ping the new member", e.ping) : null;
  const title = text(e.title, {maxlength: 256}), desc = area(e.description, 3), color = text("#" + e.color, {maxlength: 20});
  const image = text(e.image, {maxlength: 500, placeholder: "https://... or {user.avatar}"}), footer = text(e.footer, {maxlength: 200});
  const prev = el("div", {class: "preview"});
  function upd() {
    prev.replaceChildren();
    if (!on.input.checked) { prev.append(sample(msg.value) || "(empty)"); return; }
    if (ping && ping.input.checked && kind !== "goodbye") prev.append("@NewMember");
    const box = el("div", {class: "emb"});
    box.style.borderLeftColor = /^#?[0-9a-f]{6}$/i.test(color.value.trim()) ? "#" + color.value.trim().replace("#", "") : "#5fc4a4";
    if (title.value) box.append(el("b", {}, sample(title.value)));
    box.append(sample(desc.value || msg.value) || "(empty)");
    if (image.value) box.append(el("i", {}, "Image: " + sample(image.value)));
    if (thumb.input.checked) box.append(el("i", {}, "Avatar thumbnail"));
    if (footer.value) box.append(el("i", {}, sample(footer.value)));
    prev.append(box);
  }
  [msg, title, desc, color, image, footer, on.input, thumb.input].concat(ping ? [ping.input] : []).forEach((x) => x.addEventListener("input", upd));
  upd();
  const save = () => run(async () => {
    await api(gpath("/settings"), {[kind]: {channel: ch.value || null, msg: msg.value,
      embed: {on: on.input.checked, thumb: thumb.input.checked, ping: ping ? ping.input.checked : true,
              title: title.value, description: desc.value, color: color.value, image: image.value, footer: footer.value}}});
    await load();
  });
  return el("div", {}, field("Channel", ch, "Choose \"none\" to turn this message off."),
    field("Message", msg, "Variables are replaced when the message is sent. Use \\n or {newline} for a new line."),
    el("details", {open: "open"}, el("summary", {}, "Variables (click one to insert it at your cursor)"), el("p", {}, varsFor(kind).map((v) => [chip(v), " "]))),
    sugBox(kind, msg),
    on, thumb, ping, el("h3", {}, "Embed"),
    field("Title", title), field("Description", desc, "Leave empty to use the message above."), field("Color", color, "Hex like #5865F2"),
    field("Image link", image), field("Footer", footer), el("b", {}, "Preview"), prev, el("div", {class: "btns"}, btn("Save", save, "green")));
}

/* ---------- verification ---------- */
function verifyTab() {
  const v = S.data.verify;
  const role = roleSelect(v.role), ch = chSelect(v.channel), msg = area(v.msg, 3);
  const save = () => api(gpath("/settings"), {verify: {role: role.value || null, channel: ch.value || null, msg: msg.value}});
  const setup = (send) => () => run(async () => { await save(); const r = await api(gpath("/verify"), {send_panel: send}); await load(); return r; });
  return el("div", {}, el("p", {}, "New members get an ", el("b", {}, "Unverified"), " role (created automatically) and only see the verify channel. Pressing Verify gives your verified role and removes Unverified."),
    el("p", {}, "Setup hides every other channel from the Unverified role (only that role is changed)."),
    field("Verified role (given after verifying)", role), field("Verify channel (where the panel is posted)", ch), field("Panel text", msg),
    el("div", {class: "btns"}, btn("Save", () => run(async () => { await save(); await load(); }), "grey"),
      btn("Set up & send panel", setup(true), "green"), btn("Re-lock channels", setup(false), "grey")));
}

function autoroleTab() {
  const r = roleSelect(S.data.autorole);
  return el("div", {}, field("Role every new member gets", r, "Only roles below the bot's role are listed."),
    el("div", {class: "btns"}, btn("Save", () => run(async () => { await api(gpath("/settings"), {autorole: r.value || null}); await load(); }), "green")));
}

/* ---------- overview (setup checklist) + role security ---------- */
function homeTab() {
  const cl = S.data.checklist, done = cl.filter((c) => c.ok).length, pp = S.data.perm_problems;
  const go = (page) => () => { S.tab = page; render(); };
  const quick = [];
  if (!S.data.log_channel) quick.push(btn("Create a private #bot-logs channel", () => run(async () => { const r = await api(gpath("/settings"), {quick: "log_channel"}); await load(); return r; }), "green"));
  const rows = cl.map((c) => el("div", {class: "sec"}, el("span", {class: "badge " + (c.ok ? "ok" : "todo")}, c.ok ? "Done" : "To do"),
    el("span", {}, c.label, c.ok ? null : el("span", {class: "mono"}, " · " + c.hint)),
    el("span", {style: "margin-left:auto"}, btn(c.ok ? "Edit" : "Set up", go(c.page), c.ok ? "grey" : "green"))));
  return el("div", {}, el("h3", {class: "first"}, "Setup progress " + done + "/" + cl.length),
    el("div", {class: "bar"}, el("i", {style: "width:" + Math.round(100 * done / Math.max(cl.length, 1)) + "%"})),
    pp.length ? el("div", {class: "sec warn"}, "I'm missing these permissions: " + pp.join(", ") + ". Give my role these in Server Settings > Roles") : el("p", {class: "stat"}, el("span", {class: "dot"}), "I have every permission I need"),
    quick.length ? el("div", {class: "btns"}, quick) : null, el("div", {class: "list"}, rows));
}
function rolesecTab() {
  const d = S.data.role_sec;
  const lvl = sel([["normal", "Normal - anyone with the Manage Roles permission"], ["high", "High - only Administrators (mods are undone + warned)"], ["strict", "Strict - only the roles ticked below (even admins)"]], d.level);
  const rows = S.data.roles.map((r) => ({r, c: check(r.name, d.roles.includes(r.id))}));
  const reason = text(d.reason, {maxlength: 200}), warn = check("Warn the person who tried", d.warn), revert = check("Undo the role change", d.revert);
  return el("div", {}, el("p", {}, "Controls who may add or remove roles, both in Discord and with the role command. The server owner is always allowed; changes made by bots are ignored. I need View Audit Log + Manage Roles."),
    field("Level", lvl), el("h3", {}, "Roles allowed to give roles (used by Strict)"), el("div", {}, rows.map((x) => x.c)),
    revert, warn, field("Warn reason", reason, "!user is replaced by the member whose roles they touched."),
    el("div", {class: "btns"}, btn("Save", () => run(async () => {
      await api(gpath("/settings"), {role_sec: {level: lvl.value, roles: rows.filter((x) => x.c.input.checked).map((x) => x.r.id), reason: reason.value, warn: warn.input.checked, revert: revert.input.checked}}); await load();
    }), "green")));
}

/* ---------- numbers, shop, whitelist, command blocks ---------- */
function confTab() {
  const rows = S.data.conf_fields.map((f) => ({f, i: text(S.data.conf[f.id], {maxlength: 20})}));
  const out = [el("p", {}, "These numbers apply to every server the bot is in (saved in config.json) and work instantly. Ranges are written like 100-300.")];
  let last = null;
  for (const r of rows) {
    if (r.f.group !== last) { out.push(el("h3", {}, r.f.group)); last = r.f.group; }
    out.push(field(r.f.label, r.i));
  }
  out.push(el("div", {class: "btns"}, btn("Save", () => run(async () => {
    await api(gpath("/settings"), {conf: Object.fromEntries(rows.map((r) => [r.f.id, r.i.value]))});
    await load();
  }), "green")));
  return el("div", {}, out);
}
function shopTab() {
  const items = Object.entries(S.data.shop);
  const roleName = (id) => { const r = S.data.roles.find((x) => x.id === String(id)); return r ? r.name : "role"; };
  const list = items.length ? items.map(([n, d]) => el("div", {class: "sec"}, el("b", {}, n), " - " + d.price + " coins" + (d.role ? " + role " + roleName(d.role) : "") + " ",
    btn("Remove", () => run(async () => { await api(gpath("/settings"), {shop: {remove: n}}); await load(); }, "Removed"), "red"))) : [el("p", {}, "The shop is empty.")];
  const name = text("", {maxlength: 80, placeholder: "VIP"}), price = text("", {maxlength: 8, placeholder: "500"}), role = roleSelect(null);
  return el("div", {}, el("p", {}, "Items members can buy with the buy command."), list, el("h3", {}, "Add or update an item"),
    field("Item name", name), field("Price (coins)", price), field("Role it gives (optional)", role),
    el("div", {class: "btns"}, btn("Save item", () => run(async () => {
      await api(gpath("/settings"), {shop: {set: {name: name.value, price: price.value, role: role.value || null}}}); await load();
    }), "green")));
}
function staffTab() {
  const pick = (cur) => {
    const rows = S.data.roles.map((r) => ({id: r.id, c: check(r.name, cur.includes(r.id))}));
    const q = text("", {placeholder: "Search roles"});
    q.addEventListener("input", () => rows.forEach((x) => { x.c.style.display = x.c.textContent.toLowerCase().includes(q.value.toLowerCase()) ? "" : "none"; }));
    const box = el("div", {}, q, el("div", {class: "pick"}, rows.map((x) => x.c)));
    box.rows = rows; return box;
  };
  const mod = pick(S.data.staff.mod), adm = pick(S.data.staff.admin), cc = pick(S.data.staff.cc || []), ccm = pick(S.data.staff.ccm || []);
  const vals = (b) => b.rows.filter((x) => x.c.input.checked).map((x) => x.id);
  return el("div", {}, el("p", {}, "Mods can use the moderation commands with limits: timeout 1 week at most, 2 warns per day, can't remove warnings, no strikes. Admins have full power. The server owner and the bot owner always do."),
    field("Mod roles", mod, "Tick every role that counts as mod. Nothing ticked = none"),
    field("Admin roles", adm, "Admins can also use .strike, .unstrike and .unwarn"),
    field("CC roles", cc, "Content creators: can use /sent to share their YouTube videos"),
    field("CCM roles", ccm, "Creator managers: can use /ytlink to link channels for auto upload alerts"),
    el("div", {class: "btns"}, btn("Save", () => run(async () => {
      await api(gpath("/settings"), {staff: {mod: vals(mod), admin: vals(adm), cc: vals(cc), ccm: vals(ccm)}}); await load();
    }), "green")));
}
function whitelistTab() {
  const list = S.data.whitelist.length ? S.data.whitelist.map((u) => el("div", {class: "sec"}, u.name + " ",
    btn("Remove", () => run(async () => { await api(gpath("/settings"), {whitelist: {remove: [u.id]}}); await load(); }, "Removed"), "red"))) : [el("p", {}, "No roles are whitelisted.")];
  const r = el("select", {}, el("option", {value: ""}, "— pick a role —"));
  for (const x of S.data.roles) r.append(el("option", {value: x.id}, x.name));
  return el("div", {}, el("p", {}, "Members with a whitelisted ROLE can do mass bans, kicks or deletes without being auto-banned by anti-nuke. The owner and the bot are always safe."), list,
    field("Add a role", r),
    el("div", {class: "btns"}, btn("Add", () => run(async () => {
      if (r.value) { await api(gpath("/settings"), {whitelist: {add: [r.value]}}); await load(); }
    }), "green")));
}
function commandsTab() {
  const ch = chSelect(null);
  const cats = Object.entries(S.data.categories).map(([k, l]) => ({k, c: check(l, false)}));
  const fill = () => { const cur = S.data.ntc[ch.value] || []; cats.forEach((x) => { x.c.input.checked = cur.includes(x.k); }); };
  ch.addEventListener("change", fill);
  const chName = (id) => { const c = S.data.channels.find((x) => x.id === id); return c ? "#" + c.name : id; };
  const cur = Object.entries(S.data.ntc).map(([id, cs]) => el("li", {}, chName(id) + ": " + cs.map((c) => S.data.categories[c] || c).join(", ")));
  return el("div", {}, el("p", {}, "Choose a channel, tick the command categories that should NOT work there, then save. Untick everything to allow all commands again."),
    el("ul", {}, cur.length ? cur : [el("li", {}, "No blocks yet.")]),
    field("Channel", ch), el("div", {}, cats.map((x) => x.c)),
    el("div", {class: "btns"}, btn("Save", () => run(async () => {
      await api(gpath("/settings"), {ntc: {channel: ch.value || null, blocked: cats.filter((x) => x.c.input.checked).map((x) => x.k)}}); await load();
    }), "green")));
}

/* ---------- moderation (.execute) ---------- */
function moderationTab() {
  const r = roleSelect(S.data.execute_role);
  return el("div", {}, el("p", {}, el("code", {}, ".execute @member"), " removes ALL of that member's roles and gives them the role you pick here. It needs the Moderate Members permission, and the removed roles are listed in the log channel."),
    field("Execute role (create a grey role first)", r, "Only roles below the bot's role are listed."),
    el("div", {class: "btns"}, btn("Save", () => run(async () => { await api(gpath("/settings"), {execute_role: r.value || null}); await load(); }), "green")));
}

/* ---------- role picker ---------- */
function rolesTab() {
  const rows = S.data.roles.filter((r) => r.safe).map((r) => {
    const c = el("input", {type: "checkbox"});
    const emoji = text("", {placeholder: "😀", maxlength: 40}), desc = text("", {placeholder: "description (optional)", maxlength: 100});
    return {r, c, emoji, desc, row: el("div", {class: "rrow"}, el("label", {class: "chk"}, c, r.name), emoji, desc)};
  });
  const ch = chSelect(null), style = sel([["dropdown", "Dropdown"], ["buttons", "Buttons"]], "dropdown"),
        mode = sel([["multi", "Pick many"], ["single", "Pick one"]], "multi");
  const title = text("🎨 Pick your roles", {maxlength: 100}), desc = area("Choose the roles you want from below.", 2), color = text("#5865F2", {maxlength: 20});
  const send = () => run(async () => api(gpath("/rolepanel"), {channel: ch.value || null, style: style.value, mode: mode.value,
    title: title.value, desc: desc.value, color: color.value,
    roles: rows.filter((x) => x.c.checked).map((x) => ({id: x.r.id, emoji: x.emoji.value, desc: x.desc.value}))}));
  return el("div", {}, el("p", {}, "Tick the roles members can pick. Roles with admin/mod powers or above the bot are hidden."),
    el("div", {}, rows.map((x) => x.row)), el("br"),
    field("Channel", ch), field("Style", style), field("Mode", mode, "\"Pick one\" swaps the old role for the new one."),
    field("Title", title), field("Description", desc), field("Color", color),
    el("div", {class: "btns"}, btn("Send panel", send, "green")));
}

/* ---------- rules panel ---------- */
function rulesTab() {
  const ch = chSelect(null), title = text("Server Rules", {maxlength: 256}), color = text("#ED4245", {maxlength: 20}),
        image = text("", {maxlength: 500, placeholder: "https://..."}), body = area("", 10);
  let sections = [];
  const list = el("div", {});
  function draw() {
    list.replaceChildren(...sections.map((s, n) => {
      const t = text(s[0], {maxlength: 100}), x = area(s[1], 4);
      t.addEventListener("input", () => { s[0] = t.value; }); x.addEventListener("input", () => { s[1] = x.value; });
      return el("div", {class: "sec"}, t, x, btn("Remove", () => { sections.splice(n, 1); draw(); }, "red"));
    }));
  }
  draw();
  const tpl = () => run(async () => {
    const t = await api("/rules-template");
    body.value = t.body; sections = t.sections; draw();
    return {message: "Template loaded — edit it, then send."};
  });
  const send = () => run(async () => api(gpath("/rules"), {channel: ch.value || null, title: title.value, color: color.value,
    image: image.value, body: body.value, sections}));
  return el("div", {}, el("p", {}, "An embed with a \"Make a selection\" dropdown. Each section opens privately for the member."),
    el("div", {class: "btns"}, btn("Load template", tpl, "grey")), el("br"),
    field("Channel", ch), field("Title", title), field("Color", color), field("Image link (optional)", image),
    field("Panel text", body, "Discord markdown works: __**Title**__, > quote, `code`"),
    el("h3", {}, "Dropdown sections"), list,
    el("div", {class: "btns"}, btn("Add section", () => { if (sections.length < 25) { sections.push(["", ""]); draw(); } }, "grey"), btn("Send panel", send, "green")));
}

/* ---------- all commands ---------- */
function cmdlistTab() {
  const q = text("", {placeholder: "Search commands…"});
  const rows = S.data.cmds.map((c) => ({c, row: el("div", {class: "cmd"},
    el("code", {}, c.n), c.a.length ? el("span", {class: "mono"}, " also " + c.a.join(", ")) : null,
    el("div", {class: "cdesc"}, c.d || "—"), el("span", {class: "tag"}, c.c))}));
  const box = el("div", {class: "list"}, rows.map((x) => x.row));
  const count = el("p", {class: "mono"}, rows.length + " commands");
  q.addEventListener("input", () => {
    const v = q.value.toLowerCase(); let n = 0;
    rows.forEach((x) => { const on = (x.c.n + " " + x.c.a.join(" ") + " " + x.c.d + " " + x.c.c).toLowerCase().includes(v); x.row.style.display = on ? "" : "none"; n += on; });
    count.textContent = n + " commands";
  });
  return el("div", {}, q, count, box);
}

/* ---------- YouTube alerts ---------- */
function youtubeTab() {
  const y = S.data.yt, ch = chSelect(y.channel), add = text("", {placeholder: "https://youtube.com/@channel"}), extra = area(y.text, 2);
  const list = y.feeds.length ? y.feeds.map((f) => el("div", {class: "sec"}, el("b", {}, f.name), el("span", {class: "mono"}, f.by ? " linked by " + f.by : " added from dashboard"),
    el("span", {style: "margin-left:auto"}, btn("Remove", () => run(async () => { await api(gpath("/settings"), {yt: {remove: f.id}}); await load(); }, "Removed"), "red"))))
    : [el("p", {class: "mono"}, "No channels linked yet.")];
  return el("div", {}, el("p", {}, "New uploads from linked channels are posted automatically as a thumbnail card with a title button. No link text, and nobody gets pinged. Checked every 10 minutes."),
    el("p", {}, "CCM roles link channels with ", el("code", {}, "/ytlink"), " (the same link again unlinks it). CC roles share single videos with ", el("code", {}, "/sent"), ". Pick CC and CCM roles in Staff roles."),
    field("Alert channel", ch, "Where new uploads are posted. None = alerts off"),
    field("Extra text", extra, "Sent above every new upload card. Nobody gets pinged"),
    el("div", {class: "btns"}, btn("Save", () => run(async () => { await api(gpath("/settings"), {yt: {channel: ch.value || null, text: extra.value}}); await load(); }), "green")),
    el("h3", {}, "Linked channels (" + y.feeds.length + ")"), el("div", {}, list),
    field("Add a channel", add, "Channel link or @handle"),
    el("div", {class: "btns"}, btn("Add", () => run(async () => { const r = await api(gpath("/settings"), {yt: {add: add.value}}); await load(); return r; }), "grey")));
}

/* ---------- logs, filters, prefix ---------- */
function securityTab() {
  const d = S.data, log = chSelect(d.log_channel), prefix = text(d.prefix, {maxlength: 5});
  const spam = check("Anti-spam", d.filters.spam), link = check("Anti-link", d.filters.link), men = check("Anti-mass-mention", d.filters.mention),
        raid = check("Raid lockdown (kicks new joins for 1 hour)", d.raid);
  const save = () => run(async () => {
    await api(gpath("/settings"), {log_channel: log.value || null, prefix: prefix.value,
      filters: {spam: spam.input.checked, link: link.input.checked, mention: men.input.checked}, raid: raid.input.checked});
    await load();
  });
  return el("div", {}, field("Log channel", log), field("Prefix for text commands", prefix), spam, link, men, raid,
    el("div", {class: "btns"}, btn("Save", save, "green")));
}

window.addEventListener("hashchange", () => { const t = location.hash.slice(1); if (S.data && t && t !== S.tab) { S.tab = t; render(); } });
boot();
</script>
</body>
</html>
'''


# ====================================================================
# WEB DASHBOARD — open http://<server-ip>:<port> in a browser
# Turned on by DASH_PASSWORD in your .env. Port: DASH_PORT (or the panel's SERVER_PORT, default 12278).
# ====================================================================
import hmac
import secrets
from aiohttp import web

WEB_PASSWORD = ""
WEB_SESSIONS = {}                              # session token -> expiry time
WEB_FAILS = collections.defaultdict(list)      # ip -> times of wrong passwords


class WebError(Exception):
    def __init__(self, msg, status=400):
        super().__init__(msg)
        self.status = status


def _sid(v):
    return str(v) if v else None


def web_guild(request):
    try:
        g = bot.get_guild(int(request.match_info["gid"]))
    except ValueError:
        g = None
    if g is None:
        raise WebError("Server not found (is the bot still in it?).", 404)
    return g


async def web_body(request):
    try:
        data = await request.json()
    except Exception:
        raise WebError("Bad request.")
    if not isinstance(data, dict):
        raise WebError("Bad request.")
    return data


def web_channel(g, v):
    if v in (None, "", 0):
        return None
    ch = g.get_channel(int(v))
    if not isinstance(ch, discord.TextChannel):
        raise WebError("Pick a text channel from this server.")
    return ch


def web_role(g, v, strict=False):
    if v in (None, "", 0):
        return None
    r = g.get_role(int(v))
    err = role_problem(g, r, strict)
    if err:
        raise WebError(err)
    return r


@web.middleware
async def web_errors(request, handler):
    try:
        return await handler(request)
    except WebError as ex:
        return web.json_response({"error": str(ex)}, status=ex.status)
    except (ValueError, TypeError, KeyError, IndexError, AttributeError):
        return web.json_response({"error": "Invalid data."}, status=400)
    except discord.Forbidden:
        return web.json_response({"error": "I'm missing permissions there (check my role and permissions)."},
                                 status=403)
    except discord.HTTPException as ex:
        return web.json_response({"error": f"Discord error: {ex}"}, status=400)
    except web.HTTPException:
        raise
    except Exception:
        traceback.print_exc()
        return web.json_response({"error": "Something went wrong on the server."}, status=500)


@web.middleware
async def web_auth(request, handler):
    if request.path.startswith("/api/") and request.path != "/api/login":
        exp = WEB_SESSIONS.get(request.cookies.get("dash", ""))
        if not exp or exp < time.time():
            return web.json_response({"error": "login"}, status=401)
        if request.method == "POST" and request.content_type != "application/json":
            return web.json_response({"error": "Bad request."}, status=400)
    return await handler(request)


async def web_index(request):
    resp = web.Response(text=DASH_HTML, content_type="text/html", headers={
        "Cache-Control": "no-store", "X-Frame-Options": "DENY",
        "X-Content-Type-Options": "nosniff", "Referrer-Policy": "no-referrer"})
    resp.enable_compression()
    return resp


async def web_login(request):
    ip, now = request.remote or "?", time.time()
    WEB_FAILS[ip] = [t for t in WEB_FAILS[ip] if now - t < 300]
    if len(WEB_FAILS[ip]) >= 5:
        raise WebError("Too many wrong passwords. Wait a few minutes.", 429)
    data = await web_body(request)
    if not hmac.compare_digest(str(data.get("password", "")).encode(), WEB_PASSWORD.encode()):
        WEB_FAILS[ip].append(now)
        raise WebError("Wrong password.", 401)
    for tok in [t for t, exp in WEB_SESSIONS.items() if exp < now]:
        del WEB_SESSIONS[tok]
    token = secrets.token_urlsafe(32)
    WEB_SESSIONS[token] = now + 86400
    resp = web.json_response({"ok": True})
    resp.set_cookie("dash", token, max_age=86400, httponly=True, samesite="Strict",
                    secure=request.secure or request.headers.get("X-Forwarded-Proto") == "https")
    return resp


async def web_logout(request):
    WEB_SESSIONS.pop(request.cookies.get("dash", ""), None)
    resp = web.json_response({"ok": True})
    resp.del_cookie("dash")
    return resp


async def web_guilds(request):
    return web.json_response([{"id": str(g.id), "name": g.name} for g in sorted(bot.guilds, key=lambda x: x.name.lower())])


async def web_guild_data(request):
    resp = await _web_guild_data(request)
    resp.enable_compression()
    return resp


async def _web_guild_data(request):
    g = web_guild(request)
    gc = gcfg(g.id)

    def greet(kind):
        return {"channel": _sid(gc[f"{kind}_channel"]), "msg": gc[f"{kind}_msg"],
                "embed": dict(greet_cfg(g.id, kind))}
    roles = [{"id": str(r.id), "name": r.name, "ok": role_problem(g, r) is None,
              "safe": role_problem(g, r, True) is None} for r in reversed(g.roles) if not r.is_default()]
    return web.json_response({
        "name": g.name,
        "channels": [{"id": str(c.id), "name": c.name} for c in g.text_channels],
        "roles": roles,
        "welcome": greet("welcome"), "goodbye": greet("goodbye"), "level": greet("level"),
        "execute_role": _sid(gc.get("execute_role")), "suggestions": SYNTAX_SUGGESTIONS,
        "conf": {x: conf_get(x) for x in CONF_LABELS},
        "conf_fields": [{"id": x, "label": CONF_LABELS[x], "group": t} for t, ids in CONF_MODAL_GROUPS for x in ids],
        "shop": gc["shop"],
        "staff": {"mod": [str(r) for r in gc["mod_roles"]], "admin": [str(r) for r in gc["admin_roles"]],
                  "cc": [str(r) for r in gc["cc_roles"]], "ccm": [str(r) for r in gc["ccm_roles"]]},
        "whitelist": [{"id": str(u), "name": (g.get_role(u).name if g.get_role(u) else f"Role {u}")}
                      for u in gc["whitelist_roles"]],
        "ntc": {c: cs for c, cs in gc["ntc"].items() if cs}, "categories": CAT_LABELS,
        "role_sec": {"level": gc["role_sec"], "roles": [str(r) for r in gc["role_sec_roles"]],
                     "reason": gc["role_sec_reason"], "warn": gc["role_sec_warn"],
                     "revert": gc["role_sec_revert"]},
        "checklist": setup_checklist(g), "perm_problems": bot_perm_problems(g),
        "autorole": _sid(gc["autorole"]), "log_channel": _sid(gc["log_channel"]),
        "prefix": gc["prefix"], "filters": gc["filters"], "raid": raid_until.get(g.id, 0) > time.time(),
        "verify": {"role": _sid(gc["verify_role"]), "channel": _sid(gc.get("verify_channel")),
                   "msg": gc.get("verify_msg") or "", "unverified": _sid(gc.get("unverified_role"))},
        "yt": {"channel": _sid(yt_cfg(g.id)["channel"]), "text": yt_cfg(g.id).get("text", ""),
               "feeds": [{"id": c, "name": f.get("name") or c,
                          "by": (m.display_name if (m := g.get_member(f["by"])) else "left the server") if f.get("by") else None}
                         for c, f in yt_cfg(g.id)["feeds"].items()]},
        "cmds": command_list(gc["prefix"]),
    })


def command_list(prefix):
    """Every prefix + slash command for the dashboard's All commands page."""
    out, seen = [], set()
    for c in sorted(bot.walk_commands(), key=lambda c: c.qualified_name):
        if c.hidden:
            continue
        hyb = isinstance(c, (commands.HybridCommand, commands.HybridGroup)) and bot.tree.get_command(c.qualified_name)
        if hyb:
            seen.add(c.qualified_name)
        out.append({"n": (f"/{c.qualified_name} · " if hyb else "") + prefix + c.qualified_name,
                    "a": [prefix + a for a in c.aliases], "d": c.help or c.description or c.brief or "",
                    "c": c.extras.get("cat", "other") if hasattr(c, "extras") else "other"})
    for c in sorted(bot.tree.walk_commands(), key=lambda c: c.qualified_name):
        if c.qualified_name not in seen and not isinstance(c, app_commands.Group):
            out.append({"n": "/" + c.qualified_name, "a": [], "d": c.description or "", "c": "slash"})
    return out


async def web_settings(request):
    g = web_guild(request)
    body = await web_body(request)
    gc = gcfg(g.id)
    for kind in ("welcome", "goodbye", "level"):
        d = body.get(kind)
        if not isinstance(d, dict):
            continue
        if "channel" in d:
            ch = web_channel(g, d["channel"])
            gc[f"{kind}_channel"] = ch.id if ch else None
        if "msg" in d:
            gc[f"{kind}_msg"] = str(d["msg"])[:1500].strip() or DEFAULT_GCFG[f"{kind}_msg"]
        e = d.get("embed")
        if isinstance(e, dict):
            ge = greet_cfg(g.id, kind)
            for k in ("on", "thumb", "ping"):
                ge[k] = bool(e.get(k, ge[k]))
            ge["title"] = str(e.get("title", ge["title"]))[:256]
            ge["description"] = str(e.get("description", ge["description"]))[:2000]
            ge["color"] = f"{parse_color(str(e.get('color', ge['color']))[:20]).value:06X}"
            ge["image"] = clean_url(str(e.get("image", ge["image"]))[:500], True)
            ge["footer"] = str(e.get("footer", ge["footer"]))[:200]
    if "autorole" in body:
        r = web_role(g, body["autorole"])
        gc["autorole"] = r.id if r else None
    if "execute_role" in body:
        r = web_role(g, body["execute_role"])
        gc["execute_role"] = r.id if r else None
    if isinstance(body.get("conf"), dict):
        err = conf_set({str(k): str(v) for k, v in body["conf"].items()})
        if err:
            raise WebError(err)
    sh = body.get("shop")
    if isinstance(sh, dict):
        if sh.get("remove") is not None:
            gc["shop"].pop(str(sh["remove"]), None)
        if isinstance(sh.get("set"), dict):
            name = str(sh["set"].get("name", "")).strip()[:80]
            price = int(str(sh["set"].get("price", "")).strip())
            if not name or not 1 <= price <= 1000000:
                raise WebError("Item name is required and the price must be 1-1000000.")
            r = web_role(g, sh["set"].get("role"))
            gc["shop"][name] = {"price": price, "role": r.id if r else None}
    stb = body.get("staff")
    if isinstance(stb, dict):
        for key, field_ in (("mod", "mod_roles"), ("admin", "admin_roles"), ("cc", "cc_roles"), ("ccm", "ccm_roles")):
            if key in stb:
                ids = []
                for x in stb[key] or []:
                    r = g.get_role(int(str(x).strip()))
                    if r and not r.is_default() and r.id not in ids:
                        ids.append(r.id)
                gc[field_] = ids[:10]
    wlb = body.get("whitelist")
    if isinstance(wlb, dict):
        for x in wlb.get("add", []):
            rid = int(str(x).strip())
            if g.get_role(rid) and rid not in gc["whitelist_roles"]:
                gc["whitelist_roles"].append(rid)
        for x in wlb.get("remove", []):
            rid = int(str(x).strip())
            if rid in gc["whitelist_roles"]:
                gc["whitelist_roles"].remove(rid)
    nt = body.get("ntc")
    if isinstance(nt, dict):
        ch = web_channel(g, nt.get("channel"))
        if not ch:
            raise WebError("Pick a channel first.")
        cats = [c for c in nt.get("blocked", []) if c in CAT_LABELS]
        if cats:
            gc["ntc"][str(ch.id)] = cats
        else:
            gc["ntc"].pop(str(ch.id), None)
    if "log_channel" in body:
        ch = web_channel(g, body["log_channel"])
        gc["log_channel"] = ch.id if ch else None
    if "prefix" in body:
        p = str(body["prefix"]).strip()
        if not 1 <= len(p) <= 5:
            raise WebError("The prefix must be 1-5 characters.")
        gc["prefix"] = p
    if isinstance(body.get("filters"), dict):
        for k in ("spam", "link", "mention"):
            if k in body["filters"]:
                gc["filters"][k] = bool(body["filters"][k])
    if "raid" in body:
        raid_until[g.id] = time.time() + 3600 if body["raid"] else 0
    v = body.get("verify")
    if isinstance(v, dict):
        if "role" in v:
            r = web_role(g, v["role"])
            gc["verify_role"] = r.id if r else None
        if "channel" in v:
            ch = web_channel(g, v["channel"])
            gc["verify_channel"] = ch.id if ch else None
        if "msg" in v:
            gc["verify_msg"] = str(v["msg"])[:1000].strip() or DEFAULT_GCFG["verify_msg"]
    rs = body.get("role_sec")
    if isinstance(rs, dict):
        level = rs.get("level", gc["role_sec"])
        if level not in ROLE_SEC_LABELS:
            raise WebError("Unknown role-security level.")
        roles = gc["role_sec_roles"]
        if "roles" in rs:
            roles = []
            for x in (rs["roles"] or [])[:10]:
                r = g.get_role(int(x))
                if r and not r.is_default() and not r.managed:
                    roles.append(r.id)
        if level == "strict" and not roles:
            raise WebError("Strict needs at least one allowed role — otherwise only the owner could give roles.")
        gc["role_sec"], gc["role_sec_roles"] = level, roles
        if "reason" in rs:
            gc["role_sec_reason"] = str(rs["reason"]).strip()[:200] or DEFAULT_GCFG["role_sec_reason"]
        for k in ("warn", "revert"):
            if k in rs:
                gc[f"role_sec_{k}"] = bool(rs[k])
    note = ""
    ytb = body.get("yt")
    if isinstance(ytb, dict):
        y = yt_cfg(g.id)
        if "channel" in ytb:
            ch = web_channel(g, ytb["channel"])
            y["channel"] = ch.id if ch else None
        if "text" in ytb:
            y["text"] = str(ytb["text"] or "")[:500]
        if ytb.get("remove"):
            y["feeds"].pop(str(ytb["remove"]), None)
        if ytb.get("add"):
            res = await yt_resolve(str(ytb["add"])[:200])
            if not res:
                raise WebError("I couldn't find that YouTube channel. Paste the channel link or @handle.")
            y["feeds"][res[0]] = {"by": None, "name": res[1], "last": res[2]}
            note = f"Linked {res[1]}."
    quick = body.get("quick")
    if quick == "execute_role":
        note = f"Created/selected the grey role \"{(await quick_execute_role(g)).name}\"."
    elif quick == "log_channel":
        note = f"Created #{(await quick_log_channel(g)).name} (private) and set it as the log channel."
    save_cfg()
    await log(g, "🌐 Web dashboard", "Settings were updated from the web dashboard.")
    return web.json_response({"ok": True, "message": note} if note else {"ok": True})


async def web_verify(request):
    g = web_guild(request)
    body = await web_body(request)
    gc = gcfg(g.id)
    role = g.get_role(gc["verify_role"]) if gc["verify_role"] else None
    ch = g.get_channel(gc["verify_channel"]) if gc.get("verify_channel") else None
    if not role:
        raise WebError("Pick and save the verified role first.")
    if not ch:
        raise WebError("Pick and save the verify channel first.")
    send_panel = bool(body.get("send_panel", True))
    res = await ensure_unverified(g, ch)
    if send_panel:
        await send_verify_panel(g, ch)
    msg = ("Verify panel sent in #" + ch.name if send_panel else "Channels re-locked") + " · " + \
          ("created" if res["created"] else "using") + f" role \"{res['role'].name}\" · hidden from {res['locked']} channels"
    if res["failed"]:
        msg += f" ({res['failed']} skipped — no permission there)"
    if res["problem"]:
        msg += " ⚠️ " + res["problem"]
    return web.json_response({"ok": True, "message": msg})


async def web_rolepanel(request):
    g = web_guild(request)
    body = await web_body(request)
    ch = web_channel(g, body.get("channel"))
    if not ch:
        raise WebError("Pick the channel for the panel.")
    entries = []
    for r in (body.get("roles") or [])[:25]:
        role = web_role(g, r["id"], strict=True)
        entries.append([role.id, role.name, clean_emoji(str(r.get("emoji", ""))), str(r.get("desc", "")).strip()[:100]])
    if not entries:
        raise WebError("Pick at least one role.")
    style = "buttons" if body.get("style") == "buttons" else "dropdown"
    mode = "single" if body.get("mode") == "single" else "multi"
    emb = build_panel_embed(str(body.get("title", "")).strip()[:100] or PR_TITLE,
                            str(body.get("desc", "")).strip()[:1000], str(body.get("color", ""))[:20], entries, mode)
    msg = await ch.send(embed=emb, view=RolePanelView(entries, style, mode))
    gcfg(g.id).setdefault("panels", {})[str(msg.id)] = {"channel": ch.id, "roles": entries, "style": style, "mode": mode}
    save_cfg()
    await log(g, "🎭 Role panel created", f"Web dashboard in {ch.mention}: " + ", ".join(r[1] for r in entries))
    return web.json_response({"ok": True, "message": f"Role panel sent in #{ch.name}"})


async def web_rules(request):
    g = web_guild(request)
    body = await web_body(request)
    ch = web_channel(g, body.get("channel"))
    if not ch:
        raise WebError("Pick the channel for the panel.")
    secs = []
    for s in (body.get("sections") or [])[:25]:
        t, x = str(s[0]).strip()[:100], str(s[1]).strip()[:4000]
        if t and x:
            secs.append([t, x])
    text = str(body.get("body", "")).strip()[:4000]
    if not text:
        raise WebError("Write the panel text first.")
    if not secs:
        raise WebError("Add at least one dropdown section.")
    st = {"ru_title": str(body.get("title", "")).strip()[:256] or "Server Rules",
          "ru_color": str(body.get("color", "ED4245"))[:20], "ru_body": text,
          "ru_image": clean_url(str(body.get("image", ""))[:500])}
    msg = await ch.send(embed=build_rules_embed(st), view=RulesView(secs))
    gcfg(g.id).setdefault("rules_panels", {})[str(msg.id)] = {"sections": secs}
    save_cfg()
    return web.json_response({"ok": True, "message": f"Rules panel sent in #{ch.name}"})


async def web_rules_template(request):
    body, sections = rules_template()
    return web.json_response({"body": body, "sections": sections})


async def start_web():
    global WEB_PASSWORD
    WEB_PASSWORD = os.getenv("DASH_PASSWORD", "")
    if not WEB_PASSWORD:
        print("Web dashboard is OFF — add DASH_PASSWORD (and DASH_PORT) to your .env to turn it on.")
        return
    host = os.getenv("DASH_HOST", "0.0.0.0")
    try:
        port = int(os.getenv("DASH_PORT") or os.getenv("PORT") or os.getenv("SERVER_PORT") or 12278)
    except ValueError:
        print("Web dashboard is OFF — DASH_PORT must be a number.")
        return
    app = web.Application(middlewares=[web_errors, web_auth])
    app.add_routes([
        web.get("/", web_index),
        web.post("/api/login", web_login), web.post("/api/logout", web_logout),
        web.get("/api/guilds", web_guilds), web.get("/api/rules-template", web_rules_template),
        web.get("/api/guild/{gid}", web_guild_data), web.post("/api/guild/{gid}/settings", web_settings),
        web.post("/api/guild/{gid}/verify", web_verify), web.post("/api/guild/{gid}/rolepanel", web_rolepanel),
        web.post("/api/guild/{gid}/rules", web_rules),
    ])
    try:
        runner = web.AppRunner(app)
        await runner.setup()
        await web.TCPSite(runner, host, port).start()
    except OSError as ex:
        print(f"Web dashboard could not start on port {port}: {ex}")
        return
    print(f"Web dashboard running: http://<your-server-ip>:{port}")


@bot.event
async def setup_hook():
    bot._flush_task = asyncio.create_task(flush_loop())
    bot._yt_task = asyncio.create_task(yt_loop())
    for data in cfg.values():
        for mid, p in data.get("panels", {}).items():
            bot.add_view(RolePanelView(p["roles"], p.get("style", "dropdown"), p.get("mode", "multi")),
                         message_id=int(mid))
    for data in cfg.values():
        for mid, rules in data.get("rules_panels", {}).items():
            bot.add_view(RulesView(rules["sections"] if isinstance(rules, dict) else rules), message_id=int(mid))
    bot.add_view(VerifyView())
    try:
        await bot.is_owner(discord.Object(id=0))        # loads the application owner / team into bot.owner_ids
    except Exception:
        traceback.print_exc()
    print("Bot owner IDs:", sorted(owner_ids()) or "none found — set OWNER_IDS in .env")
    await start_web()
    await bot.tree.sync()


@bot.event
async def on_ready():
    print(f"Logged in as {bot.user}")


# ====================================================================
# BACKUPS (.setup  .load  .start)  — server owner / bot owner only
# ====================================================================
BACKUP_PARTS = {"role_perms": "🎭 Role permissions",
                "channel_perms": "💬 Channel permissions",
                "category_perms": "📂 Category permissions",
                "sync": "🔗 Sync (channels that follow their category)"}
_CODE_CHARS = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"      # no 0/O/1/I, easy to read out
BACKUP_REASON = "Backup restore"
pending_loads = {}                                     # guild id -> {"code", "user", "t"}
_restoring = set()


def _check(allowed):
    async def predicate(ctx):
        if ctx.guild and allowed(ctx.guild, ctx.author):
            return True
        raise commands.MissingPermissions(["owner"])
    return commands.check(predicate)


def _owner_level(guild, member):
    return member.id == guild.owner_id or member.id in owner_ids()


backup_only = _check(_owner_level)


def new_backup_code():
    while True:
        code = "".join(random.choice(_CODE_CHARS) for _ in range(6))
        if code not in backups_db:
            return code


def _ow_dump(ch):
    out = []
    for target, ow in ch.overwrites.items():
        allow, deny = ow.pair()
        if isinstance(target, discord.Role):
            out.append({"t": "role", "id": target.id, "name": target.name, "allow": allow.value, "deny": deny.value})
        else:
            out.append({"t": "member", "id": target.id, "allow": allow.value, "deny": deny.value})
    return out


def _ow_build(guild, items, rolemap):
    out = {}
    for o in items or []:
        if o["t"] == "role":
            if o.get("name") == "@everyone":
                target = guild.default_role
            else:
                target = rolemap.get(o["id"]) or discord.utils.get(guild.roles, name=o["name"])
        else:
            target = guild.get_member(o["id"])
        if target is not None:
            out[target] = discord.PermissionOverwrite.from_pair(discord.Permissions(o["allow"]),
                                                                discord.Permissions(o["deny"]))
    return out


def make_backup(guild, parts, user_id):
    roles = []
    for r in sorted(guild.roles, key=lambda r: r.position):
        if r.is_default() or r.managed:
            continue
        d = {"id": r.id, "name": r.name, "color": r.color.value, "hoist": r.hoist,
             "mentionable": r.mentionable, "position": r.position}
        if "role_perms" in parts:
            d["perms"] = r.permissions.value
        roles.append(d)
    cats = []
    for c in guild.categories:
        d = {"id": c.id, "name": c.name, "position": c.position}
        if "category_perms" in parts:
            d["ow"] = _ow_dump(c)
        cats.append(d)
    chans = []
    for c in guild.channels:
        if isinstance(c, discord.CategoryChannel):
            continue
        d = {"id": c.id, "name": c.name, "type": c.type.name, "position": c.position,
             "category": c.category.name if c.category else None,
             "topic": getattr(c, "topic", None), "nsfw": getattr(c, "nsfw", False),
             "slowmode": getattr(c, "slowmode_delay", 0),
             "bitrate": getattr(c, "bitrate", None), "user_limit": getattr(c, "user_limit", None)}
        if "channel_perms" in parts:
            d["ow"] = _ow_dump(c)
        if "sync" in parts:
            d["synced"] = bool(c.category and c.permissions_synced)
        chans.append(d)
    b = {"guild_id": guild.id, "guild_name": guild.name, "created": int(time.time()), "by": user_id,
         "parts": sorted(parts), "roles": roles, "categories": cats, "channels": chans}
    if "role_perms" in parts:
        b["everyone_perms"] = guild.default_role.permissions.value
    return b


def backup_plan(guild, b):
    top = guild.me.top_role
    keep_roles = {r["name"] for r in b["roles"]}
    del_roles = [r for r in guild.roles if not r.is_default() and not r.managed and r < top
                 and r.name not in keep_roles]
    have_roles = {r.name for r in guild.roles}
    new_roles = [r["name"] for r in b["roles"] if r["name"] not in have_roles]
    need = collections.Counter([("category", c["name"]) for c in b["categories"]]
                               + [(c["type"], c["name"]) for c in b["channels"]])
    seen = collections.Counter()
    del_ch = []
    for c in guild.channels:
        k = (c.type.name, c.name)
        seen[k] += 1
        if seen[k] > need[k]:
            del_ch.append(c)
    new_ch = [f"{k[1]}" for k in need if seen[k] == 0]
    kept = sum(min(seen[k], need[k]) for k in need)
    return del_roles, new_roles, del_ch, new_ch, kept


def _list(items, limit=900):
    text = ", ".join(items) or "—"
    return text if len(text) <= limit else text[:limit - 3] + "..."


async def backup_restore(guild, b, invoker, src_channel):
    me, top = guild.me, guild.me.top_role
    errors = []
    st = collections.Counter()

    async def attempt(coro, what):
        try:
            return True, await coro
        except Exception as ex:                 # one bad item must never stop the whole restore
            errors.append(f"{what}: {(getattr(ex, 'text', None) or str(ex))[:80]}")
            return False, None

    # ---- roles ----
    by_name = collections.defaultdict(list)
    for r in guild.roles:
        if not r.is_default():
            by_name[r.name].append(r)
    keep_names = {r["name"] for r in b["roles"]}
    for r in list(guild.roles):
        if r.is_default() or r.managed or r >= top or r.name in keep_names:
            continue
        ok, _ = await attempt(r.delete(reason=BACKUP_REASON), f"role {r.name}")
        st["roles_deleted"] += ok
    if b.get("everyone_perms") is not None:
        await attempt(guild.default_role.edit(permissions=discord.Permissions(b["everyone_perms"]),
                                              reason=BACKUP_REASON), "@everyone")
    rolemap, used = {}, set()
    for rd in sorted(b["roles"], key=lambda r: r["position"]):
        kw = {"color": discord.Color(rd["color"]), "hoist": rd["hoist"], "mentionable": rd["mentionable"]}
        if "perms" in rd:
            kw["permissions"] = discord.Permissions(rd["perms"])
        pool = [r for r in by_name.get(rd["name"], []) if r.id not in used]
        role = None
        if pool:
            role = pool[0]
            used.add(role.id)
            if not role.managed and role < top:
                ok, _ = await attempt(role.edit(reason=BACKUP_REASON, **kw), f"role {rd['name']}")
                st["roles_updated"] += ok
        else:
            ok, role = await attempt(guild.create_role(name=rd["name"], reason=BACKUP_REASON, **kw),
                                     f"role {rd['name']}")
            if role:
                used.add(role.id)
                st["roles_created"] += 1
        if role:
            rolemap[rd["id"]] = role
    ordered = [rolemap[rd["id"]] for rd in sorted(b["roles"], key=lambda r: r["position"])
               if rd["id"] in rolemap and not rolemap[rd["id"]].managed and rolemap[rd["id"]] < top]
    if ordered and hasattr(guild, "edit_role_positions"):
        pos = {r: min(n + 1, max(top.position - 1, 1)) for n, r in enumerate(ordered)}
        await attempt(guild.edit_role_positions(pos, reason=BACKUP_REASON), "role order")

    # ---- channels: delete what is not in the backup ----
    need = collections.Counter([("category", c["name"]) for c in b["categories"]]
                               + [(c["type"], c["name"]) for c in b["channels"]])
    seen = collections.Counter()
    avail = collections.defaultdict(list)
    later = []
    for c in list(guild.channels):
        k = (c.type.name, c.name)
        seen[k] += 1
        if seen[k] <= need[k]:
            avail[k].append(c)
        elif src_channel is not None and c.id == src_channel.id:
            later.append(c)                      # the channel the command was typed in goes last
        else:
            ok, _ = await attempt(c.delete(reason=BACKUP_REASON), f"channel #{c.name}")
            st["ch_deleted"] += ok

    # ---- categories ----
    catmap = {}
    for cd in sorted(b["categories"], key=lambda c: c["position"]):
        cat = avail[("category", cd["name"])].pop(0) if avail[("category", cd["name"])] else None
        ow = _ow_build(guild, cd["ow"], rolemap) if "ow" in cd else None
        if cat:
            kw = {"position": cd["position"]}
            if ow is not None:
                kw["overwrites"] = ow
            ok, _ = await attempt(cat.edit(reason=BACKUP_REASON, **kw), f"category {cd['name']}")
            st["ch_updated"] += ok
        else:
            kw = {"overwrites": ow} if ow else {}
            ok, cat = await attempt(guild.create_category(cd["name"], position=cd["position"],
                                                          reason=BACKUP_REASON, **kw), f"category {cd['name']}")
            st["ch_created"] += ok
        if cat and cd["name"] not in catmap:
            catmap[cd["name"]] = cat

    # ---- channels ----
    creators = {"text": guild.create_text_channel, "news": guild.create_text_channel,
                "voice": guild.create_voice_channel, "stage_voice": guild.create_stage_channel,
                "forum": guild.create_forum}
    for cd in sorted(b["channels"], key=lambda c: (c.get("category") or "", c["position"])):
        k = (cd["type"], cd["name"])
        ch = avail[k].pop(0) if avail[k] else None
        cat = None
        if cd.get("category"):
            cat = catmap.get(cd["category"])
            if cat is None:
                ok, cat = await attempt(guild.create_category(cd["category"], reason=BACKUP_REASON),
                                        f"category {cd['category']}")
                if cat:
                    catmap[cd["category"]] = cat
        synced = bool(cd.get("synced") and cat is not None)
        ow = _ow_build(guild, cd["ow"], rolemap) if "ow" in cd else None
        t = cd["type"]
        kw = {}
        if t in ("text", "news", "forum"):
            kw.update(topic=cd.get("topic"), nsfw=bool(cd.get("nsfw")), slowmode_delay=cd.get("slowmode") or 0)
        elif t == "voice":
            if cd.get("bitrate"):
                kw["bitrate"] = min(cd["bitrate"], guild.bitrate_limit)
            kw["user_limit"] = cd.get("user_limit") or 0
        elif t == "stage_voice":
            kw["topic"] = cd.get("topic") or cd["name"]
        if ch:
            e = dict(kw, position=cd["position"])
            if cat is not None:
                e["category"] = cat
            if ow is not None and not synced:
                e["overwrites"] = ow
            ok, _ = await attempt(ch.edit(reason=BACKUP_REASON, **e), f"#{cd['name']}")
            st["ch_updated"] += ok
        elif t in creators:
            e = {x: v for x, v in kw.items() if v is not None}
            if cat is not None:
                e["category"] = cat
            if ow is not None and not synced:
                e["overwrites"] = ow
            ok, ch = await attempt(creators[t](cd["name"], reason=BACKUP_REASON, **e), f"#{cd['name']}")
            st["ch_created"] += ok
        if ch and synced:
            await attempt(ch.edit(sync_permissions=True, reason=BACKUP_REASON), f"sync #{cd['name']}")
    for c in later:
        ok, _ = await attempt(c.delete(reason=BACKUP_REASON), f"channel #{c.name}")
        st["ch_deleted"] += ok

    e = discord.Embed(title=f"✅ Backup {b['code']} loaded in {guild.name}", color=discord.Color.green())
    e.add_field(name="Roles", value=f"created {st['roles_created']} • updated {st['roles_updated']} • "
                                    f"deleted {st['roles_deleted']}", inline=False)
    e.add_field(name="Channels", value=f"created {st['ch_created']} • updated {st['ch_updated']} • "
                                       f"deleted {st['ch_deleted']}", inline=False)
    if errors:
        e.add_field(name=f"⚠️ {len(errors)} problems", inline=False,
                    value=_list(errors[:8], 1000) + ("\n(my role must be above the roles/channels I touch)"))
    return e


class BackupSetupView(discord.ui.View):
    def __init__(self, ctx):
        super().__init__(timeout=180)
        self.ctx = ctx
        self.parts = set(BACKUP_PARTS)
        self.sel = discord.ui.Select(
            placeholder="What permissions to save?", min_values=0, max_values=len(BACKUP_PARTS),
            options=[discord.SelectOption(label=l, value=k, default=True) for k, l in BACKUP_PARTS.items()])
        self.sel.callback = self._pick
        self.add_item(self.sel)

    async def interaction_check(self, i: discord.Interaction):
        if i.user.id != self.ctx.author.id:
            await i.response.send_message("Run `.setup` yourself to use this.", ephemeral=True)
            return False
        return True

    async def _pick(self, i: discord.Interaction):
        self.parts = set(self.sel.values)
        await i.response.defer()

    @discord.ui.button(label="Create backup", style=discord.ButtonStyle.green, row=1)
    async def create(self, i: discord.Interaction, button: discord.ui.Button):
        self.stop()
        await i.response.edit_message(content="⏳ Saving the backup...", embed=None, view=None)
        b = make_backup(i.guild, self.parts, i.user.id)
        b["code"] = new_backup_code()
        backups_db[b["code"]] = b
        mark_dirty()
        await asyncio.to_thread(_write_texts, _snapshot())
        e = discord.Embed(title=f"💾 Backup saved — code `{b['code']}`", color=discord.Color.green())
        e.add_field(name="Saved", inline=False,
                    value=f"{len(b['roles'])} roles • {len(b['categories'])} categories • {len(b['channels'])} channels\n"
                          + (", ".join(BACKUP_PARTS[p] for p in b["parts"]) or "structure only, no permissions"))
        e.set_footer(text=f"Restore with .load {b['code']} then .start")
        await i.edit_original_response(content=None, embed=e)

    @discord.ui.button(label="Cancel", style=discord.ButtonStyle.secondary, row=1)
    async def cancel(self, i: discord.Interaction, button: discord.ui.Button):
        self.stop()
        await i.response.edit_message(content="Cancelled.", embed=None, view=None)


@bot.command(name="setup", extras={"cat": "backup"}, help="Create a backup of this server (asks what to save)")
@backup_only
async def backup_setup(ctx):
    e = discord.Embed(title="💾 Create a backup", color=discord.Color.blurple(),
                      description="Roles, categories and channels (names, order, topics...) are always saved.\n"
                                  "Pick which **permissions** to save too, then press **Create backup**.")
    await ctx.send(embed=e, view=BackupSetupView(ctx))


@bot.command(name="load", extras={"cat": "backup"}, help="Preview a backup: .load CODE (no code = list)")
@backup_only
async def backup_load(ctx, code: Optional[str] = None):
    if code is None:
        mine = sorted((b for b in backups_db.values() if b["guild_id"] == ctx.guild.id),
                      key=lambda b: b["created"], reverse=True)
        if not mine:
            return await ctx.send(f"No backups for this server yet. Use `{ctx.clean_prefix}setup` to make one.")
        lines = [f"`{b['code']}` — <t:{b['created']}:f> • {len(b['roles'])} roles, {len(b['channels'])} channels"
                 for b in mine[:15]]
        return await ctx.send("**Backups for this server**\n" + "\n".join(lines)
                              + f"\nUse `{ctx.clean_prefix}load CODE` to preview one.")
    b = backups_db.get(code.upper().strip())
    if not b:
        return await ctx.send("❌ No backup with that code.")
    del_roles, new_roles, del_ch, new_ch, kept = backup_plan(ctx.guild, b)
    e = discord.Embed(title=f"📦 Backup `{b['code']}` from {b['guild_name']}", color=discord.Color.orange(),
                      description=f"Saved <t:{b['created']}:f>. This is only a **preview**, nothing changed yet.")
    e.add_field(name=f"🗑️ Roles that will be deleted ({len(del_roles)})", inline=False,
                value=_list([r.name for r in del_roles]))
    e.add_field(name=f"🗑️ Channels that will be gone ({len(del_ch)})", inline=False,
                value=_list([f"#{c.name}" for c in del_ch]))
    e.add_field(name=f"➕ Roles to create ({len(new_roles)})", inline=False, value=_list(new_roles))
    e.add_field(name=f"➕ Channels to create ({len(new_ch)})", inline=False, value=_list(new_ch))
    e.add_field(name="🔁 Kept and updated", value=f"{kept} channels", inline=False)
    e.set_footer(text=f"Type {ctx.clean_prefix}start within 15 minutes to apply it.")
    pending_loads[ctx.guild.id] = {"code": b["code"], "user": ctx.author.id, "t": time.time()}
    await ctx.send(embed=e)


@bot.command(name="start", extras={"cat": "backup"}, help="Apply the backup you previewed with .load")
@backup_only
async def backup_start(ctx):
    p = pending_loads.get(ctx.guild.id)
    if not p or p["user"] != ctx.author.id or time.time() - p["t"] > 900:
        return await ctx.send(f"Preview a backup first with `{ctx.clean_prefix}load CODE`.")
    b = backups_db.get(p["code"])
    if not b:
        return await ctx.send("That backup no longer exists.")
    if ctx.guild.id in _restoring:
        return await ctx.send("A restore is already running.")
    pending_loads.pop(ctx.guild.id, None)
    _restoring.add(ctx.guild.id)
    await ctx.send(f"🚀 Loading backup `{b['code']}`... I'll message you when it's done.")
    try:
        e = await backup_restore(ctx.guild, b, ctx.author, ctx.channel)
    except Exception as ex:
        traceback.print_exc()
        e = discord.Embed(title="❌ Restore stopped", description=str(ex)[:1000], color=discord.Color.red())
    finally:
        _restoring.discard(ctx.guild.id)
    for dest in (ctx.channel, ctx.author):
        try:
            await dest.send(embed=e)
        except discord.HTTPException:
            pass


# ====================================================================
# TRIGGERS (.create trigger  .triggers setting  .triggers status) — a message that is exactly ;-;name  ?name  or $name
# ====================================================================
TRIGGER_SYMBOLS = (";-;", "?", "$")
MAX_TRIGGERS = 25


def tg(gid):
    g = triggers_db.setdefault(str(gid), {})
    g.setdefault("allowed_roles", [])
    g.setdefault("allowed_users", [])
    g.setdefault("items", {})
    return g


def can_use_triggers(guild, member):
    """Only the bot owner, unless .triggers setting allowed more roles / people."""
    if member.id in owner_ids():
        return True
    g = tg(guild.id)
    return member.id in g["allowed_users"] or bool({r.id for r in member.roles} & set(g["allowed_roles"]))


trigger_user = _check(can_use_triggers)


async def run_trigger(message):
    txt = message.content.strip().lower()
    if not txt.startswith(TRIGGER_SYMBOLS):
        return False
    item = tg(message.guild.id)["items"].get(txt)
    if not item or not can_use_triggers(message.guild, message.author):
        return False
    out = (item["response"].replace("{mention}", message.author.mention)
           .replace("{user}", message.author.display_name).replace("{server}", message.guild.name))
    try:
        await message.channel.send(out, allowed_mentions=discord.AllowedMentions(users=[message.author]))
    except discord.HTTPException:
        pass
    return True


@bot.group(name="c", invoke_without_command=True, extras={"cat": "triggers"}, help="Create things: .create trigger  •  .create role")
async def c_group(ctx):
    await ctx.send(f"`{ctx.clean_prefix}c tri $name reply text` — create a trigger\n"
                   f"`{ctx.clean_prefix}c r role name color` — create a role, e.g. `{ctx.clean_prefix}c r kalo white`",
                   delete_after=20)


@c_group.command(name="tri", aliases=["trigger"], help="Create a trigger: .create trigger $name reply text")
@trigger_user
async def c_tri(ctx, trigger: str, *, response: str):
    key = trigger.strip().lower()
    if not key.startswith(TRIGGER_SYMBOLS) or len(key) > 32:
        return await ctx.send("A trigger must start with `;-;`  `?`  or `$` (max 32 characters), "
                              f"e.g. `{ctx.clean_prefix}c tri $hi Hello {{mention}}!`")
    items = tg(ctx.guild.id)["items"]
    if key not in items and len(items) >= MAX_TRIGGERS:
        return await ctx.send(f"You can have at most {MAX_TRIGGERS} triggers. Remove one with `.triggers status`.")
    existed = key in items
    items[key] = {"response": response[:1500], "by": ctx.author.id, "created": int(time.time())}
    mark_dirty()
    await ctx.send(f"✅ Trigger `{key}` {'updated' if existed else 'created'}.")


@bot.group(name="tri", invoke_without_command=True, extras={"cat": "triggers"},
           help="Triggers: .triggers setting / .triggers status")
@trigger_user
async def tri_group(ctx):
    await ctx.send(f"`{ctx.clean_prefix}tri status` — list / remove triggers\n"
                   f"`{ctx.clean_prefix}tri setting` — who can use triggers", delete_after=20)


@tri_group.command(name="setting", aliases=["settings"], help="Who can use triggers: .triggers setting add/remove @role @user")
@backup_only
async def tri_setting(ctx, action: str = "list", *targets: Union[discord.Role, discord.Member]):
    g = tg(ctx.guild.id)
    action = action.lower()
    if action in ("add", "remove", "rm") and targets:
        for t in targets:
            key = "allowed_roles" if isinstance(t, discord.Role) else "allowed_users"
            if action == "add" and t.id not in g[key]:
                g[key].append(t.id)
            elif action != "add" and t.id in g[key]:
                g[key].remove(t.id)
        mark_dirty()
    roles = " ".join(f"<@&{r}>" for r in g["allowed_roles"]) or "—"
    users = " ".join(f"<@{u}>" for u in g["allowed_users"]) or "—"
    e = discord.Embed(title="⚡ Who can use triggers", color=discord.Color.blurple(),
                      description="The bot owner can always use them. Nobody else can unless added here.")
    e.add_field(name="Roles", value=roles, inline=False)
    e.add_field(name="People", value=users, inline=False)
    e.set_footer(text=f"{ctx.clean_prefix}tri setting add @role @user  •  {ctx.clean_prefix}tri setting remove @role")
    await ctx.send(embed=e, allowed_mentions=discord.AllowedMentions.none())


class TriStatusView(discord.ui.View):
    def __init__(self, ctx):
        super().__init__(timeout=180)
        self.ctx = ctx
        self.sel = None
        self._build()

    def items(self):
        return tg(self.ctx.guild.id)["items"]

    def embed(self):
        its = self.items()
        lines = [f"`{k}` → {_short(v['response'])}" for k, v in its.items()]
        e = discord.Embed(title=f"⚡ Triggers ({len(its)}/{MAX_TRIGGERS})", color=discord.Color.blurple(),
                          description=("\n".join(lines) or "No triggers yet. Create one with "
                                       f"`{self.ctx.clean_prefix}c tri $hi Hello!`")[:4000])
        if its:
            e.set_footer(text="Pick triggers below to remove them.")
        return e

    def _build(self):
        self.clear_items()
        keys = list(self.items())[:MAX_TRIGGERS]
        if keys:
            self.sel = discord.ui.Select(placeholder="Remove triggers...", min_values=1, max_values=len(keys),
                                         options=[discord.SelectOption(label=k[:100], value=k) for k in keys])
            self.sel.callback = self._remove
            self.add_item(self.sel)

    async def interaction_check(self, i: discord.Interaction):
        if i.user.id != self.ctx.author.id:
            await i.response.send_message("Run `.triggers status` yourself to use this.", ephemeral=True)
            return False
        return True

    async def _remove(self, i: discord.Interaction):
        for k in self.sel.values:
            self.items().pop(k, None)
        mark_dirty()
        self._build()
        await i.response.edit_message(embed=self.embed(), view=self if self.children else None)


@tri_group.command(name="status", help="List all triggers and remove them")
@trigger_user
async def tri_status(ctx):
    v = TriStatusView(ctx)
    await ctx.send(embed=v.embed(), view=v if v.children else None)


# ====================================================================
# STRIKES (.strike  .strike list  .unstrike) — admins only
# ====================================================================
STRIKE_MAX = 3
admin_only = _check(lambda g, m: staff_level(g, m) in ("owner", "admin"))


def strikes(gid):
    return gcfg(gid).setdefault("strikes", {})


async def notify_owners(guild, text):
    """DM every bot owner (falls back to the server owner if none can be reached)."""
    sent = False
    for uid in owner_ids():
        try:
            user = bot.get_user(uid) or await bot.fetch_user(uid)
            await user.send(text)
            sent = True
        except discord.HTTPException:
            pass
    if not sent and guild.owner:
        try:
            await guild.owner.send(text)
        except discord.HTTPException:
            pass


@bot.group(name="strike", invoke_without_command=True, extras={"cat": "moderation"},
           help="Give a strike (3 strikes = the bot owner is told): .strike @user reason  •  .strike list")
@admin_only
async def strike_group(ctx, member: discord.Member, *, reason: str = "No reason given"):
    if member.bot or member.id in (ctx.guild.owner_id, ctx.author.id) or member.id in owner_ids():
        return await ctx.send("I can't give a strike to that member.")
    lst = strikes(ctx.guild.id).setdefault(str(member.id), [])
    lst.append({"reason": reason[:300], "by": ctx.author.id, "t": int(time.time())})
    mark_dirty()
    n = len(lst)
    await ctx.send(f"⚡ Strike **{n}/{STRIKE_MAX}** for {member.mention} | {reason}",
                   allowed_mentions=discord.AllowedMentions.none())
    await log(ctx.guild, "⚡ Strike", f"{member} ({n}/{STRIKE_MAX}) by {ctx.author.mention}\n{reason}",
              discord.Color.orange())
    if n >= STRIKE_MAX:
        await notify_owners(ctx.guild, f"🚨 **{member}** (`{member.id}`) in **{ctx.guild.name}** already got "
                                       f"**{n} strikes**, so remove them.\nLast strike: {reason[:300]} "
                                       f"(by {ctx.author})")
        await ctx.send(f"🚨 {member.mention} has {n} strikes. I told the bot owner to remove them.",
                       allowed_mentions=discord.AllowedMentions.none())


@strike_group.command(name="list", aliases=["all"], help="Show everyone's strike level")
@admin_only
async def strike_list(ctx):
    rows = sorted(((len(v), uid, v) for uid, v in strikes(ctx.guild.id).items() if v), reverse=True)
    lines = [f"<@{uid}> — **{n}/{STRIKE_MAX}**{' 🚨' if n >= STRIKE_MAX else ''} • last: {_short(v[-1]['reason'], 50)}"
             for n, uid, v in rows[:40]]
    if len(rows) > 40:
        lines.append(f"...and {len(rows) - 40} more")
    e = discord.Embed(title="⚡ Strikes", color=discord.Color.orange(),
                      description="\n".join(lines) or "Nobody has a strike.")
    await ctx.send(embed=e, allowed_mentions=discord.AllowedMentions.none())


@bot.command(name="uns", aliases=["unstrike"], extras={"cat": "moderation"},
             help="Remove a strike: .unstrike @user last  or  .unstrike @user first")
@admin_only
async def uns_cmd(ctx, user: discord.User, which: str = "last"):
    w = which.lower()[:1]
    if w not in ("l", "f"):
        return await ctx.send(f"Use `{ctx.clean_prefix}unstrike @user last` or `{ctx.clean_prefix}unstrike @user first`.")
    lst = strikes(ctx.guild.id).get(str(user.id), [])
    if not lst:
        return await ctx.send(f"**{user}** has no strikes.")
    gone = lst.pop(0 if w == "f" else -1)
    if not lst:
        strikes(ctx.guild.id).pop(str(user.id), None)
    mark_dirty()
    await ctx.send(f"🧽 Removed the {'first' if w == 'f' else 'last'} strike of **{user}** "
                   f"({len(lst)}/{STRIKE_MAX} left) — \"{_short(gone['reason'], 60)}\"")
    await log(ctx.guild, "🧽 Strike removed", f"{user} by {ctx.author.mention}")


# ====================================================================
# .move @old > @new   and   .bulk add @role @user @user ...
# ====================================================================
owner_only = _check(lambda g, m: m.id in owner_ids())
_MOVE_RE = re.compile(r"\s*(<@&\d+>|[^<>]+?)\s*>\s*(<@&\d+>|[^<>]+?)\s*")


def _role_problem(ctx, role, owner):
    if role.managed or role.is_default():
        return f"**{role.name}** can't be given or removed manually."
    if role >= ctx.guild.me.top_role or (not owner and role >= ctx.author.top_role):
        return f"**{role.name}** is too high for me (or you)."
    return None


@bot.command(name="move", extras={"cat": "moderation"},
             help="Move everyone from one role to another: .move @old > @new")
@commands.has_permissions(manage_roles=True)
async def move_cmd(ctx, *, spec: str):
    m = _MOVE_RE.fullmatch(spec)
    if not m:
        return await ctx.send(f"Usage: `{ctx.clean_prefix}move @oldrole > @newrole`")
    roles = []
    for text in m.groups():
        role, matches = resolve_role(ctx.guild, text)
        if role is None:
            hint = ("Which one did you mean? " + ", ".join(f"`{r.name}`" for r in matches)) if matches else ""
            return await ctx.send(f"❌ I couldn't find a role like `{text[:50]}`. {hint}")
        roles.append(role)
    src, dst = roles
    owner = ctx.author.id == ctx.guild.owner_id or ctx.author.id in owner_ids()
    problem = (_role_problem(ctx, src, owner) or _role_problem(ctx, dst, owner)
               or ("Those are the same role." if src == dst else None))
    if problem:
        return await ctx.send(problem)
    if not await role_cmd_gate(ctx, ctx.author):
        return
    members = list(src.members)
    if not members:
        return await ctx.send(f"Nobody has **{src.name}**.")
    await ctx.send(f"Moving {len(members)} members from **{src.name}** to **{dst.name}**...")
    ok = failed = 0
    for mem in members:
        try:
            if dst not in mem.roles:
                await mem.add_roles(dst, reason=f"Move by {ctx.author}")
            await mem.remove_roles(src, reason=f"Move by {ctx.author}")
            ok += 1
        except discord.HTTPException:
            failed += 1
    await ctx.send(f"✅ Moved {ok} members from **{src.name}** to **{dst.name}**"
                   + (f" ({failed} failed)" if failed else ""), allowed_mentions=discord.AllowedMentions.none())
    await log(ctx.guild, "🔁 Role move", f"{src.name} → {dst.name}, {ok} members, by {ctx.author.mention}")


@bot.group(name="b", invoke_without_command=True, extras={"cat": "moderation"},
           help="Bulk role tools (bot owner only): .bulk add @role @user @user")
@owner_only
async def b_group(ctx):
    await ctx.send(f"Usage: `{ctx.clean_prefix}b a @role @user @user ...`", delete_after=15)


def _member_index(guild):
    """lower-case name -> member. Usernames win over display names."""
    idx = {}
    for m in guild.members:
        for n in (m.display_name, m.global_name):
            if n:
                idx[n.lower()] = m
    for m in guild.members:
        idx[m.name.lower()] = m
    return idx


def _find_member(guild, idx, token):
    m = re.fullmatch(r"<@!?(\d+)>|(\d{15,21})", token)
    if m:
        return guild.get_member(int(m.group(1) or m.group(2)))
    return idx.get(token.lstrip("@").lower())


@b_group.command(name="a", aliases=["add"],
                 help="Give one role to many people, no pings needed: .bulk add role name user1 user2 user3")
@owner_only
async def b_add(ctx, *, text: str):
    words = [w.strip('"') for w in re.findall(r'"[^"]*"|\S+', text)]  # "two words" = one name
    idx = _member_index(ctx.guild)
    role, rest = None, []
    for strict in (True, False):          # strict: the word after the role name must be a real member
        for k in range(1, len(words)):
            r, _ = resolve_role(ctx.guild, " ".join(words[:k]))
            if r is None or (strict and _find_member(ctx.guild, idx, words[k]) is None):
                continue
            role, rest = r, words[k:]
            break
        if role:
            break
    if role is None:
        return await ctx.send(f"Usage: `{ctx.clean_prefix}b a role name user1 user2 ...` "
                              "(usernames, IDs or pings). I couldn't find the role at the start.")
    if role.managed or role.is_default() or role >= ctx.guild.me.top_role:
        return await ctx.send(f"I can't give **{role.name}** (managed, or above my role).")
    ok, failed, unknown, done = 0, 0, [], []
    for tok in dict.fromkeys(rest):
        mem = _find_member(ctx.guild, idx, tok)
        if mem is None:
            unknown.append(tok)
            continue
        try:
            if role not in mem.roles:
                await mem.add_roles(role, reason=f"Bulk add by {ctx.author}")
            ok += 1
            done.append(mem.name)
        except discord.HTTPException:
            failed += 1
    msg = f"✅ **{role.name}** given to {ok} members"
    if done:
        msg += ": " + ", ".join(f"`{n}`" for n in done)
    if failed:
        msg += f" ({failed} failed)"
    if unknown:
        msg += f"\nNot found ({len(unknown)}): " + ", ".join(f"`{u[:32]}`" for u in unknown[:15])
    await ctx.send(msg[:1900], allowed_mentions=discord.AllowedMentions.none())


# ====================================================================
# MORE STAFF COMMANDS: .create role  .mode  /announce  .sent  .note  .vmute ...
# ====================================================================
COLOR_NAMES = {"white": 0xFFFFFF, "black": 0x010101, "red": 0xE74C3C, "green": 0x2ECC71, "blue": 0x3498DB,
               "yellow": 0xF1C40F, "orange": 0xE67E22, "purple": 0x9B59B6, "pink": 0xFF6FB5, "grey": 0x95A5A6,
               "gray": 0x95A5A6, "gold": 0xD4AF37, "teal": 0x1ABC9C, "cyan": 0x00D5FF, "brown": 0x8B5A2B,
               "maroon": 0x800000, "navy": 0x1F3A93, "lime": 0x7CFC00, "sky": 0x87CEEB}
# shortcut: Discord treats colour 0 as "no colour", so black is stored as #010101


def role_color(word):
    w = word.lower().lstrip("#")
    if w in COLOR_NAMES:
        return COLOR_NAMES[w]
    if re.fullmatch(r"[0-9a-f]{6}", w):
        return int(w, 16)
    return None


@c_group.command(name="r", aliases=["role"], help="Create a role: .create role <name> <color> (white, red, #ff8800 ...)")
@commands.has_permissions(manage_roles=True)
async def c_role(ctx, *, text: str):
    words = text.split()
    color = role_color(words[-1]) if len(words) > 1 else None
    name = " ".join(words[:-1] if color is not None else words)[:100]
    try:
        role = await ctx.guild.create_role(name=name, color=discord.Color(color or 0),
                                           reason=f"Created by {ctx.author}")
    except discord.HTTPException as e:
        return await ctx.send(f"I couldn't create it: {e.text or e}")
    await ctx.send(f"✅ Created role **{role.name}**" + (f" with colour `#{color:06X}`" if color is not None else ""),
                   allowed_mentions=discord.AllowedMentions.none())


# ---------- .mode — the bot owner talks through the bot ----------
relay_mode = set()          # (guild id, user id); shortcut: in memory, a restart turns it off


async def relay_message(message):
    """Delete the owner's message and send it again as the bot. Commands still run normally."""
    prefixes = await bot.get_prefix(message)
    if message.content.startswith(tuple([prefixes] if isinstance(prefixes, str) else prefixes)):
        return False
    files = []
    for a in message.attachments[:10]:
        try:
            files.append(await a.to_file())
        except discord.HTTPException:
            pass
    if not message.content and not files and not message.stickers:
        return False
    ref = message.reference.resolved if message.reference and isinstance(message.reference.resolved, discord.Message) else None
    try:
        await message.delete()
    except discord.HTTPException:
        pass
    try:
        kw = dict(content=message.content or None, files=files,
                  allowed_mentions=discord.AllowedMentions(everyone=False, users=True, roles=True))
        await (ref.reply(**kw, mention_author=False) if ref else message.channel.send(**kw))
    except discord.HTTPException:
        pass
    return True


@bot.command(name="mode", help="Talk through the bot: every message you send is deleted and re-sent by the bot. Run again to stop.")
@owner_only
async def mode(ctx):
    key = (ctx.guild.id, ctx.author.id)
    if key in relay_mode:
        relay_mode.discard(key)
        return await ctx.send("Mode off. Your messages are normal again.", delete_after=5)
    relay_mode.add(key)
    try:
        await ctx.message.delete()
    except discord.HTTPException:
        pass
    await ctx.send(f"Mode on. Everything you type here is sent by the bot. `{ctx.clean_prefix}mode` again to stop.",
                   delete_after=5)


# ---------- /announce ----------
@bot.tree.command(name="announce", description="Send a message as the bot (staff only)")
@app_commands.describe(message="What to send. Use \\n for a new line", channel="Where to send it (default: here)",
                       title="Optional: send it as an embed with this title", ping="Optional: @everyone, @here or a role")
@app_commands.choices(ping=[app_commands.Choice(name=n, value=n) for n in ("none", "@everyone", "@here")])
async def announce(i: discord.Interaction, message: str, channel: Optional[discord.TextChannel] = None,
                   title: Optional[str] = None, ping: Optional[str] = "none", role: Optional[discord.Role] = None):
    if not i.guild or not staff_level(i.guild, i.user):
        return await i.response.send_message("Only staff (mod, admin or owner) can use this.", ephemeral=True)
    channel = channel or i.channel
    text = message.replace("\\n", "\n")
    head = " ".join(x for x in ((ping if ping and ping != "none" else ""), (role.mention if role else "")) if x) or None
    allowed = discord.AllowedMentions(everyone=bool(ping and ping != "none"), roles=[role] if role else False, users=True)
    try:
        if title:
            e = discord.Embed(title=title[:256], description=text[:4000], color=0x5FC4A4)
            await channel.send(content=head, embed=e, allowed_mentions=allowed)
        else:
            await channel.send(f"{head}\n{text}"[:2000] if head else text[:2000], allowed_mentions=allowed)
    except discord.HTTPException:
        return await i.response.send_message(f"I can't send messages in {channel.mention}.", ephemeral=True)
    await i.response.send_message(f"Sent in {channel.mention}.", ephemeral=True)


# ---------- /sent — CC roles share a YouTube video (thumbnail + title button, no raw link) ----------
YT_ID = re.compile(r"(?:youtube\.com/(?:watch\?(?:.*&)?v=|shorts/|live/|embed/)|youtu\.be/)([\w-]{11})")


def yt_card(vid, title, author, footer, icon=None):
    """Thumbnail + a title button that opens YouTube. No link text anywhere, never pings."""
    e = discord.Embed(color=0xFF0000)
    e.set_image(url=f"https://i.ytimg.com/vi/{vid}/hqdefault.jpg")
    if author:
        e.set_author(name=author[:256])
    e.set_footer(text=footer[:2048], icon_url=icon)
    v = discord.ui.View()
    v.add_item(discord.ui.Button(label=f"▶ {title or 'Watch on YouTube'}"[:80], url=f"https://www.youtube.com/watch?v={vid}"))
    return e, v


def is_ccm(guild, member):
    return bool(member and ({r.id for r in member.roles} & set(gcfg(guild.id)["ccm_roles"])
                            or staff_level(guild, member) == "owner"))


def is_cc(guild, member):
    return bool(member and ({r.id for r in member.roles} & set(gcfg(guild.id)["cc_roles"] + gcfg(guild.id)["ccm_roles"])
                            or staff_level(guild, member) in ("owner", "admin")))


@bot.tree.command(name="sent", description="Share your YouTube video (CC role only)")
@app_commands.describe(link="Your YouTube video link")
async def sent_video(i: discord.Interaction, link: str):
    if not i.guild:
        return await i.response.send_message("Use this in a server.", ephemeral=True)
    if not is_cc(i.guild, i.user):
        return await i.response.send_message("Only CC roles can use this. Ask an admin to set them in /dashboard → Staff roles.",
                                             ephemeral=True)
    m = YT_ID.search(link)
    if not m:
        return await i.response.send_message("That's not a YouTube video link.", ephemeral=True)
    vid = m.group(1)
    url = f"https://www.youtube.com/watch?v={vid}"
    await i.response.defer(ephemeral=True)
    title, author = None, None
    try:   # oEmbed: free, no API key
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=8)) as s:
            async with s.get("https://www.youtube.com/oembed", params={"url": url, "format": "json"}) as r:
                if r.status == 200:
                    d = await r.json()
                    title, author = d.get("title"), d.get("author_name")
                elif r.status in (400, 404):
                    return await i.followup.send("I can't find that video (private or deleted?).", ephemeral=True)
    except (aiohttp.ClientError, asyncio.TimeoutError, ValueError):
        pass
    e, v = yt_card(vid, title, author, f"Shared by {i.user.display_name}", i.user.display_avatar.url)
    try:
        await i.channel.send(embed=e, view=v)
    except discord.HTTPException:
        return await i.followup.send("I can't send messages here.", ephemeral=True)
    await i.followup.send("Sent ✅", ephemeral=True)


# ---------- YouTube auto-alerts: new uploads from linked channels are posted as the same card ----------
# Uses YouTube's free public feed (no API key). Checked every YT_EVERY seconds.
YT_EVERY = 600
YT_HDR = {"User-Agent": "Mozilla/5.0", "Cookie": "SOCS=CAI; CONSENT=YES+1"}   # skips the EU cookie page
_ATOM, _YTNS = "{http://www.w3.org/2005/Atom}", "{http://www.youtube.com/xml/schemas/2015}"


def yt_cfg(gid):
    return gcfg(gid).setdefault("yt", {"channel": None, "feeds": {}})


async def yt_feed(cid):
    """-> (channel name, [(video id, title), ...] newest first) or None."""
    import xml.etree.ElementTree as ET
    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=10), headers=YT_HDR) as s:
        async with s.get("https://www.youtube.com/feeds/videos.xml", params={"channel_id": cid}) as r:
            if r.status != 200:
                return None
            root = ET.fromstring(await r.read())
    name = root.findtext(f"{_ATOM}author/{_ATOM}name") or root.findtext(f"{_ATOM}title") or cid
    return name, [(x.findtext(f"{_YTNS}videoId"), x.findtext(f"{_ATOM}title")) for x in root.iter(f"{_ATOM}entry")]


async def yt_resolve(link):
    """YouTube channel link / @handle / UC id -> (channel id, name, newest video id) or None."""
    link = (link or "").strip()
    m = re.search(r"\b(UC[\w-]{22})\b", link)
    cid = m.group(1) if m else None
    if not cid:
        m = re.search(r"youtube\.com/(@[\w.\-]+|c/[\w.\-]+|user/[\w.\-]+)", link) or re.fullmatch(r"(@[\w.\-]+)", link)
        if not m:
            return None
        try:   # page URL is built by us, so only youtube.com is ever fetched
            async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=10), headers=YT_HDR) as s:
                async with s.get(f"https://www.youtube.com/{m.group(1)}") as r:
                    page = await r.text() if r.status == 200 else ""
        except (aiohttp.ClientError, asyncio.TimeoutError):
            return None
        m = (re.search(r'rel="canonical" href="https://www\.youtube\.com/channel/(UC[\w-]{22})"', page)
             or re.search(r'"(?:externalId|channelId)":"(UC[\w-]{22})"', page))
        if not m:
            return None
        cid = m.group(1)
    try:
        f = await yt_feed(cid)
    except Exception:
        return None
    return (cid, f[0], f[1][0][0] if f[1] else None) if f else None


async def yt_check_guild(g):
    y = yt_cfg(g.id)
    ch = g.get_channel(y["channel"] or 0)
    if not ch:
        return
    for cid, f in list(y["feeds"].items()):
        try:
            res = await yt_feed(cid)
        except Exception:
            res = None
        if not res or not res[1]:
            continue
        name, vids = res
        ids = [v for v, _ in vids]
        last = f.get("last")
        new = vids[:ids.index(last)] if last in ids else vids[:1]
        f["last"], f["name"] = ids[0], name
        save_cfg()
        if last is None or not new:
            continue                    # first check only remembers the newest video
        if f.get("by") and not is_ccm(g, g.get_member(f["by"])):
            continue                    # whoever linked it lost the CCM role: stay quiet
        for vid, title in reversed(new[:3]):
            e, v = yt_card(vid, title, name, "📺 New upload")
            try:
                await ch.send(content=y.get("text") or None, embed=e, view=v, allowed_mentions=discord.AllowedMentions.none())
            except discord.HTTPException:
                return
        await asyncio.sleep(1)


async def yt_loop():
    await bot.wait_until_ready()
    while not bot.is_closed():
        for g in list(bot.guilds):
            try:
                await yt_check_guild(g)
            except Exception:
                traceback.print_exc()
        await asyncio.sleep(YT_EVERY)


@bot.tree.command(name="ytlink", description="Link a YouTube channel for auto upload alerts (CCM only). Same link again = unlink")
@app_commands.describe(channel="Channel link or @handle. Send a linked one again to unlink it")
async def ytlink(i: discord.Interaction, channel: str):
    if not i.guild or not is_ccm(i.guild, i.user):
        return await i.response.send_message("Only CCM roles can use this.", ephemeral=True)
    y = yt_cfg(i.guild.id)
    await i.response.defer(ephemeral=True)
    res = await yt_resolve(channel)
    if not res:
        return await i.followup.send("I couldn't find that YouTube channel. Send the channel link or @handle.", ephemeral=True)
    cid, name, newest = res
    if cid in y["feeds"]:
        del y["feeds"][cid]
        save_cfg()
        return await i.followup.send(f"Unlinked **{name}**. Its uploads won't be posted anymore.", ephemeral=True)
    y["feeds"][cid] = {"by": i.user.id, "name": name, "last": newest}
    save_cfg()
    where = f"<#{y['channel']}>" if y["channel"] else "the alert channel (the owner still has to pick it in /dashboard → Creators)"
    await i.followup.send(f"Linked **{name}** ✅ New uploads will be posted in {where}.", ephemeral=True)


# ---------- /nuke — bot owner only: ping someone up to 10 times ----------
@bot.tree.command(name="nuke", description="Ping someone up to 10 times (bot owner only)")
@app_commands.describe(user="Who to ping", times="How many pings (1-10)")
async def nuke_ping(i: discord.Interaction, user: discord.Member, times: app_commands.Range[int, 1, 10] = 10):
    if i.user.id not in owner_ids():
        return await i.response.send_message("Only the bot owner can use this.", ephemeral=True)
    await i.response.send_message(f"💣 Pinging {user.display_name} {times}×", ephemeral=True)
    for _ in range(times):
        try:
            await i.channel.send(user.mention, allowed_mentions=discord.AllowedMentions(users=[user]))
        except discord.HTTPException:
            break
        await asyncio.sleep(0.7)


# ---------- .sent — every staff command and who can use it ----------
STAFF_COMMANDS = [
    ("Mod + Admin", [
        ("timeout @user 10m reason", "Timeout (mods: max 1 week)"), ("untimeout @user", "Remove timeout"),
        ("warn @user reason", "Warn (mods: 2 a day)"), ("warnlist @user", "See warns"),
        ("role add @user role / role remove @user role", "Add / remove a role"), ("move role > role", "Move everyone to a new role"),
        ("create role name color", "Create a role"), ("purge 20", "Delete messages"), ("nick @user name", "Change a nickname"),
        ("note @user text / notes @user", "Private staff notes"), ("vm / vum / vkick @user", "Voice mute, unmute, disconnect"),
        ("timeouts", "Who is timed out now"), ("snipe", "Last deleted message"), ("dm @user text", "DM as the bot"),
        ("say text / poll question", "Speak or poll as the bot"), ("steal emoji name", "Add an emoji to the server"),
        ("setlogs #channel", "Set the log channel"), ("/announce", "Announce as the bot")]),
    ("Admin only", [("unwarn @user", "Remove warns"), ("strike @user reason / strike list", "Strikes (3 = owner told)"),
                    ("unstrike @user last|first", "Remove a strike")]),
    ("CC (content creators)", [("/sent link", "Share a YouTube video as a thumbnail card")]),
    ("CCM (creator managers)", [("/ytlink channel", "Link a channel for auto upload alerts (same link again = unlink)"),
                                ("/sent link", "Share a YouTube video")]),
]


# Owner-only commands are never listed publicly: they are DMed to the owner on .help or @bot.
OWNER_COMMANDS = [("bulk add role user1 user2", "Give one role to many"), ("mode", "Talk through the bot"),
                  ("setup / load / start", "Backups"), ("triggers setting", "Who can use triggers"),
                  ("/dashboard", "All settings (also the web dashboard)"), ("/nuke @user 10", "Ping someone up to 10 times (bot owner)")]


async def dm_owner_commands(member, channel, prefix):
    e = discord.Embed(title="👑 Owner commands", color=0x5FC4A4, description="\n".join(
        f"`{c if c.startswith('/') else prefix + c}` — {d}" for c, d in OWNER_COMMANDS))
    try:
        await member.send(embed=e)
    except discord.HTTPException:
        try:
            await channel.send(f"{member.mention} I couldn't DM you the owner commands — open your DMs.", delete_after=10)
        except discord.HTTPException:
            pass


@bot.command(name="sent", aliases=["modcmds", "staffcmds"], help="List every staff command and who can use it")
async def sent(ctx):
    gc, p = gcfg(ctx.guild.id), ctx.clean_prefix
    roles = lambda ids: ", ".join(r.mention for r in map(ctx.guild.get_role, ids) if r) or "not set"
    e = discord.Embed(title="Staff commands", color=0x5FC4A4,
                      description=f"**Mod roles:** {roles(gc['mod_roles'])}\n**Admin roles:** {roles(gc['admin_roles'])}\n"
                                  f"**CC roles:** {roles(gc['cc_roles'])}\n**CCM roles:** {roles(gc['ccm_roles'])}\n"
                                  "Set them in /dashboard → Staff roles and Creators.")
    for group, cmds in STAFF_COMMANDS:
        e.add_field(name=group, inline=False, value="\n".join(
            f"`{c if c.startswith('/') else p + c}` — {d}" for c, d in cmds))
    await ctx.send(embed=e, allowed_mentions=discord.AllowedMentions.none())


# ---------- staff notes ----------
def notes(gid):
    return gcfg(gid).setdefault("notes", {})


@bot.command(name="note", help="Add a private staff note: .note @user text")
@commands.has_permissions(moderate_members=True)
async def note(ctx, member: discord.Member, *, text: str):
    lst = notes(ctx.guild.id).setdefault(str(member.id), [])
    lst.append({"text": text[:300], "by": ctx.author.id, "time": int(time.time())})
    del lst[:-25]
    mark_dirty()
    try:
        await ctx.message.delete()
    except discord.HTTPException:
        pass
    await ctx.send(f"Note saved for **{member.name}** ({len(lst)} total).", delete_after=8,
                   allowed_mentions=discord.AllowedMentions.none())


@bot.command(name="notes", help="See staff notes: .notes @user  •  .notes @user clear (admins)")
@commands.has_permissions(moderate_members=True)
async def notes_cmd(ctx, member: discord.Member, action: str = ""):
    d = notes(ctx.guild.id)
    if action.lower() == "clear":
        if staff_level(ctx.guild, ctx.author) not in ("owner", "admin"):
            return await ctx.send("Only admins can clear notes.")
        d.pop(str(member.id), None)
        mark_dirty()
        return await ctx.send(f"Notes cleared for **{member.name}**.", allowed_mentions=discord.AllowedMentions.none())
    lst = d.get(str(member.id), [])
    if not lst:
        return await ctx.send(f"No notes for **{member.name}**.", allowed_mentions=discord.AllowedMentions.none())
    e = discord.Embed(title=f"Notes · {member.name}", color=0x2C2D30, description="\n".join(
        f"**{n + 1}.** {x['text']} — <@{x['by']}> <t:{x['time']}:R>" for n, x in enumerate(lst[-15:])))
    await ctx.send(embed=e, allowed_mentions=discord.AllowedMentions.none())


# ---------- voice ----------
async def _voice(ctx, member, what):
    if not member.voice or not member.voice.channel:
        return await ctx.send(f"**{member.name}** isn't in a voice channel.", allowed_mentions=discord.AllowedMentions.none())
    if not can_act(PI(ctx), member):
        return
    try:
        if what == "kick":
            await member.move_to(None, reason=f"Voice kick by {ctx.author}")
        else:
            await member.edit(mute=(what == "mute"), reason=f"Voice {what} by {ctx.author}")
    except discord.HTTPException:
        return await ctx.send("I don't have permission to do that.")
    await ctx.send(f"✅ {dict(mute='Voice muted', unmute='Voice unmuted', kick='Disconnected')[what]} **{member.name}**.",
                   allowed_mentions=discord.AllowedMentions.none())


@bot.command(name="vm", aliases=["vmute"], help="Server-mute someone in voice: .vmute @user")
@commands.has_permissions(mute_members=True)
async def vm(ctx, member: discord.Member):
    await _voice(ctx, member, "mute")


@bot.command(name="vum", aliases=["vunmute"], help="Un-mute someone in voice: .vunmute @user")
@commands.has_permissions(mute_members=True)
async def vum(ctx, member: discord.Member):
    await _voice(ctx, member, "unmute")


@bot.command(name="vkick", aliases=["vk", "disconnect"], help="Disconnect someone from voice: .disconnect @user")
@commands.has_permissions(move_members=True)
async def vkick(ctx, member: discord.Member):
    await _voice(ctx, member, "kick")


@bot.command(name="timeouts", aliases=["muted"], help="List everyone who is timed out right now")
@commands.has_permissions(moderate_members=True)
async def timeouts(ctx):
    now = discord.utils.utcnow()
    lst = [m for m in ctx.guild.members if m.timed_out_until and m.timed_out_until > now]
    if not lst:
        return await ctx.send("Nobody is timed out.")
    await ctx.send(f"**{len(lst)} timed out:**\n" + "\n".join(
        f"`{m.name}` — ends {discord.utils.format_dt(m.timed_out_until, 'R')}" for m in lst[:30]),
        allowed_mentions=discord.AllowedMentions.none())


@bot.command(name="steal", aliases=["addemoji"], help="Add an emoji to this server: .steal <emoji> [name]")
@commands.has_permissions(manage_emojis=True)
async def steal(ctx, emoji: discord.PartialEmoji, name: Optional[str] = None):
    if not emoji.id:
        return await ctx.send("That's a normal emoji. Use a custom one from another server.")
    try:
        new = await ctx.guild.create_custom_emoji(name=(name or emoji.name)[:32], image=await emoji.read(),
                                                  reason=f"Added by {ctx.author}")
    except discord.HTTPException as e:
        return await ctx.send(f"I couldn't add it: {e.text or e}")
    await ctx.send(f"✅ Added {new} as `:{new.name}:`")


KEEP_COMMANDS = {"to", "untimeout", "warn", "warnlist", "unw", "r", "pfp", "tmsg", "wmsg", "mmsg", "ttmsg",
                 "help", "purge", "fnick", "memberinfo", "ping", "dm", "afk",
                 "setup", "load", "start", "c", "tri", "strike", "uns", "setlogs", "move", "b",
                 "dice", "8ball", "choose", "rps", "calc", "remind", "botinfo", "roleinfo", "rolemembers", "poll", "say",
                 "snipe", "membercount", "mode", "sent", "note", "notes", "vm", "vum", "vkick", "timeouts", "steal"}
for _c in list(bot.commands):
    if _c.name not in KEEP_COMMANDS:
        bot.remove_command(_c.name)
# Clear full names. The old short names still work as aliases, so nothing anyone types breaks.
RENAMED = {"to": "timeout", "unw": "unwarn", "uns": "unstrike", "vm": "vmute", "vum": "vunmute", "vkick": "disconnect",
           "fnick": "nick", "r": "role", "b": "bulk", "c": "create", "tri": "triggers"}
_SUB_RENAMED = {("r", "a"): "add", ("r", "r"): "remove", ("b", "a"): "add", ("c", "r"): "role", ("c", "tri"): "trigger"}


def _rename(owner, cmd, new):
    owner.remove_command(cmd.name)
    cmd.aliases = [cmd.name] + [a for a in cmd.aliases if a != new]
    cmd.name = new
    owner.add_command(cmd)


for (_p, _s), _new in _SUB_RENAMED.items():
    _grp = bot.get_command(_p)
    _rename(_grp, _grp.get_command(_s), _new)
for _old, _new in RENAMED.items():
    _rename(bot, bot.get_command(_old), _new)
for _c in bot.commands:          # commands without a category were missing from .help
    _c.extras.setdefault("cat", "moderation")
    if _c.extras["cat"] is None:
        _c.extras["cat"] = "moderation"
for _k in [k for k in CAT_LABELS if not any(c.extras.get("cat") == k for c in bot.commands)]:
    del CAT_LABELS[_k]            # economy / levels etc. no longer exist: hide them from help and the dashboard

for _c in list(bot.tree.get_commands()):
    if _c.name not in ("dashboard", "help", "announce", "sent", "ytlink", "nuke"):    # anti-nuke / anti-raid / setup live in the dashboard only
        bot.tree.remove_command(_c.name)


if not TOKEN:
    raise SystemExit("DISCORD_TOKEN is missing. Copy .env.example to .env and put your bot token in it.")


def _on_sigterm(*_):
    flush_all()
    sys.exit(0)


try:
    signal.signal(signal.SIGTERM, _on_sigterm)
except (ValueError, AttributeError):
    pass

try:
    bot.run(TOKEN)
finally:
    mark_dirty()
    flush_all()
