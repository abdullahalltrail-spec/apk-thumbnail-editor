from datetime import datetime, timedelta, timezone
import logging

from motor.motor_asyncio import AsyncIOMotorClient
from pymongo import ReturnDocument
from pymongo.errors import DuplicateKeyError

import config as C

log = logging.getLogger("filebot.db")


def now():
    return datetime.now(timezone.utc).replace(tzinfo=None)


def is_premium(user):
    if not user:
        return False
    pu = user.get("premium_until")
    return bool(pu and pu > now())


class Store:
    def __init__(self):
        self.client = AsyncIOMotorClient(
            C.MONGO_URI,
            serverSelectionTimeoutMS=10000,
            connectTimeoutMS=10000,
        )
        db = self.client[C.MONGO_DB]
        self.users = db.users
        self.channels = db.channels
        self.tokens = db.tokens
        self.rate_limits = db.rate_limits

    async def init(self):
        await self.users.create_index("referred_by")
        await self.tokens.create_index("expires_at", expireAfterSeconds=0)
        await self.tokens.create_index("_id", unique=True)
        await self.rate_limits.create_index("expires_at", expireAfterSeconds=0)
        await self.rate_limits.create_index([("uid", 1), ("action", 1)], unique=True)

    async def check_rate_limit(self, uid: int, action: str, limit: int, window_sec: int) -> bool:
        current = now()
        doc_id = f"{uid}:{action}"
        doc = await self.rate_limits.find_one({"_id": doc_id})

        if not doc or doc.get("expires_at", current) <= current:
            await self.rate_limits.update_one(
                {"_id": doc_id},
                {
                    "$set": {
                        "uid": uid,
                        "action": action,
                        "count": 1,
                        "expires_at": current + timedelta(seconds=window_sec),
                    }
                },
                upsert=True,
            )
            return True

        if doc.get("count", 0) >= limit:
            log.warning("event=rate_limited uid=%s action=%s count=%s", uid, action, doc.get("count"))
            return False

        await self.rate_limits.update_one({"_id": doc_id}, {"$inc": {"count": 1}})
        return True

    async def get_user(self, uid):
        return await self.users.find_one({"_id": uid})

    async def ensure_user(self, uid, name, referred_by=None):
        await self.users.update_one(
            {"_id": uid},
            {
                "$setOnInsert": {
                    "name": name,
                    "lang": "bn",
                    "credits": 0,
                    "referrals": 0,
                    "premium_until": None,
                    "referred_by": referred_by if referred_by != uid else None,
                    "rewarded": False,
                    "ads_watched": 0,
                    "joined_at": now(),
                },
                "$set": {"last_seen": now()},
            },
            upsert=True,
        )

    async def set_lang(self, uid: int, lang: str):
        if lang not in ("bn", "en", "hi", "ar"):
            lang = "bn"
        await self.users.update_one({"_id": uid}, {"$set": {"lang": lang}}, upsert=True)

    async def spend_credit(self, uid):
        r = await self.users.find_one_and_update(
            {"_id": uid, "credits": {"$gt": 0}}, {"$inc": {"credits": -1}}
        )
        return r is not None

    async def refund_credit(self, uid):
        await self.users.update_one({"_id": uid}, {"$inc": {"credits": 1}})

    async def reward_referral_if_due(self, uid):
        u = await self.users.find_one_and_update(
            {"_id": uid, "rewarded": False, "referred_by": {"$ne": None}},
            {"$set": {"rewarded": True}},
        )
        if not u:
            return None
        ref_id = u["referred_by"]
        r = await self.users.find_one_and_update(
            {"_id": ref_id},
            {"$inc": {"referrals": 1, "credits": 1}},
            return_document=ReturnDocument.AFTER,
        )
        if not r:
            return None
        premium_given = False
        if r["referrals"] <= C.REFERRAL_PREMIUM_LIMIT:
            base = r.get("premium_until") or now()
            if base < now():
                base = now()
            await self.users.update_one(
                {"_id": ref_id},
                {"$set": {"premium_until": base + timedelta(days=C.REFERRAL_PREMIUM_DAYS)}},
            )
            premium_given = True
        log.info("event=referral_rewarded uid=%s ref_id=%s premium_given=%s", uid, ref_id, premium_given)
        return ref_id, premium_given

    async def create_token(self, token, uid):
        try:
            await self.tokens.insert_one({
                "_id": token,
                "uid": uid,
                "used": False,
                "expires_at": now() + timedelta(seconds=C.TOKEN_TTL_SECONDS),
            })
            return True
        except DuplicateKeyError:
            log.warning("event=token_duplicate uid=%s", uid)
            return False

    async def redeem_token(self, token, uid):
        doc = await self.tokens.find_one_and_update(
            {"_id": token, "uid": uid, "used": False, "expires_at": {"$gt": now()}},
            {"$set": {"used": True, "used_at": now()}},
        )
        if not doc:
            log.warning("event=token_redeem_failed uid=%s", uid)
            return False
        await self.users.update_one({"_id": uid}, {"$inc": {"credits": 1, "ads_watched": 1}})
        log.info("event=token_redeemed uid=%s", uid)
        return True

    async def add_premium(self, uid, days):
        u = await self.users.find_one({"_id": uid})
        base = (u or {}).get("premium_until") or now()
        if base < now():
            base = now()
        new_until = base + timedelta(days=days)
        await self.users.update_one(
            {"_id": uid}, {"$set": {"premium_until": new_until}}, upsert=True
        )
        return new_until

    async def upsert_channel(self, chat_id, title, is_admin):
        await self.channels.update_one(
            {"_id": chat_id}, {"$set": {"title": title, "is_admin": is_admin}}, upsert=True
        )

    async def admin_channels(self):
        return [c async for c in self.channels.find({"is_admin": True})]

    async def stats(self):
        return {
            "users": await self.users.count_documents({}),
            "channels": await self.channels.count_documents({"is_admin": True}),
        }
