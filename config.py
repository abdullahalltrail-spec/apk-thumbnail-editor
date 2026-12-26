import os


def _int(name, default=0):
    v = os.getenv(name, "").strip()
    return int(v) if v else default


API_ID = _int("API_ID")
API_HASH = os.getenv("API_HASH", "")
BOT_TOKEN = os.getenv("BOT_TOKEN", "")

MONGO_URI = os.getenv("MONGO_URI", "")
MONGO_DB = os.getenv("MONGO_DB", "file_bot")

ADMIN_IDS = {
    int(x) for x in os.getenv("ADMIN_IDS", "").replace(" ", "").split(",") if x.isdigit()
}

HELP_CHANNEL = os.getenv("HELP_CHANNEL", "")
HELP_CHANNEL_LINK = os.getenv("HELP_CHANNEL_LINK", "")

AD_PAGE_URL = os.getenv("AD_PAGE_URL", "")

PORT = _int("PORT", 10000)
TMP_DIR = os.getenv("TMP_DIR", "tmp_work")
MAX_FILE_BYTES = 2 * 1024 * 1024 * 1024
MAX_CONCURRENT_JOBS = _int("MAX_CONCURRENT_JOBS", 2)

TOKEN_TTL_SECONDS = 600
REFERRAL_PREMIUM_LIMIT = 3
REFERRAL_PREMIUM_DAYS = 1
