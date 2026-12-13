"""
Central registry of every selector the AsaTrader (Agah) tooling uses.

AsaTrader — the web trading platform of Agah Brokerage (کارگزاری آگاه),
developed by Vista System Asa — lives at https://online.agah.com/ and is a
DIFFERENT platform from Mofid's EasyTrader. Nothing here is shared with
locators.py (EasyTrader); this module is standalone on purpose so the Agah
port never touches the Mofid code path.

Selector facts below were verified against the live Agah login panel by the
open-source community collector in alih0111/Company-Financial
(docs/AGAH_BROKER.md, go-app/py/broker_agah.py). If the login flow stops
finding a field, re-verify against the live DOM and update THIS file only.

Known login facts:
- Login panel: https://online.agah.com/login
- The captcha is an inline data-URL image (`img[src^='data:image']`), ~5 chars.
- Two login modes exist: one-step (user+password+captcha) and two-step with a
  dynamic SMS code. This tooling never automates captcha/OTP — the operator
  completes login by hand in the opened browser window.
- A persistent Chrome profile keeps the session; later runs reuse it and skip
  login entirely.
"""

# ── Login page ──────────────────────────────────────────
# Each entry is a tuple of candidate selectors, most-specific first.
LOGIN_USER_INPUT = (
    "input[name='userName']",
    "input[placeholder*='نام کاربری']",
    "input[placeholder*='کد ملی']",
    "input[name*='user']",
    "input[id*='user']",
)
LOGIN_PASS_INPUT = (
    "input[name='password']",
    "input[type='password']",
    "input[name*='pass']",
    "input[id*='pass']",
)
LOGIN_CAPTCHA_INPUT = (
    "input[name='captcha']",
    "input[placeholder*='روبرو']",
    "input[placeholder*='کد امنیتی']",
    "input[name*='captcha']",
)
LOGIN_SUBMIT_BUTTON = ("button[type='submit']",)

# The captcha picture is a data-URL inside the DOM (never a remote image).
CAPTCHA_IMAGE = ("img[src^='data:image']",)
CAPTCHA_REFRESH = (
    "button.fa-arrows-rotate",
    "button.fa-sync",
    "button.fa-redo",
)

# Text fragments that signal a failed login attempt.
LOGIN_ERROR_HINTS = ("کپچا", "نادرست", "اشتباه", "خطا", "ناموفق", "منقضی", "مسدود")

# Post-login marker: the app is a SPA; after login the URL moves under /auth/.
LOGIN_SUCCESS_URL_HINT = "/auth/"
