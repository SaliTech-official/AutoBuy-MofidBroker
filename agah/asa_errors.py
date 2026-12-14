"""Heuristic classification of Agah/AsaTrader OMS failures → clear Persian text.

The numeric ``errorCode`` map is NOT captured (only ``-1`` = success is
known), so failures are classified by the broker's Persian message text.
Extend the tables below as real error responses are seen — never invent
numeric codes.

Used by the runners so a rejected order prints one actionable line instead
of a raw JSON blob.
"""

from __future__ import annotations

# keyword (substring of the broker message) → (category, title, hint)
# Order matters: first match wins; put the most specific phrases first.
_RULES: tuple[tuple[str, str, str], ...] = (
    ("خارج از بازه", "price_band",
     "قیمت خارج از بازهٔ مجاز امروز است — سقف/کف قیمت را از دیده‌بان بازار بگیر و PRICE را اصلاح کن."),
    ("بازه قیمت", "price_band",
     "قیمت خارج از بازهٔ مجاز امروز است — سقف/کف قیمت را از دیده‌بان بازار بگیر و PRICE را اصلاح کن."),
    ("حداقل ارزش", "min_value",
     "ارزش سفارش زیر حداقل (۵۰۰٬۰۰۰ تومان + کارمزد) است — قیمت×تعداد را بالا ببر."),
    ("موجودی", "insufficient",
     "موجودی/قدرت خرید کافی نیست — مبلغ را شارژ کن یا حجم را کم کن."),
    ("قدرت خرید", "insufficient",
     "موجودی/قدرت خرید کافی نیست — مبلغ را شارژ کن یا حجم را کم کن."),
    ("کافی نیست", "insufficient",
     "موجودی/قدرت خرید کافی نیست — مبلغ را شارژ کن یا حجم را کم کن."),
    ("تکراری", "duplicate",
     "سفارش مشابهی قبلاً ثبت شده — قبل از تلاش دوباره حتماً لیست سفارش‌ها را چک کن."),
    ("فاصله", "rate_limit",
     "فاصلهٔ سفارش‌ها کمتر از حد مجاز کارگزار است — فاصلهٔ ۴۵۰ms را رعایت کن."),
    ("تعداد درخواست", "rate_limit",
     "تعداد درخواست‌ها زیاد است — چند لحظه صبر کن."),
    ("متوقف", "instrument",
     "نماد متوقف/غیرفعال است — امروز امکان خرید ندارد."),
    ("مجاز به معامله", "instrument",
     "نماد مجاز به معامله نیست — وضعیت نماد را در دیده‌بان چک کن."),
    ("نماد", "instrument",
     "نماد نامعتبر یا ناشناخته است — ISIN را چک کن."),
    ("حجم", "quantity",
     "حجم/تعداد سفارش نامعتبر است — مضربی از اندازهٔ مبادله یا حداکثر ۲۰۰٬۰۰۰ سهم در هر سفارش."),
    ("تعداد", "quantity",
     "حجم/تعداد سفارش نامعتبر است — مضربی از اندازهٔ مبادله یا حداکثر ۲۰۰٬۰۰۰ سهم در هر سفارش."),
    ("ساعت", "market_window",
     "خارج از ساعت معاملاتی است (شنبه تا چهارشنبه ۰۸:۴۵ تا ۱۲:۳۰)."),
    ("بازار", "market_window",
     "بازار برای این سفارش باز نیست — ساعت معاملات را چک کن."),
    ("خطا", "unknown", ""),
    ("ناموفق", "unknown", ""),
)

UNKNOWN = ("unknown", "خطای ناشناخته", "متن کامل خطا را برای پشتیبانی نگه دار.")


def classify(message: str) -> dict:
    """Classify a broker message → {"category", "title", "hint"}."""
    msg = message or ""
    for kw, category, hint in _RULES:
        if kw in msg:
            title = msg.strip()[:120] or category
            return {"category": category, "title": title, "hint": hint}
    category, title, hint = UNKNOWN
    return {"category": category, "title": msg.strip()[:120] or title, "hint": hint}


def friendly(message: str) -> str:
    """One actionable Persian line for a broker failure message."""
    info = classify(message)
    parts = [f"❌ {info['title']}"]
    if info["hint"]:
        parts.append(f"👉 {info['hint']}")
    return "\n".join(parts)
