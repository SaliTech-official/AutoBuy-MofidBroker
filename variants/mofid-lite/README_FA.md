# حالت سبک (lite) — نسخهٔ آزمایشی `mofid/`

اسنپ‌شات جدا از `mofid/` با فقط دو تغییر:

1. کروم به‌صورت headless (بدون صفحهٔ نمایشی) اجرا می‌شود — با چند سفارش
   همزمان، فشار CPU و RAM خیلی کمتر است.
2. instanceها پله‌ای شروع می‌شوند (پیش‌فرض هرکدام ۳ ثانیه بعد از قبلی،
   قابل تغییر با `--launch-stagger-s`) تا آماده‌سازی کروم‌ها روی هم نیفتد.

بقیهٔ کد عیناً نسخهٔ اصلی است و پشتیبان UI هم دارد.

## اجرا

قدم ۱:

```
cd D:\EasyTraderAutoBuyer\AutoBuy-MofidBroker\variants\mofid-lite
```

قدم ۲:

```
Copy-Item ..\..\run_many.json .
```

قدم ۳ (پیش‌نمایش، بدون سفارش):

```
python run_many.py --config run_many.json --dry-run
```

قدم ۴ (اجرای واقعی، ۱۰ تا ۱۵ دقیقه قبل از ساعت هدف):

```
python run_many.py --config run_many.json
```

لاگ‌ها در `variants/logs/` ساخته می‌شوند. راهنمای مقایسهٔ حالت‌ها:
`variants/README_FA.md`.
