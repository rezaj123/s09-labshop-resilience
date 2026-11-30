# پاسخ‌ها

نام و شماره‌ی دانشجویی: رضا شالچیان تبریزی — ۴۰۳۳۱۰۶۲

لینک Fork: https://github.com/rezaj123/s09-labshop-resilience

خروجی آخرین `bash chaos.sh` (یا لینک اجرای Actions):
```
================ LabShop chaos results ================
PASS  RES-1  PayFast hung for 8s, the shop answered in 2.8s
PASS  RES-2  declined: 1 call; 503 x2: paid on attempt 3; waits [132 164 41] ms; 503 forever: 3 attempts in 1.2s
PASS  RES-3  3 attempts, one charge: every attempt carried the same Idempotency-Key
PASS  RES-4  timeout: 504 + PAYMENT_UNKNOWN, then PAID by the reconciler; 503 x3: 503 + FAILED
PASS  RES-5  same key: same answer, one charge; other body: 409; five at once: one charge (answers: 409 409 409 409 201)
PASS  RES-6  3 orders paid while RabbitMQ was down; the kitchen got all 3 after it came back
PASS  RES-7  one event delivered twice: one ticket; messages are acked by the kitchen
PASS  RES-8  (optional) order 4 failed fast (0.0s, 503); orders were paid again after PayFast recovered
=======================================================
7 of 7 required problems pass
```

## علت ریشه‌ای و اصلاح (هر کدوم یکی دو خط)

| مشکل | علت ریشه‌ای | چی رو عوض کردید |
|---|---|---|
| RES-1 | `http.Client` در `NewPayFast` بدون Timeout ساخته شده بود و `PAYFAST_TIMEOUT_MS` را نمی‌خواند، پس در کندی PayFast درخواست‌ها گیر می‌کردند. | خواندن `PAYFAST_TIMEOUT_MS` در `shop/main.go` و تنظیم `Timeout` روی `http.Client` در `NewPayFast` (`shop/payfast.go`). |
| RES-2 | کارت ردشده (`402`) هم Retry می‌شد و فاصله‌ی بین تلاش‌ها همیشه ثابت `1s` بدون Backoff و Jitter بود. | توقف فوری روی `402` و خطاهای غیرتکراری؛ Retry فقط برای خطای شبکه و `429/502/503/504` تا ۳ بار با `random(0, min(1s, 200ms × 2^(n-1)))`. |
| RES-3 | در حلقه‌ی `Charge` برای هر تلاش `newID()` فراخوانی می‌شد و هر Retry یک `Idempotency-Key` جدید می‌فرستاد. | تولید یک `Idempotency-Key` یکتا قبل از حلقه‌ی Retry تا تمام تلاش‌های یک سفارش کلید یکسان بفرستند. |
| RES-4 | پاسخ‌های مبهمِ Timeout هم مثل شکست قطعی به `502 PAYMENT_FAILED` و `FAILED` تبدیل می‌شدند و شانس تشخیص پرداخت انجام‌شده از دست می‌رفت. | نگاشت `Unknown` (Timeout و خطای شبکه غیر از `ECONNREFUSED`) به `504 UPSTREAM_TIMEOUT` + `PAYMENT_UNKNOWN` برای بررسی Reconciler، و `Unavailable` به `503 SERVICE_UNAVAILABLE` + `FAILED`. |
| RES-5 | الگوی «اول بررسی کن، آخر ذخیره کن» با درخواست‌های هم‌زمان Race داشت و `request_hash` مقایسه نمی‌شد. | رزرو کلید با `INSERT ... ON CONFLICT DO NOTHING` هم‌زمان با ایجاد سفارش در تراکنش اول؛ در تداخل بررسی Hash (`409 IDEMPOTENCY_KEY_REUSED`)، `status_code` خالی (`409 REQUEST_IN_PROGRESS`) یا بازپخش؛ و ثبت نتیجه در تراکنش دوم. |
| RES-6 | `setStatus` بعد از آپدیت سفارش مستقیماً پیام را به RabbitMQ می‌فرستاد (Dual Write) که با خاموشی Broker رویداد گم می‌شد. | جایگزینی `Publish` مستقیم در `setStatus` با `insertEvent` برای نوشتن در `outbox` داخل همان تراکنش دیتابیس تا `runRelay` بعداً منتشر کند. |
| RES-7 | آشپزخانه با `autoAck=true` پیام می‌گرفت و بدون کنترل تکراری بودن، مستقیم در `tickets` درج می‌کرد. | غیرفعال کردن `autoAck`، درج `event_id` در `processed_events` با `ON CONFLICT DO NOTHING` قبل از ساخت تیکت در یک تراکنش، و ارسال `Ack` فقط بعد از Commit. |
| RES-8 (اختیاری) | در کندی طولانی PayFast هر سفارش تا پایان همه‌ی Timeoutهای Retry معطل می‌ماند. | افزودن Circuit Breaker (Closed/Open/Half-Open) روی `PayFast.Charge` تا بعد از ۳ شکست متوالی مدار باز شده، درخواست‌ها سریع `503` بگیرند و بعد از ۵ ثانیه با یک آزمایش Half-Open بسته شود. |

## پنج سؤال کوتاه

1. بعد از درست کردن RES-1، `chaos.sh` نشون داد یه سفارش سه بار شارژ شده. چرا درست کردن Timeout اوضاع رو بدتر کرد؟
قبل از RES-1 کلاینت Timeout نداشت، پس تا آماده شدن جواب ۸ ثانیه‌ای PayFast صبر می‌کرد و در همان تلاش اول با موفقیت تمام می‌شد (Retry رخ نمی‌داد). وقتی Timeout گذاشتیم اما `Idempotency-Key` هنوز داخل حلقه‌ی Retry تولید می‌شد، PayFast درخواست اول را پردازش و کارت را شارژ می‌کرد ولی `shop` قبل از رسیدن جواب قطع می‌کرد و دو بار دیگر هم با کلیدهای جدید درخواست می‌فرستاد؛ در نتیجه هر سفارش به جای یک بار، سه بار شارژ شد.

2. چرا `504` با `PAYMENT_UNKNOWN` از `502 لطفاً دوباره تلاش کنید` درست‌تره؟ مشتری با جواب دوم چی کار می‌کنه؟
چون در Timeout نمی‌دانیم درخواست به درگاه رسیده و کارت شارژ شده یا نه. با جواب دوم (`502` و «لطفاً دوباره تلاش کنید»)، مشتری مطمئن می‌شود پرداخت ناموفق بوده و یک سفارش جدید ثبت می‌کند که منجر به دوبار شارژ شدن کارت می‌شود. اما `504` همراه با `PAYMENT_UNKNOWN` به مشتری می‌گوید نتیجه هنوز نامشخص است تا دوباره پرداخت نکند و Reconciler در پس‌زمینه وضعیت واقعی را از درگاه استعلام و نهایی کند.

3. در RES-5، چرا «اول کلید رو پیدا کن، آخر کار ذخیره‌ش کن» با پنج درخواست هم‌زمان خراب می‌شه، ولی `INSERT ... ON CONFLICT` نه؟
در روش اول هر پنج درخواست تقریباً هم‌زمان `SELECT` می‌زنند، هیچ‌کدام کلیدی در جدول نمی‌بینند و هر پنج‌تا وارد مرحله‌ی ساخت سفارش و شارژ کارت می‌شوند (Race Condition). اما در `INSERT ... ON CONFLICT DO NOTHING` قفل کلید اصلی `(key, operation)` در PostgreSQL تضمین می‌کند دقیقاً یک تراکنش درج را انجام دهد و چهار درخواست دیگر پس از Commit آن ردیف را با `status_code = NULL` ببینند و بلافاصله `409 REQUEST_IN_PROGRESS` بگیرند.

4. با Outbox، آشپزخونه کِی ممکنه یه `OrderPaid` رو دو بار بگیره؟ چرا بعد از RES-7 این مشکلی نیست؟
اگر Relay پیام را به RabbitMQ بفرستد و حتی Confirm بگیرد اما درست قبل از `UPDATE outbox SET published_at = now()` یا Commit تراکنش کرش کند (یا ارتباط بعد از ارسال قطع شود)، در دور بعدی همان ردیف را دوباره می‌فرستد. بعد از RES-7 این مشکلی ایجاد نمی‌کند چون آشپزخانه در یک تراکنش ابتدا `event_id` را با `ON CONFLICT DO NOTHING` در `processed_events` ثبت می‌کند؛ برای پیام تکراری هیچ ردیفی درج نمی‌شود، تیکت دوم ساخته نمی‌شود و پیام با خیال راحت `Ack` می‌گردد.

5. در سرویس تیم خودتون، یه فراخوانی بیرونی رو اسم ببرید که دقیقاً مشکل RES-4 رو داره (Timeout یعنی «نمی‌دونم»). اونجا وضعیت میانی چیه و کی اون رو حل می‌کنه؟
در سرویس تیم ما (**S6-RCN: سرویس تطبیق و مغایرت‌های LabBank** در `meisiio/starter-go`)، هنگام ارسال درخواست تغییر/اصلاح سند به سرویس دفترکل (**S2-LDG**) در جریان رسیدگی به یک مغایرت (`PATCH /api/v1/exceptions/{id}/resolve`) یا ارسال دستور استعلام/اعلام نتیجه به درگاه تسویه (**S5-STL** از جمله کانال `lab.s6.s5.command.report.inquire.v1`)، اگر فراخوانی Timeout بخورد معلوم نیست سرویس همسایه عملیات را اعمال کرده یا نه. وضعیت میانی در جدول `exceptions` مقدار **`UNDER_REVIEW`** (و در چرخه‌ی اجرای `reconciliation_jobs` هنگام انتظار پاسخ، وضعیت **`PENDING` / `IN_PROGRESS`**) است که بعداً یا توسط Reconciler پس‌زمینه از طریق استعلام مجدد از `S2Client` (`GET /api/v1/journal-entries?reference_id=...`) و گزارش تسویه S5، و یا توسط اپراتور مالی پس از بررسی اسناد دو طرف به وضعیت نهایی (`RESOLVED` / `COMPLETED`) تعیین‌تکلیف می‌شود.
