# اتصال اپ اجتماعی به صف crawl سایت

این API یک وب‌سایت عمومی را از URL داده‌شده crawl می‌کند و متن صفحه‌های همان سایت را یکجا تحویل می‌دهد تا اپ فراخواننده بتواند آن را برای RAG ایندکس کند. خود Business Discovery هیچ embedding یا نوشتنی در دیتابیس RAG انجام نمی‌دهد.

## رفتار صف و جداسازی از استخراج شماره

- درخواست‌های `POST /v1/site-crawls` و `POST /v1/discover` وارد یک صف پایدار SQLite می‌شوند و یک worker آن‌ها را یکی‌یکی اجرا می‌کند. ترتیب درخواست‌های آماده بر اساس زمان ثبت است؛ jobهای retry شده تا رسیدن زمان retry صف را متوقف نمی‌کنند.
- job سایت با `job_type=site_crawl` و نتیجه‌های وابسته به `job_id` ذخیره می‌شود. نتیجه‌ها با نتیجه‌ها یا شماره‌های jobهای Info مخلوط نمی‌شوند.
- قرارداد `/v1/discover`، رویدادهای SSE و استخراج شماره تغییر نکرده است. به‌خاطر صف مشترک، crawl سایت ممکن است تا پایان یا retry آن، شروع job شماره‌گیریِ بعدی را عقب بیندازد.
- jobهای سایت با خطای موقت حداکثر سه بار تلاش می‌شوند؛ نتیجهٔ ناقص در هر تلاش منتشر نمی‌شود.

## احراز هویت و آدرس پایه

از آدرس HTTPS عمومی یا VPN که reverse proxy آن را به سرویس Business Discovery روی پورت `8091` وصل می‌کند استفاده کنید. `127.0.0.1` فقط وقتی معتبر است که caller روی همان میزبان باشد. همهٔ endpointهای زیر Bearer token می‌خواهند:

```http
Authorization: Bearer <BUSINESS_DISCOVERY_API_KEY>
```

کلید همان `API_KEY` روی سرور Business Discovery است؛ آن را در مخزن Git یا لاگ درخواست‌ها قرار ندهید. reverse proxy باید مسیرهای `/v1/site-crawls/...` را عبور دهد.

## ۱. ثبت درخواست

```http
POST /v1/site-crawls
Authorization: Bearer <API_KEY>
Idempotency-Key: bot-42-refresh-7
Content-Type: application/json
```

```json
{
  "request_id": "bot-42-refresh-7",
  "bot_id": "42",
  "url": "https://example.ir/"
}
```

`request_id` را برای تمام retryهای HTTP همان عملیات ثابت نگه دارید و مقدار `Idempotency-Key` را در صورت ارسال دقیقاً برابر آن بگذارید. ثبت مجدد همان شناسه و همان bot و URL، همان job قبلی را برمی‌گرداند. استفاده از شناسهٔ یکسان برای bot یا URL متفاوت پاسخ `409` می‌دهد. برای refresh محتوای سایت یک `request_id` تازه بسازید.

URL باید HTTPS باشد و hostname آن به آدرس عمومی resolve شود. درخواست‌هایی که به IP خصوصی/لوکال اشاره کنند پذیرفته نمی‌شوند. نتیجه فقط صفحه‌هایی را شامل می‌شود که hostname آن‌ها با hostname URL ورودی یکی باشد (`www.` در مقایسه نادیده گرفته می‌شود)؛ لینک‌های بیرونی به RAG برگردانده نمی‌شوند.

پاسخ موفق `202 Accepted` است و نمونه‌ای شبیه این دارد:

```json
{
  "job_id": "a1b2c3...",
  "request_id": "bot-42-refresh-7",
  "bot_id": "42",
  "url": "https://example.ir/",
  "status": "queued",
  "page_count": 0,
  "attempt_count": 0,
  "created": true,
  "status_url": "/v1/site-crawls/a1b2c3...",
  "result_url": "/v1/site-crawls/a1b2c3.../result",
  "stop_url": "/v1/jobs/a1b2c3.../stop"
}
```

فقط وقتی `created` برابر `false` است، درخواست با شناسهٔ idempotency قبلاً ثبت شده و همان `job_id` را دنبال کنید.

## ۲. پیگیری صف و پایان crawl

هر ۵ تا ۱۰ ثانیه `GET /v1/site-crawls/{job_id}` را با Bearer token بخوانید. وضعیت‌ها:

- `queued`: job در صف است؛ تا خالی‌شدن worker منتظر بمانید.
- `running`: crawl در حال انجام است؛ `page_count` تعداد صفحه‌های دیده‌شده تا آن لحظه را گزارش می‌کند.
- `completed`: نتیجه آماده است؛ مرحلهٔ بعد نتیجه را دریافت کند.
- `failed`: سه تلاش پایان یافته‌اند؛ پیام `error` را ثبت کنید و در صورت تصمیم به تلاش مجدد یک `request_id` جدید بسازید.
- `stopped`: لغو انجام شده است؛ این وضعیت را موفقیت RAG حساب نکنید.

برای لغو صریح job، `POST` را به `stop_url` بفرستید. پاسخ `202` فقط پذیرش توقف است؛ status را پیگیری کنید تا `stopped` شود. قطع اتصال caller به‌تنهایی نباید job را لغو کند.

نمونهٔ polling با curl:

```bash
BASE_URL="https://business-discovery.example.com"
JOB_ID="a1b2c3..."
API_KEY="..."

curl --fail-with-body \
  -H "Authorization: Bearer ${API_KEY}" \
  "${BASE_URL}/v1/site-crawls/${JOB_ID}"
```

## ۳. دریافت تمام صفحه‌ها و ساخت RAG

فقط پس از مشاهدهٔ `status=completed` این endpoint را بخوانید:

```http
GET /v1/site-crawls/{job_id}/result
Authorization: Bearer <API_KEY>
```

پیش از تکمیل پاسخ `409` است. پاسخ کامل شامل نمونهٔ زیر است:

```json
{
  "job_id": "a1b2c3...",
  "request_id": "bot-42-refresh-7",
  "bot_id": "42",
  "status": "completed",
  "page_count": 2,
  "page_limit_reached": false,
  "pages": [
    {
      "url": "https://example.ir/",
      "title": "عنوان صفحه",
      "description": "توضیح صفحه",
      "markdown": "متن استخراج‌شدهٔ صفحه"
    },
    {
      "url": "https://example.ir/about",
      "title": "دربارهٔ ما",
      "description": "",
      "markdown": "متن صفحهٔ دربارهٔ ما"
    }
  ]
}
```

اپ caller باید `pages` را فقط در namespace مربوط به همان `bot_id` ایندکس کند. بهتر است revision جدید را کامل بسازد و فقط پس از موفقیت، آن را فعال کند؛ اگر crawl یا ساخت RAG شکست خورد، revision قبلی را نگه دارد. برای جلوگیری از chunk تکراری، URL صفحه را همراه `bot_id` و revision در کلید metadata ذخیره کنید.

`page_limit_reached=true` یعنی crawl به سقف صفحهٔ تنظیم‌شده رسیده است؛ ممکن است سایت صفحه‌های بیشتری داشته باشد. متن هر صفحه حداکثر ۲۰۰٬۰۰۰ کاراکتر است. در این حالت نتیجه را کامل فرض نکنید: `SOCIAL_SITE_CRAWL_MAX_PAGES` را متناسب با سایت بالا ببرید و با یک درخواست تازه دوباره crawl کنید.

## محدودیت‌های عملیاتی

مقادیر پیش‌فرض مستقل از محدودیت‌های Info هستند:

```dotenv
SOCIAL_SITE_CRAWL_MAX_PAGES=500
SOCIAL_SITE_CRAWL_MAX_DEPTH=8
SOCIAL_SITE_CRAWL_TIMEOUT_SECONDS=14400
```

حدهای سرویس به‌ترتیب ۵۰۰۰ صفحه، عمق ۲۰ و ۲۴ ساعت برای هر تلاش هستند. برای شروع، سقف را بی‌جهت بالا نبرید؛ crawl سایت‌های بسیار بزرگ می‌تواند مدت طولانی صف مشترک را اشغال کند. نتیجه‌ها هفت روز نگه داشته می‌شوند (مقدار قابل تنظیم با `JOB_TTL_SECONDS`).

## نمونهٔ سادهٔ Python

```python
import time
import os
import requests

base = "https://business-discovery.example.com"
api_key = os.environ["BUSINESS_DISCOVERY_API_KEY"]
request_id = "bot-42-refresh-7"
headers = {
    "Authorization": "Bearer " + api_key,
    "Idempotency-Key": request_id,
}

created = requests.post(
    base + "/v1/site-crawls",
    headers=headers,
    json={"request_id": request_id, "bot_id": "42", "url": "https://example.ir/"},
    timeout=20,
)
created.raise_for_status()
job = created.json()

while True:
    status = requests.get(base + job["status_url"], headers=headers, timeout=20)
    status.raise_for_status()
    state = status.json()
    if state["status"] == "completed":
        result = requests.get(base + job["result_url"], headers=headers, timeout=60)
        result.raise_for_status()
        pages = result.json()["pages"]
        break
    if state["status"] in {"failed", "stopped"}:
        raise RuntimeError(f"Site crawl {state['status']}: {state.get('error') or state.get('reason')}")
    time.sleep(8)

# اینجا pages را به صورت اتمی در RAG مربوط به همین bot_id جایگزین کنید.
```

برای retry درخواست POST، همان `request_id` و همان body را استفاده کنید. برای لغو، به `job["stop_url"]` درخواست POST بزنید و نتیجه را با status پیگیری کنید.
