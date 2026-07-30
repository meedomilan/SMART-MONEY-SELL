# Ahmed Futures — 4 Alerts Telegram Scanner

ماسح مستقل لجميع عقود Binance USDⓈ-M الدائمة على الفريمات **15m و1h و4h**. يتابع الشمعة الحية عبر WebSocket ويرسل عند **أول ظهور** للشرط، لا ينتظر الإغلاق.

## التنبيهات فقط

1. دخول الآن شراء / بيع
2. استعداد شراء / بيع
3. DELTA BUY / DELTA SELL
4. SMART MONEY BUY / SELL عند أول ظهور

كل رسالة تحتوي على زر يفتح العملة والفريم في TradingView.

## متغيرات Railway المطلوبة

ضع هذين المتغيرين فقط كحد أدنى:

```text
TELEGRAM_BOT_TOKEN=توكن البوت
TELEGRAM_CHAT_ID=معرف القناة أو المجموعة
```

ثم أضف:

```text
SEND_STARTUP_TEST=true
```

بعد Deploy ستصل رسالة اختبار تدل أن الاتصال مع Telegram يعمل. بعد ذلك يبدأ تحميل التاريخ اللازم لكل العملات والفريمات، ثم تظهر في السجل رسالة WebSocket subscribed.

## التثبيت على Railway

1. ارفع مجلد المشروع إلى مستودع GitHub جديد.
2. Railway → New Project → Deploy from GitHub Repo.
3. Variables → أضف TELEGRAM_BOT_TOKEN وTELEGRAM_CHAT_ID.
4. Deploy.
5. افتح Logs وتأكد من ظهور:

```text
Loaded ... perpetual USDT futures symbols
Bootstrap progress ...
WebSocket worker ... subscribed
```

## طريقة منع التأخير والتكرار

- بيانات الشمعة الحية تصل من Binance Futures WebSocket.
- الفحص يتم عند كل تحديث للشمعة.
- أول تحقق للعلامة يرسل فورًا.
- لا يكرر نفس نوع التنبيه لنفس العملة والفريم داخل نفس الشمعة.
- يعيد الاتصال تلقائيًا إذا انقطع WebSocket.
- Telegram لديه طابور إرسال مع إعادة محاولة تلقائية عند 429 أو أخطاء الشبكة.

## ملاحظة فنية مهمة

منطق دخول الآن والاستعداد وDelta وSmart Money منقول من إعدادات النسخة v15.3. توافق الفريمات للمرحلتين المبكرة والدخول يحسب داخليًا من 15m و1h و4h و1d، بينما التنبيهات لا ترسل إلا للفريمات الثلاثة المطلوبة.

الإشارة المبكرة قد تختفي قبل إغلاق الشمعة؛ هذا طبيعي لأنها مطلوبة عند أول ظهور.
