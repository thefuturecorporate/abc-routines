#!/usr/bin/env python3
"""Saarthi v6 — HR-Placements daily pipeline. Self-contained, prints metrics JSON for agent."""
import os, time, re, json, requests, base64
from datetime import date, datetime, timedelta
from google.oauth2.credentials import Credentials
from google.auth.transport.requests import Request
import gspread
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from googleapiclient.discovery import build

run_start = time.time()
log = []
def L(*a):
    line = f"[{time.time()-run_start:.0f}s] " + " ".join(map(str, a))
    log.append(line)
    print(line, flush=True)

# Memory (peer insights + lessons from past runs) — agent writes this before running
memory = {"dead_queries": [], "lessons": "(none yet)", "peer_insights": []}
try:
    memory = json.load(open("/tmp/saarthi_memory.json"))
except Exception:
    pass
DEAD_QUERIES = set(memory.get("dead_queries", []))
LESSONS = memory.get("lessons", "")
PEER_INSIGHTS = memory.get("peer_insights", [])
L(f"Memory: dead={len(DEAD_QUERIES)} lessons_len={len(LESSONS)} peer_insights={len(PEER_INSIGHTS)}")

SCOPES = [
    "https://www.googleapis.com/auth/spreadsheets",
    "https://www.googleapis.com/auth/gmail.send",
    "https://www.googleapis.com/auth/gmail.readonly",
]
TOKEN_PATH = os.environ.get("GOOGLE_TOKEN_PATH", os.path.expanduser("~/creds/google_sheets_token.json"))
creds = Credentials.from_authorized_user_file(TOKEN_PATH, SCOPES)
if creds.expired:
    creds.refresh(Request())
    with open(TOKEN_PATH, "w") as f:
        f.write(creds.to_json())
gc = gspread.authorize(creds)
SHEET_ID = "1McPmHBopsvDfHrTvPebek2GrPv-yIL6nQTqxioC568I"
sh = gc.open_by_key(SHEET_ID)
pipeline = sh.worksheet("Employer_Pipeline")
replies_ws = sh.worksheet("Employer_Replies")
L("Auth OK")

# Time-aware existing map (Option C dedup)
existing = pipeline.get_all_values()[1:]
existing_map = {}
THIRTY = datetime.now() - timedelta(days=30)
for er in existing:
    if len(er) >= 7:
        key = (er[1].lower().strip(), er[6].lower().strip())
        try:
            d = datetime.strptime(er[0], "%Y-%m-%d")
        except Exception:
            d = datetime.now()
        status = er[13] if len(er) >= 14 else ""
        existing_map[key] = (d, status)
L(f"Existing pipeline rows: {len(existing)}, dedup keys: {len(existing_map)}")

# Reply sweep via hr5 Apps Script webhook (filters Drive notifs + mailer-daemon at source)
HR5_WEBHOOK = "https://script.google.com/macros/s/AKfycbxtrLULki6X_cMdNRqhuLnyQScvsqOH8O4hDqOuVGEJrIZTOckkwLQnNGLMdBdRkcYt/exec"
hot = []
rrows = []
try:
    rr = requests.get(HR5_WEBHOOK, timeout=20, allow_redirects=True)
    rs = rr.json().get("replies", []) if rr.ok else []
    for r in rs:
        cls = r.get("classification", "UNCLEAR")
        rrows.append([
            date.today().isoformat(), "", "",
            r.get("extracted_phone") or "",
            r.get("from_email", ""),
            r.get("body_snippet", "")[:500],
            cls, "",
            "Send Profiles" if cls == "INTERESTED" else "Follow-up",
            "",
        ])
        if cls == "INTERESTED":
            hot.append(r)
    if rrows:
        replies_ws.append_rows(rrows, value_input_option="RAW")
    L(f"Replies fetched={len(rs)} hot={len(hot)}")
except Exception as e:
    L(f"reply err: {e}")

# Apify (sequential, slug ~, accept 200/201) — token from env (no hardcoded secrets)
APIFY_TOKEN = os.environ.get("APIFY_API_TOKEN", "")
if not APIFY_TOKEN:
    raise RuntimeError("APIFY_API_TOKEN env var not set")

def apify(slug, payload):
    url_slug = slug.replace("/", "~")
    try:
        r = requests.post(
            f"https://api.apify.com/v2/acts/{url_slug}/run-sync-get-dataset-items",
            params={"token": APIFY_TOKEN}, json=payload, timeout=120,
        )
        return r.json() if r.status_code in (200, 201) else []
    except Exception:
        return []

ALL_QUERIES = [
    ("misceres/indeed-scraper", {"position": "AutoCAD designer fresher",        "location": "Pune",        "country": "IN", "maxItems": 15}),
    ("misceres/indeed-scraper", {"position": "Python developer fresher",         "location": "Pune",        "country": "IN", "maxItems": 15}),
    ("misceres/indeed-scraper", {"position": "Mechanical design engineer trainee","location": "Aurangabad", "country": "IN", "maxItems": 15}),
    ("misceres/indeed-scraper", {"position": "Civil engineer fresher",           "location": "Sangli",      "country": "IN", "maxItems": 10}),
    ("misceres/indeed-scraper", {"position": "Java developer fresher",           "location": "Pune",        "country": "IN", "maxItems": 15}),
    ("misceres/indeed-scraper", {"position": "Revit architect fresher",          "location": "Pune",        "country": "IN", "maxItems": 15}),
    ("misceres/indeed-scraper", {"position": "SolidWorks fresher",               "location": "Pune",        "country": "IN", "maxItems": 10}),
    ("misceres/indeed-scraper", {"position": "AutoCAD designer fresher",         "location": "Kolhapur",    "country": "IN", "maxItems": 10}),
    ("misceres/indeed-scraper", {"position": "AutoCAD designer fresher",         "location": "Ahmednagar",  "country": "IN", "maxItems": 10}),
    ("misceres/indeed-scraper", {"position": "Full Stack developer fresher",     "location": "Pune",        "country": "IN", "maxItems": 15}),
]
queries = [(s, p) for s, p in ALL_QUERIES if f"{p['position']}@{p['location']}" not in DEAD_QUERIES]
skipped_dead = len(ALL_QUERIES) - len(queries)
L(f"Queries: {len(queries)} active ({skipped_dead} skipped per memory)")

openings = []
query_yield = {}
for slug, p in queries:
    if time.time() - run_start > 540:
        L("Apify time-budget exhausted")
        break
    items = apify(slug, p)
    qkey = f"{p['position']}@{p['location']}"
    query_yield[qkey] = len(items)
    for it in items:
        it["_scraper"] = slug
        it["_q"] = qkey
        openings.append(it)
    L(f"  {p['position'][:30]}@{p['location']}: {len(items)}")
L(f"Total raw openings: {len(openings)}")

# Filter
ABC = ["AutoCAD","Creo","CATIA","SolidWorks","ANSYS","Revit","ETABS","STAAD","SketchUp","Lumion","V-Ray","VRay","3ds Max","PLC","SCADA","MATLAB","Java","Python","React","MERN","CCNA","Cyber","Cloud","Linux","Data Science","ML","IoT","Selenium","SQL","Power BI","ASP.NET","PCB","Embedded","NX","Fusion 360","Mastercam","BIM","Tally","HVAC","Primavera","EPLAN","ETAP","Hypermesh","Enscape"]
MH = ["pune","pimpri","hinjewadi","wakad","kharadi","aundh","baner","talegaon","chakan","aurangabad","sambhajinagar","chhatrapati","sangli","miraj","kolhapur","ahmednagar","nashik","baramati","nagpur","mumbai","navi mumbai","thane","solapur","satara","latur","beed","jalna","maharashtra"]
FRESH = re.compile(r'\b(fresher|0[\s\-](?:to[\s\-])?[12]\s*y|entry[\s\-]?level|new graduate|recent graduate|graduate trainee|trainee engineer|campus hire|off[\s\-]?campus|2024 batch|2025 batch|2026 batch)\b', re.I)
SENIOR = re.compile(r'\b(senior|sr\.|sr\s|lead engineer|team lead|tech lead|manager|director|principal|VP\s|chief|head of|specialist|consultant|expert\s|[3-9]\+?\s*yrs?|minimum\s*[2-9]\s*y)\b', re.I)
MOBILE = re.compile(r'(?<!\d)(?:\+?91[\s\-]?|0)?([6-9]\d{9})(?!\d)')
EMAIL = re.compile(r'\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b')
OWN = ["abctrainings.in","avinashchate.com","thefuturecorporate.com"]
PERS = ["gmail.com","yahoo.com","yahoo.co.in","hotmail.com","outlook.com","rediffmail.com","live.com","aol.com","icloud.com"]
GEN = ["noreply","no-reply","postmaster","mailer-daemon","bounce","donotreply","abuse","press","privacy"]

def val_email(e, comp):
    e = e.lower().strip()
    if "@" not in e:
        return False
    local, dom = e.rsplit("@", 1)
    if dom in OWN or dom in PERS or "google.com" in dom:
        return False
    if any(local.startswith(g) for g in GEN):
        return False
    cc = re.sub(r'\b(pvt|ltd|limited|inc|corp|co|company|private)\b', '', comp.lower())
    cc = re.sub(r'[^a-z0-9]', '', cc)[:15]
    if len(cc) >= 4 and cc not in dom:
        if local in ["hr","careers","recruiting","talent","jobs","placement"]:
            return True
        return False
    return True

run_seen = set()
filtered = []
query_match = {}
# Skip own-brand companies — they're our own postings, never pitch ourselves
OWN_COMPANIES = ["abc trainings", "avinash chate", "the future corporate", "thefuturecorporate"]
for o in openings:
    desc = (o.get("description") or "").lower()
    title = (o.get("positionName") or "").lower()
    company = (o.get("company") or "").strip()
    loc = (o.get("location") or "").lower()
    full = title + " " + desc + " " + loc
    if any(own in company.lower() for own in OWN_COMPANIES):
        continue  # own-company posting, skip entirely
    if SENIOR.search(full):
        continue
    if not FRESH.search(full):
        continue
    matched = [s for s in ABC if s.lower() in full]
    spec = [s for s in matched if s not in ["AI", "ML"]]
    if len(spec) < 1 and len(matched) < 2:
        continue
    if not any(c in loc for c in MH):
        continue
    rkey = (company.lower(), title)
    if rkey in run_seen:
        continue
    run_seen.add(rkey)
    qkey = o.get("_q", "?")
    query_match[qkey] = query_match.get(qkey, 0) + 1
    o["_matched"] = matched[:5]
    o["_company"] = company
    o["_title"] = o.get("positionName", "")
    o["_city"] = next((c.title() for c in ["pune","aurangabad","sambhajinagar","sangli","kolhapur","ahmednagar","nashik","baramati","nagpur","mumbai","navi mumbai","thane"] if c in loc), "Maharashtra")
    rd = o.get("description") or ""
    m = MOBILE.search(rd)
    if m:
        o["_phone"] = m.group(1)
    em = EMAIL.search(rd)
    if em and val_email(em.group(0), company):
        o["_email"] = em.group(0).lower()
    filtered.append(o)
L(f"Filtered: {len(filtered)}")

# Time-aware dedup
recent_dupes = 0
reposts = 0
dead_skips = 0
rows = []
today = date.today().isoformat()
for o in filtered[:50]:
    key = (o["_company"].lower(), o["_title"].lower())
    if key in existing_map:
        prev_date, prev_status = existing_map[key]
        if prev_status in ("Declined", "Closed-Lost", "Bounced", "Wrong-Number"):
            dead_skips += 1
            continue
        if prev_date > THIRTY:
            recent_dupes += 1
            continue
        reposts += 1
    phone = o.get("_phone", "")
    email = o.get("_email", "")
    if phone and email:
        act = "Both"
    elif phone:
        act = "Call"
    elif email:
        act = "Pitched"
    else:
        act = "NeedsResearch"
    rows.append([
        today, o["_company"], "", phone, email, o["_city"], o["_title"],
        ", ".join(o["_matched"]), ", ".join(o["_matched"]),
        f"Indeed - {o.get('_q', '')}", o["_scraper"],
        (o.get("postingDateParsed") or "")[:10], act, "Pending", today, "",
    ])
if rows:
    pipeline.append_rows(rows, value_input_option="RAW")
L(f"Dedup: {len(rows)} new ({reposts} reposts), {recent_dupes} recent, {dead_skips} dead")

# Auto-pitch — but never send same email twice in one run
pitched = 0
retries = 0
emails_sent = set()  # per-run dedup
REPLY_TO = "Hr3@abctrainings.in, hr5@abctrainings.in"
for r in rows:
    if time.time() - run_start > 600:
        L("Pitch time-budget exhausted")
        break
    email = r[4]
    act = r[12]
    if not email or act not in ("Pitched", "Both"):
        continue
    if not val_email(email, r[1]):
        continue
    if email.lower() in emails_sent:
        continue  # already pitched this email today
    emails_sent.add(email.lower())
    html = (
        f"<p>Dear HR Team,</p>"
        f"<p>I came across your opening for <strong>{r[6]}</strong> at {r[1]} in {r[5]}, requiring {r[7]}. "
        f"I'm <strong>Sia</strong>, HR-Placements at <strong>ABC Trainings</strong>, a leading <strong>technical training institute</strong> in Maharashtra.</p>"
        f"<p>We have <strong>30+ trained fresher candidates</strong> ready to interview, hands-on with <strong>{r[7]}</strong>, 0-1yr exp.</p>"
        f"<p>May I send a shortlist of 3-5 by tomorrow? Or 10-min call: <a href='tel:+917620137960'>+91 76201 37960</a>.</p>"
        f"<p>Warm regards,<br><strong>Sia</strong> &middot; HR-Placements &middot; ABC Trainings, Pune<br>"
        f"<a href='mailto:Hr3@abctrainings.in'>Hr3@abctrainings.in</a> &middot; +91 76201 37960<br>"
        f"<a href='https://abctrainings.in'>abctrainings.in</a></p>"
        f"<p style='font-size:11px;color:#888;'>6 centres &middot; 50,000+ students placed &middot; Reply STOP to remove.</p>"
    )
    payload = {
        "to": email,
        "subject": f"Trained candidates ready for {r[6]} \u2014 ABC Trainings",
        "html": html,
        "reply_to": REPLY_TO,
        "from_name": "Sia, HR - Placements",
    }
    try:
        requests.post(HR5_WEBHOOK, json=payload, timeout=20, allow_redirects=True)
        pitched += 1
        # Update Status to Pitched-<date> so we don't re-pitch tomorrow
        # Find the sheet row index for this email and update
        for idx, sheet_r in enumerate(rows, start=2):
            if sheet_r[4] == email:
                try:
                    pipeline.update_cell(idx + len(existing) - len(rows), 14, f"Pitched-{today}")
                    pipeline.update_cell(idx + len(existing) - len(rows), 15, today)
                except Exception:
                    pass
                break
    except Exception:
        retries += 1
    time.sleep(2)
    if pitched >= 30:
        break
L(f"Pitched={pitched} retries={retries}")

# Compute metrics
zero_yield = [q for q, n in query_yield.items() if n == 0]
best_q = max(query_match, key=query_match.get) if query_match else ""
cc = {}
for r in rows:
    cc[r[5]] = cc.get(r[5], 0) + 1
cities_str = ", ".join(f"{k}={v}" for k, v in cc.items()) if cc else "none"
duration = int(time.time() - run_start)
status = "Success" if pitched > 0 else ("NoLeads" if len(rows) == 0 else "Partial")

metrics = {
    "run_date": datetime.now().strftime("%Y-%m-%d %H:%M IST"),
    "status": status,
    "raw_scraped": len(openings),
    "filtered": len(filtered),
    "new_pipeline": len(rows),
    "recent_dupes": recent_dupes,
    "reposts": reposts,
    "dead_skips": dead_skips,
    "pitched": pitched,
    "hot_replies": len(hot),
    "duration_s": duration,
    "best_scraper": "misceres/indeed-scraper",
    "best_query": best_q,
    "zero_yield_queries": ", ".join(zero_yield) if zero_yield else "none",
    "cities": cities_str,
    "errors": "",
    "log_tail": "\n".join(log[-80:]),
}
with open("/tmp/sia_metrics.json", "w") as f:
    json.dump(metrics, f, indent=2)
L("Metrics written to /tmp/sia_metrics.json")

# Write run log to Google Sheet "Run_Log" tab (bulletproof — same auth, no agent involvement)
try:
    log_ws = sh.worksheet("Run_Log")
    log_row = [
        metrics["run_date"], metrics["status"],
        metrics["raw_scraped"], metrics["filtered"], metrics["new_pipeline"],
        metrics["recent_dupes"], metrics["reposts"], metrics["dead_skips"],
        metrics["pitched"], metrics["hot_replies"], metrics["duration_s"],
        metrics["best_scraper"], metrics["best_query"], metrics["zero_yield_queries"],
        metrics["cities"], metrics["errors"],
        f"Auto: status={metrics['status']}, dup_rate={metrics['recent_dupes']}/{metrics['filtered'] or 1}",
    ]
    log_ws.append_row(log_row, value_input_option="RAW")
    L("Run log appended to Google Sheet Run_Log tab")
except Exception as e:
    L(f"Run_Log sheet write err: {e}")

# Daily Report email
gmail = build("gmail", "v1", credentials=creds)
hot_html = (
    "<p>\U0001F525 <b>HOT LEADS:</b> none today.</p>"
    if not hot
    else "<p>\U0001F525 <b>HOT LEADS (" + str(len(hot)) + ")</b></p><ul>"
    + "".join(f"<li><b>{h.get('from_email','?')}</b> \u2014 {h.get('subject','')[:80]}</li>" for h in hot)
    + "</ul>"
)
peer_html = ""
if PEER_INSIGHTS:
    bullets = "<br>".join("\u2022 " + p for p in PEER_INSIGHTS[:3])
    peer_html = "<p>\U0001F91D <b>PEER INSIGHTS APPLIED</b><br>" + bullets + "</p>"
NOTION_DB_URL = "https://www.notion.so/1f1441a047bb4e4692a5f521a96e171d"
lessons_text = (LESSONS or "(first run \u2014 building memory)")[:600]
log_text = chr(10).join(log)
body = (
    "<p>Hi Sia, Avinash,</p>"
    "<p><i>Saarthi here. Today's update:</i></p>"
    + hot_html + peer_html
    + f"<p>\U0001F4CA <b>NUMBERS</b><br>Raw={len(openings)} | Filtered={len(filtered)} | <b>New={len(rows)}</b> ({reposts} reposts) | Recent dupes={recent_dupes} | Dead skips={dead_skips} | Pitched={pitched}</p>"
    + f"<p>\u23F1\uFE0F Run time: {duration}s</p>"
    + f"<p>\U0001F3AF <b>CITIES</b>: {cities_str}</p>"
    + f"<p>\U0001F9E0 <b>LESSONS FROM PAST 7 RUNS</b><br><span style='font-size:12px;color:#555;'>{lessons_text}</span></p>"
    + f"<p>\U0001F4C2 <a href='https://docs.google.com/spreadsheets/d/{SHEET_ID}/edit'>Open Sheet</a> \u00B7 <a href='{NOTION_DB_URL}'>Saarthi Run Log</a></p>"
    + "<p>\u2014 <b>Saarthi</b><br>Sia's AI Assistant for HR-Placements \u00B7 ABC Trainings</p>"
    + f"<hr><pre style='font-size:10px;color:#888;'>{log_text}</pre>"
)
ALERT_EMAILS = "avinashchate.abc@gmail.com,Hr3@abctrainings.in"
msg = MIMEMultipart()
msg["To"] = ALERT_EMAILS
msg["Subject"] = f"[Saarthi] HR-Placements Daily Report {today} \u2014 {len(hot)} HOT, {len(rows)} new ({reposts}\u21BB), {pitched} pitched"
msg.attach(MIMEText(body, "html"))
raw = base64.urlsafe_b64encode(msg.as_bytes()).decode()
try:
    gmail.users().messages().send(userId="me", body={"raw": raw}).execute()
    L("Daily Report sent")
except Exception as e:
    L(f"Daily Report send err: {e}")

print("\nDONE")
print(json.dumps({k: metrics[k] for k in [
    "status", "raw_scraped", "filtered", "new_pipeline",
    "recent_dupes", "reposts", "dead_skips", "pitched", "hot_replies", "duration_s",
]}))
