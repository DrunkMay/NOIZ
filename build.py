#!/usr/bin/env python3
"""
驗證新聞網站產生器（僅使用 Python 標準函式庫）。

流程：抓取白名單 RSS -> 清理標題 -> 跨媒體分組 -> 標示驗證等級
      -> 產生 dist/index.html 與 dist/data.json

版權原則：只保存／顯示 RSS 提供的標題、短摘要、來源、時間與原文連結，
不抓取、不重製新聞全文。
"""
import html
import json
import re
import sys
import urllib.request
import xml.etree.ElementTree as ET
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parent
DIST = ROOT / "dist"
TAIPEI = timezone(timedelta(hours=8))
MAX_AGE_HOURS = 72
PER_FEED_LIMIT = 25

# family 用來判斷「獨立來源」：BBC 中文與 BBC 英文視為同一媒體家族。
# authoritative=True 的單一來源會標示為「單一權威來源」。
FEEDS = [
    # 中央社 CNA（官方 RSS 服務頁列出的 feedburner 分類）
    {"outlet": "中央社", "family": "CNA", "authoritative": True, "category": "政治", "region": "台灣", "url": "https://feeds.feedburner.com/rsscna/politics"},
    {"outlet": "中央社", "family": "CNA", "authoritative": True, "category": "國際", "region": "國際", "url": "https://feeds.feedburner.com/rsscna/intworld"},
    {"outlet": "中央社", "family": "CNA", "authoritative": True, "category": "兩岸", "region": "兩岸", "url": "https://feeds.feedburner.com/rsscna/mainland"},
    {"outlet": "中央社", "family": "CNA", "authoritative": True, "category": "經濟", "region": "台灣", "url": "https://feeds.feedburner.com/rsscna/finance"},
    {"outlet": "中央社", "family": "CNA", "authoritative": True, "category": "科技", "region": "台灣", "url": "https://feeds.feedburner.com/rsscna/technology"},
    {"outlet": "中央社", "family": "CNA", "authoritative": True, "category": "健康", "region": "台灣", "url": "https://feeds.feedburner.com/rsscna/lifehealth"},
    {"outlet": "中央社", "family": "CNA", "authoritative": True, "category": "社會", "region": "台灣", "url": "https://feeds.feedburner.com/rsscna/social"},
    {"outlet": "中央社", "family": "CNA", "authoritative": True, "category": "台灣", "region": "台灣", "url": "https://feeds.feedburner.com/rsscna/local"},
    {"outlet": "中央社", "family": "CNA", "authoritative": True, "category": "文化", "region": "台灣", "url": "https://feeds.feedburner.com/rsscna/culture"},
    {"outlet": "中央社", "family": "CNA", "authoritative": True, "category": "體育", "region": "台灣", "url": "https://feeds.feedburner.com/rsscna/sport"},
    # 自由時報
    {"outlet": "自由時報", "family": "LTN", "authoritative": False, "category": "政治", "region": "台灣", "url": "https://news.ltn.com.tw/rss/politics.xml"},
    {"outlet": "自由時報", "family": "LTN", "authoritative": False, "category": "國際", "region": "國際", "url": "https://news.ltn.com.tw/rss/world.xml"},
    {"outlet": "自由時報", "family": "LTN", "authoritative": False, "category": "社會", "region": "台灣", "url": "https://news.ltn.com.tw/rss/society.xml"},
    {"outlet": "自由時報", "family": "LTN", "authoritative": False, "category": "經濟", "region": "台灣", "url": "https://news.ltn.com.tw/rss/business.xml"},
    {"outlet": "自由時報", "family": "LTN", "authoritative": False, "category": "體育", "region": "台灣", "url": "https://news.ltn.com.tw/rss/sports.xml"},
    {"outlet": "自由時報", "family": "LTN", "authoritative": False, "category": "台灣", "region": "台灣", "url": "https://news.ltn.com.tw/rss/local.xml"},
    # BBC / DW / 央廣
    {"outlet": "BBC中文", "family": "BBC", "authoritative": True, "category": "國際", "region": "國際", "url": "https://feeds.bbci.co.uk/zhongwen/trad/rss.xml"},
    {"outlet": "BBC", "family": "BBC", "authoritative": True, "category": "國際", "region": "國際", "url": "https://feeds.bbci.co.uk/news/world/rss.xml"},
    {"outlet": "DW中文", "family": "DW", "authoritative": False, "category": "國際", "region": "國際", "url": "https://rss.dw.com/xml/rss-chi-all"},
    {"outlet": "央廣 Rti", "family": "RTI", "authoritative": False, "category": "台灣", "region": "台灣", "url": "https://www.rti.org.tw/rss"},
]

CATEGORIES = ["全部", "台灣", "國際", "兩岸", "政治", "經濟", "社會", "科技", "健康", "天氣災害", "體育", "文化"]

# 關鍵字覆寫分類（先比對天氣災害，再比對其他）
KEYWORD_CATEGORIES = [
    ("天氣災害", ["颱風", "地震", "豪雨", "大雨特報", "洪水", "淹水", "土石流", "寒流", "熱浪", "野火", "海嘯", "氣象署", "中央氣象"]),
    ("健康", ["疫情", "病毒", "疫苗", "流感", "登革熱", "醫院", "衛福部", "疾管署", "癌症", "食安"]),
    ("科技", ["半導體", "晶片", "人工智慧", "AI", "台積電", "輝達", "NVIDIA", "資安", "太空", "衛星"]),
    ("經濟", ["台股", "股市", "匯率", "央行", "通膨", "GDP", "關稅", "貿易", "出口", "房價"]),
    ("兩岸", ["中國", "北京", "解放軍", "台海", "陸委會", "國台辦", "香港"]),
]

# 標題中常見的煽動／主觀標記：移除標記本身，不改寫事實內容。
SENSATIONAL = [
    "驚爆", "重磅", "獨家", "快訊", "震撼", "驚人", "恐怖", "必看", "怒轟", "狠批",
    "痛批", "慘了", "完了", "嚇壞", "崩潰", "傻眼", "超狂", "最強", "史上最",
    "breaking", "BREAKING",
]
IMPORTANT_KEYWORDS = [
    "地震", "颱風", "爆炸", "火災", "死亡", "罹難", "戰爭", "空襲", "飛彈",
    "總統", "行政院", "立法院", "選舉", "罷免", "央行", "關稅", "停電", "停水",
    "疫情", "墜機", "沉船", "槍擊", "恐攻", "戒嚴", "停班停課",
]

NS = {
    "dc": "http://purl.org/dc/elements/1.1/",
    "rdf": "http://www.w3.org/1999/02/22-rdf-syntax-ns#",
    "rss1": "http://purl.org/rss/1.0/",
}


def clean_text(raw):
    if not raw:
        return ""
    text = re.sub(r"<[^>]+>", " ", raw)
    text = html.unescape(text)
    return re.sub(r"\s+", " ", text).strip()


def clean_headline(raw):
    title = clean_text(raw)
    # 移除開頭的【快訊】、[獨家]、影／圖輯 等欄目標記
    title = re.sub(r"^\s*[\[【][^\]】]{1,12}[\]】]\s*", "", title)
    title = re.sub(r"^\s*(影音|影|圖輯|圖|直播)\s*[／/：:]\s*", "", title)
    for word in SENSATIONAL:
        title = title.replace(word, "")
    title = title.replace("！", "").replace("!", "").replace("？", "").replace("?", "")
    title = re.sub(r"\s+", " ", title).strip(" ：:，,、-—")
    return title or clean_text(raw)


def parse_date(value):
    if not value:
        return None
    value = value.strip()
    try:
        dt = parsedate_to_datetime(value)
    except (TypeError, ValueError):
        dt = None
    if dt is None:
        try:
            dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def local_name(tag):
    return tag.rsplit("}", 1)[-1]


def child_text(item, names):
    for child in item:
        if local_name(child.tag) in names and child.text:
            return child.text.strip()
    return ""


def fetch_feed(feed):
    req = urllib.request.Request(
        feed["url"],
        headers={"User-Agent": "verified-news-site/1.0 (RSS reader; +https://github.com)"},
    )
    with urllib.request.urlopen(req, timeout=20) as resp:
        data = resp.read()
    root = ET.fromstring(data)
    items = [el for el in root.iter() if local_name(el.tag) == "item"]
    articles = []
    for item in items[:PER_FEED_LIMIT]:
        title = clean_headline(child_text(item, {"title"}))
        link = child_text(item, {"link"})
        if not title or not link.startswith("http"):
            continue
        published = parse_date(
            child_text(item, {"pubDate", "date", "published", "updated"})
        )
        excerpt = clean_text(child_text(item, {"description", "summary"}))
        if len(excerpt) > 140:
            excerpt = excerpt[:140].rstrip() + "…"
        category, region = classify(title, excerpt, feed)
        articles.append({
            "title": title,
            "link": link,
            "outlet": feed["outlet"],
            "family": feed["family"],
            "authoritative": feed["authoritative"],
            "category": category,
            "region": region,
            "excerpt": excerpt,
            "published": published.isoformat() if published else None,
        })
    return articles


def classify(title, excerpt, feed):
    text = title + " " + excerpt
    for category, keywords in KEYWORD_CATEGORIES:
        if category == "兩岸" and feed["region"] == "國際":
            continue
        if any(k in text for k in keywords):
            region = feed["region"]
            if category == "兩岸":
                region = "兩岸"
            return category, region
    return feed["category"], feed["region"]


def tokens(title):
    """中文雙字組 + 英文詞 + 數字，用於跨媒體標題相似度。"""
    text = re.sub(r"[^\w\u4e00-\u9fff]", "", title.lower())
    grams = set()
    chinese = re.findall(r"[\u4e00-\u9fff]+", text)
    for run in chinese:
        for i in range(len(run) - 1):
            grams.add(run[i:i + 2])
    grams.update(re.findall(r"[a-z]{3,}", text))
    grams.update(re.findall(r"\d+(?:\.\d+)?", title))
    return grams


def similarity(a, b):
    if not a or not b:
        return 0.0
    shared = len(a & b)
    if shared < 3:
        return 0.0
    return shared / min(len(a), len(b))  # overlap coefficient


def group_stories(articles):
    """貪婪分組：新文章與既有事件比對，相似且時間接近者歸為同一事件。"""
    articles = sorted(
        articles,
        key=lambda a: a["published"] or "",
        reverse=True,
    )
    stories = []
    for art in articles:
        art_tokens = tokens(art["title"])
        art_time = parse_date(art["published"]) if art["published"] else None
        best, best_score = None, 0.0
        for story in stories:
            if art_time and story["_latest"]:
                if abs((art_time - story["_latest"]).total_seconds()) > 36 * 3600:
                    continue
            # 長數字（期數、編號）不同者視為不同事件，避免誤併
            art_nums = set(re.findall(r"\d{5,}", art["title"]))
            story_nums = set().union(*[set(re.findall(r"\d{5,}", a["title"])) for a in story["articles"]]) if story["articles"] else set()
            if art_nums and story_nums and not (art_nums & story_nums):
                continue
            score = max(similarity(art_tokens, t) for t in story["_tokens"])
            # 同一媒體的後續報導需要更高相似度才併入，避免把不同新聞黏在一起
            same_family = art["family"] in story["_families"]
            threshold = 0.62 if same_family else 0.42
            if score >= threshold and score > best_score:
                best, best_score = story, score
        if best is None:
            best = {
                "articles": [],
                "_tokens": [],
                "_families": set(),
                "_latest": art_time,
            }
            stories.append(best)
        best["articles"].append(art)
        best["_tokens"].append(art_tokens)
        best["_families"].add(art["family"])
        if art_time and (best["_latest"] is None or art_time > best["_latest"]):
            best["_latest"] = art_time
    return [finalize_story(s) for s in stories]


def finalize_story(story):
    arts = sorted(story["articles"], key=lambda a: a["published"] or "")
    families = {a["family"] for a in arts}
    outlets = []
    for a in arts:
        if a["outlet"] not in outlets:
            outlets.append(a["outlet"])
    distinct_titles = {a["title"] for a in arts}
    if len(families) >= 2 and len(distinct_titles) >= 2:
        level = "多來源確認"
    elif len(families) >= 2:
        # 多家媒體標題完全相同，通常是轉載同一通訊稿，不算獨立交叉確認
        level = "多家刊載"
    elif any(a["authoritative"] for a in arts):
        level = "單一權威來源"
    else:
        level = "待交叉確認"
    # 代表標題：優先用權威來源中最早的一則，其次最早的一則
    lead = next((a for a in arts if a["authoritative"]), arts[0])
    latest = arts[-1]["published"]
    importance = sum(
        1 for a in arts for k in IMPORTANT_KEYWORDS if k in a["title"]
    ) + len(families) * 2
    return {
        "title": lead["title"],
        "category": lead["category"],
        "region": lead["region"],
        "level": level,
        "outlets": outlets,
        "family_count": len(families),
        "latest": latest,
        "first_seen": arts[0]["published"],
        "importance": importance,
        "timeline": [
            {
                "time": a["published"],
                "outlet": a["outlet"],
                "title": a["title"],
                "excerpt": a["excerpt"],
                "link": a["link"],
            }
            for a in arts
        ],
    }


def main():
    now = datetime.now(timezone.utc)
    cutoff = now - timedelta(hours=MAX_AGE_HOURS)
    all_articles, seen_links, feed_report = [], set(), []
    for feed in FEEDS:
        try:
            arts = fetch_feed(feed)
            kept = 0
            for a in arts:
                published = parse_date(a["published"]) if a["published"] else None
                if published and published < cutoff:
                    continue
                if a["link"] in seen_links:
                    continue
                seen_links.add(a["link"])
                all_articles.append(a)
                kept += 1
            feed_report.append({"outlet": feed["outlet"], "url": feed["url"], "ok": True, "articles": kept})
            print(f"OK   {feed['outlet']:8s} {feed['category']:6s} {kept:3d} 則  {feed['url']}")
        except Exception as exc:  # 單一來源失敗不中斷整體更新
            feed_report.append({"outlet": feed["outlet"], "url": feed["url"], "ok": False, "error": str(exc)})
            print(f"FAIL {feed['outlet']:8s} {feed['url']}  {exc}", file=sys.stderr)

    if not all_articles:
        print("所有來源都抓取失敗，不產生網站。", file=sys.stderr)
        return 1

    stories = group_stories(all_articles)
    stories.sort(key=lambda s: s["latest"] or "", reverse=True)

    breaking_cutoff = now - timedelta(hours=6)
    breaking = [
        s for s in stories
        if s["level"] == "多來源確認"
        and s["latest"] and parse_date(s["latest"]) >= breaking_cutoff
        and (s["family_count"] >= 3 or s["importance"] >= 6)
    ][:8]

    payload = {
        "generated_at": now.astimezone(TAIPEI).isoformat(),
        "article_count": len(all_articles),
        "story_count": len(stories),
        "categories": CATEGORIES,
        "breaking": breaking,
        "stories": stories,
        "feeds": feed_report,
    }
    DIST.mkdir(exist_ok=True)
    (DIST / "data.json").write_text(
        json.dumps(payload, ensure_ascii=False, indent=1), encoding="utf-8"
    )
    (DIST / "index.html").write_text(render_html(payload), encoding="utf-8")
    (DIST / ".nojekyll").write_text("", encoding="utf-8")
    multi = sum(1 for s in stories if s["level"] == "多來源確認")
    print(f"\n共 {len(all_articles)} 則報導 -> {len(stories)} 則事件"
          f"（多來源確認 {multi} 則、快報 {len(breaking)} 則）")
    print(f"網站已產生：{DIST / 'index.html'}")
    return 0


def render_html(payload):
    data_json = json.dumps(payload, ensure_ascii=False).replace("</", "<\\/")
    generated = payload["generated_at"][:16].replace("T", " ")
    return TEMPLATE.replace("__DATA_JSON__", data_json).replace("__GENERATED__", generated)


TEMPLATE = r"""<!DOCTYPE html>
<html lang="zh-Hant-TW">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>NOIZ｜沒有噪音，只有事實</title>
<meta name="description" content="台灣與國際新聞：多來源交叉確認、據實描述、不帶主觀色彩的標題、重要新聞快報與時間線。">
<style>
:root{--bg:#f7f7f5;--card:#fff;--text:#1a1a1a;--muted:#666;--line:#e3e3de;--accent:#b3261e;--ok:#137333;--warn:#b06000;--pending:#777}
@media(prefers-color-scheme:dark){:root{--bg:#141414;--card:#1e1e1e;--text:#eee;--muted:#aaa;--line:#333;--accent:#ff8a80;--ok:#81c995;--warn:#fdd663;--pending:#999}}
*{box-sizing:border-box}body{margin:0;font-family:-apple-system,"PingFang TC","Microsoft JhengHei",sans-serif;background:var(--bg);color:var(--text);line-height:1.55}
header{padding:20px 16px 8px;max-width:860px;margin:auto}
h1{margin:0;font-size:1.6rem}h2{font-size:1.15rem;margin:28px 0 10px}
.sub{color:var(--muted);font-size:.9rem;margin-top:4px}
nav{position:sticky;top:0;background:var(--bg);padding:10px 16px;border-bottom:1px solid var(--line);z-index:5;overflow-x:auto;white-space:nowrap}
nav button{border:1px solid var(--line);background:var(--card);color:var(--text);border-radius:999px;padding:6px 14px;margin-right:6px;cursor:pointer;font-size:.95rem}
nav button.active{background:var(--text);color:var(--bg)}
main{max-width:860px;margin:auto;padding:0 16px 48px}
.card{background:var(--card);border:1px solid var(--line);border-radius:12px;padding:14px 16px;margin:10px 0}
.breaking{border-left:4px solid var(--accent)}
.badge{display:inline-block;font-size:.78rem;border-radius:6px;padding:1px 8px;margin-right:6px;vertical-align:1px}
.b-multi{background:var(--ok);color:#fff}.b-auth{background:var(--warn);color:#fff}.b-pend{background:var(--pending);color:#fff}
.meta{color:var(--muted);font-size:.85rem;margin-top:4px}
.title{font-size:1.08rem;font-weight:600;margin:2px 0}
.excerpt{color:var(--muted);font-size:.93rem;margin-top:6px}
details{margin-top:8px}summary{cursor:pointer;color:var(--muted);font-size:.9rem}
.timeline{border-left:2px solid var(--line);margin:10px 0 4px 6px;padding-left:16px}
.timeline div{margin:10px 0;position:relative}
.timeline div::before{content:"";position:absolute;left:-21px;top:7px;width:8px;height:8px;border-radius:50%;background:var(--muted)}
a{color:inherit}
footer{max-width:860px;margin:auto;padding:16px;color:var(--muted);font-size:.85rem;border-top:1px solid var(--line)}
.search{width:100%;padding:10px 14px;border:1px solid var(--line);border-radius:10px;background:var(--card);color:var(--text);font-size:1rem;margin-top:12px}
</style>
</head>
<body>
<header>
<h1>NOIZ</h1>
<div class="sub">沒有噪音，只有事實。只放經過交叉確認的新聞，標題據實描述、不帶主觀色彩；每則附來源與原文連結。</div>
<div class="sub">最後更新：__GENERATED__（台北時間）・每 30 分鐘自動更新</div>
<input class="search" id="q" type="search" placeholder="搜尋新聞關鍵字">
</header>
<nav id="tabs"></nav>
<main>
<section id="breaking-wrap"><h2>重要新聞快報</h2><div id="breaking"></div></section>
<h2 id="list-title">最新新聞</h2>
<div id="list"></div>
<details id="pending-wrap"><summary>待交叉確認（單一來源，尚未有其他媒體報導同一事件）</summary><div id="pending"></div></details>
</main>
<footer>
<p>驗證方式：同一事件被兩個以上獨立媒體以不同報導刊出，標示為「多來源確認」；多家媒體標題完全相同（通常轉載同一通訊稿）標示為「多家刊載」，不算獨立交叉確認；僅中央社或 BBC 報導者標示為「單一權威來源」；其他單一來源收在「待交叉確認」，不混入主列表。快報只放 6 小時內、多來源確認的重要新聞。</p>
<p>本站僅顯示 RSS 提供的標題、短摘要與原文連結，內容版權屬各原始媒體所有，完整報導請點連結至原文閱讀。</p>
</footer>
<script>
const DATA = __DATA_JSON__;
const $ = id => document.getElementById(id);
let category = "全部";
function fmt(iso){ if(!iso) return ""; const d=new Date(iso);
  return d.toLocaleString("zh-TW",{timeZone:"Asia/Taipei",month:"numeric",day:"numeric",hour:"2-digit",minute:"2-digit",hour12:false}); }
function badge(level){ const cls = level==="多來源確認"?"b-multi":level==="待交叉確認"?"b-pend":"b-auth";
  return `<span class="badge ${cls}">${level}</span>`; }
function esc(s){ return (s||"").replace(/[&<>"']/g,c=>({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c])); }
function card(s, breaking){
  const lead = s.timeline[s.timeline.length-1];
  const tl = s.timeline.map(t=>`<div><div class="meta">${fmt(t.time)}・${esc(t.outlet)}</div>
    <a href="${esc(t.link)}" target="_blank" rel="noopener">${esc(t.title)}</a>
    ${t.excerpt?`<div class="excerpt">${esc(t.excerpt)}</div>`:""}</div>`).join("");
  return `<article class="card${breaking?" breaking":""}">
    <div>${badge(s.level)}<span class="meta">${esc(s.region)}・${esc(s.category)}・${fmt(s.latest)}</span></div>
    <div class="title">${esc(s.title)}</div>
    <div class="meta">來源：${s.outlets.map(esc).join("、")}</div>
    ${lead.excerpt?`<div class="excerpt">${esc(lead.excerpt)}</div>`:""}
    <details><summary>時間線（${s.timeline.length} 則報導）</summary><div class="timeline">${tl}</div></details>
  </article>`;
}
function render(){
  const q = $("q").value.trim();
  const match = s => (category==="全部"||s.category===category||s.region===category)
    && (!q || s.title.includes(q) || s.timeline.some(t=>t.title.includes(q)||t.excerpt.includes(q)));
  const main = DATA.stories.filter(s=>s.level!=="待交叉確認" && match(s));
  const pending = DATA.stories.filter(s=>s.level==="待交叉確認" && match(s));
  $("list").innerHTML = main.length ? main.map(s=>card(s,false)).join("") : "<p class='meta'>這個分類目前沒有符合條件的新聞。</p>";
  $("pending").innerHTML = pending.length ? pending.map(s=>card(s,false)).join("") : "<p class='meta'>目前沒有待交叉確認的新聞。</p>";
  const br = DATA.breaking.filter(match);
  $("breaking-wrap").style.display = br.length && category==="全部" && !q ? "" : "none";
  $("breaking").innerHTML = br.map(s=>card(s,true)).join("");
}
$("tabs").innerHTML = DATA.categories.map(c=>
  `<button data-c="${c}" class="${c===category?"active":""}">${c}</button>`).join("");
$("tabs").addEventListener("click",e=>{ const b=e.target.closest("button"); if(!b) return;
  category=b.dataset.c;
  document.querySelectorAll("#tabs button").forEach(x=>x.classList.toggle("active",x.dataset.c===category));
  render(); });
$("q").addEventListener("input",render);
render();
</script>
</body>
</html>
"""


if __name__ == "__main__":
    sys.exit(main())
