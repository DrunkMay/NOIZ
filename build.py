#!/usr/bin/env python3
"""
NOIZ 驗證新聞網站產生器。

流程：抓取白名單 RSS -> 簡體／英文翻譯為繁體中文 -> 清理標題
      -> 跨媒體分組 -> 標示驗證等級 -> 為主列表新聞整理「完整事實摘要」
      -> 產生 dist/index.html 與 dist/data.json

翻譯套件（OpenCC、ctranslate2/sentencepiece、deep-translator）與正文萃取
套件（trafilatura）皆為選用：未安裝或服務失敗時自動退回 RSS 摘要，
不中斷更新。
版權原則：不重製新聞全文。詳情頁的事實摘要是從原文抽取少量關鍵事實句、
壓縮並標示出處，總長度設有上限，不呈現連續長段原文；完整報導仍導向
原文連結。圖片直接引用來源 feed 提供的網址。
"""
import hashlib
import html
import json
import re
import struct
import sys
import time
import zlib
import urllib.request
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from html.parser import HTMLParser
from pathlib import Path

ROOT = Path(__file__).resolve().parent
DIST = ROOT / "dist"
TAIPEI = timezone(timedelta(hours=8))
MAX_AGE_HOURS = 72
PER_FEED_LIMIT = 25
EXCERPT_MAX_CHARS = 600
# 「完整事實摘要」：只處理主列表（非待交叉確認）最近的新聞，
# 並設總量、併發與時間上限，避免對來源網站造成負擔或拖慢排程。
FACT_STORY_LIMIT = 120
FACT_FETCH_CONCURRENCY = 10
FACT_FETCH_TIMEOUT = 8
FACT_FETCH_DEADLINE_SECONDS = 150
FACT_SUMMARY_MAX_CHARS = 600
FACT_SUMMARY_MAX_BULLETS = 5
FACT_CACHE_DIR = Path.home() / ".cache" / "noiz-articles-v5"

# family 用來判斷「獨立來源」。
# lang: zh-Hant 繁體（直接顯示）/ zh-Hans 簡體（OpenCC 轉繁體）/
#       en 英文（機器翻譯為繁體中文，失敗時顯示原文並標示）。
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
    # BBC 中文（繁體）/ BBC 英文（翻譯）/ DW 中文（簡體，轉繁體）/ 央廣 / 公視
    {"outlet": "BBC中文", "family": "BBC", "authoritative": True, "category": "國際", "region": "國際", "url": "https://feeds.bbci.co.uk/zhongwen/trad/rss.xml"},
    {"outlet": "BBC", "family": "BBC", "authoritative": True, "category": "國際", "region": "國際", "lang": "en", "url": "https://feeds.bbci.co.uk/news/world/rss.xml"},
    {"outlet": "DW中文", "family": "DW", "authoritative": False, "category": "國際", "region": "國際", "lang": "zh-Hans", "url": "https://rss.dw.com/xml/rss-chi-all"},
    {"outlet": "央廣 Rti", "family": "RTI", "authoritative": False, "category": "台灣", "region": "台灣", "url": "https://www.rti.org.tw/rss"},
    {"outlet": "公視新聞", "family": "PTS", "authoritative": False, "category": "台灣", "region": "台灣", "url": "https://news.pts.org.tw/xml/newsfeed.xml"},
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


# ---------- 翻譯（皆為選用，失敗退回原文） ----------
_opencc = None
_opencc_tried = False


def to_traditional(text):
    """簡體 -> 繁體（台灣用語）。OpenCC 不可用時回傳原文。"""
    global _opencc, _opencc_tried
    if not text:
        return text
    if not _opencc_tried:
        _opencc_tried = True
        try:
            from opencc import OpenCC
            _opencc = OpenCC("s2twp")
        except Exception as exc:
            print(f"OpenCC 不可用，簡體內容將以原文顯示：{exc}", file=sys.stderr)
    if _opencc is None:
        return text
    try:
        return _opencc.convert(text)
    except Exception:
        return text


_argos_ready = None  # None 未嘗試 / (translator, sentencepiece) / False 不可用
ARGOS_MODEL_URL = "https://argos-net.com/v1/translate-en_zh-1_9.argosmodel"


def _load_argos():
    """載入 Argos 英->中離線模型（首次使用下載約 70MB，之後用快取）。
    只需要 ctranslate2 + sentencepiece 兩個輕量套件，不需完整 argostranslate。"""
    global _argos_ready
    if _argos_ready is not None:
        return _argos_ready or None
    try:
        import zipfile
        import ctranslate2
        import sentencepiece as spm
        cache = Path.home() / ".cache" / "noiz-argos"
        root = cache / "pkg" / "translate-en_zh-1_9"
        if not (root / "model" / "model.bin").exists():
            cache.mkdir(parents=True, exist_ok=True)
            req = urllib.request.Request(
                ARGOS_MODEL_URL, headers={"User-Agent": "NOIZ/1.0"}
            )
            with urllib.request.urlopen(req, timeout=180) as resp:
                data = resp.read()
            zip_path = cache / "model.zip"
            zip_path.write_bytes(data)
            with zipfile.ZipFile(zip_path) as zf:
                zf.extractall(cache / "pkg")
        sp = spm.SentencePieceProcessor(
            model_file=str(root / "sentencepiece.model")
        )
        translator = ctranslate2.Translator(str(root / "model"), device="cpu")
        _argos_ready = (translator, sp)
    except Exception as exc:
        _argos_ready = False
        print(f"Argos 離線翻譯不可用，改試線上翻譯：{exc}", file=sys.stderr)
        return None
    return _argos_ready


def _argos_translate(texts):
    loaded = _load_argos()
    if not loaded:
        return None
    translator, sp = loaded
    try:
        batch = [sp.encode(t, out_type=str) if t else [] for t in texts]
        results = translator.translate_batch(batch, beam_size=4)
        out = []
        for text, result in zip(texts, results):
            if not text:
                out.append(text)
                continue
            decoded = sp.decode(result.hypotheses[0])
            out.append(decoded.replace("▁", "").strip())
        return out
    except Exception as exc:
        print(f"Argos 翻譯失敗，改試線上翻譯：{exc}", file=sys.stderr)
        return None

def _google_translate(texts):
    """deep-translator GoogleTranslator；合併成少數請求以降低限流機率。"""
    try:
        from deep_translator import GoogleTranslator
    except Exception:
        return None
    sep = "\n@@@\n"
    out, chunk, chunk_len = [], [], 0

    def flush(chunk):
        if not chunk:
            return []
        joined = sep.join(chunk)
        for attempt in range(2):
            try:
                result = GoogleTranslator(
                    source="en", target="zh-TW"
                ).translate(joined)
                parts = [p.strip() for p in result.split("@@@")]
                if len(parts) == len(chunk):
                    return parts
                break
            except Exception as exc:
                print(f"Google 翻譯失敗（第 {attempt + 1} 次）：{exc}",
                      file=sys.stderr)
                time.sleep(2 * (attempt + 1))
        return [None] * len(chunk)

    for text in texts:
        if chunk and chunk_len + len(text) > 3500:
            out.extend(flush(chunk))
            chunk, chunk_len = [], 0
        chunk.append(text)
        chunk_len += len(text) + len(sep)
    out.extend(flush(chunk))
    return out


def translate_english(texts):
    """英文 -> 繁體中文。回傳與輸入等長的清單，失敗項目為 None。"""
    if not texts:
        return []
    # 先試 Google（品質較好，一次合併請求）；被限流時改用 Argos 離線模型。
    result = _google_translate(texts)
    if result is None or all(t is None for t in result):
        result = _argos_translate(texts)
    if result is None:
        return [None] * len(texts)
    # Argos 輸出多為簡體，再用 OpenCC 轉繁體；Google 已是繁體，轉換無害。
    return [to_traditional(t) if t else None for t in result]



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


def item_link(item):
    link = child_text(item, {"link"})
    if link.startswith("http"):
        return link
    # Atom feed：<link rel="alternate" href="..."/>
    for child in item:
        if local_name(child.tag) == "link" and child.get("href", "").startswith("http"):
            if child.get("rel") in (None, "alternate"):
                return child.get("href")
    return link


def item_image(item):
    """只取 feed 本身提供的圖片：media:content/thumbnail、enclosure、內文 <img>。"""
    candidates = []  # (寬度, 網址)
    for el in item.iter():
        name = local_name(el.tag)
        url = el.get("url") or el.get("href") or ""
        if name in ("content", "thumbnail") and url.startswith("http"):
            medium, typ = el.get("medium", ""), el.get("type", "")
            if medium in ("", "image") and (not typ or typ.startswith("image")):
                candidates.append((int(el.get("width") or 0), url))
        elif name == "enclosure" and url.startswith("http"):
            if el.get("type", "").startswith("image"):
                candidates.append((0, url))
        elif name == "image" and el.text and el.text.strip().startswith("http"):
            candidates.append((0, el.text.strip()))
    if candidates:
        return max(candidates)[1]
    # description / content:encoded 裡的 <img src="...">
    for child in item:
        if local_name(child.tag) in ("description", "summary", "encoded", "content"):
            raw = child.text or ""
            m = re.search(r'<img[^>]+src=["\'](https?://[^"\']+)', raw)
            if m:
                return html.unescape(m.group(1))
    return ""


def fetch_feed(feed):
    req = urllib.request.Request(
        feed["url"],
        headers={"User-Agent": "NOIZ/1.0 (RSS reader; +https://github.com)"},
    )
    with urllib.request.urlopen(req, timeout=20) as resp:
        data = resp.read()
    root = ET.fromstring(data)
    items = [el for el in root.iter() if local_name(el.tag) in ("item", "entry")]
    raw_articles = []
    for item in items[:PER_FEED_LIMIT]:
        title = clean_headline(child_text(item, {"title"}))
        link = item_link(item)
        if not title or not link.startswith("http"):
            continue
        published = parse_date(
            child_text(item, {"pubDate", "date", "published", "updated"})
        )
        excerpt = clean_text(
            child_text(item, {"description", "summary", "encoded"})
        )
        raw_articles.append({
            "title": title,
            "link": link,
            "outlet": feed["outlet"],
            "family": feed["family"],
            "authoritative": feed["authoritative"],
            "excerpt": excerpt[:EXCERPT_MAX_CHARS],
            "published": published.isoformat() if published else None,
            "image": item_image(item),
            "lang": feed.get("lang", "zh-Hant"),
            "original_title": "",
            "translation_note": "",
            "_feed": feed,
        })
    translate_articles(raw_articles)
    articles = []
    for art in raw_articles:
        feed_ref = art.pop("_feed")
        if len(art["excerpt"]) > EXCERPT_MAX_CHARS:
            art["excerpt"] = art["excerpt"][:EXCERPT_MAX_CHARS].rstrip() + "…"
        category, region = classify(art["title"], art["excerpt"], feed_ref)
        art["category"], art["region"] = category, region
        articles.append(art)
    return articles


def translate_articles(articles):
    """依來源語言把標題與摘要轉為繁體中文，保留原文標題供對照。"""
    lang = articles[0]["lang"] if articles else "zh-Hant"
    if lang == "zh-Hans":
        for art in articles:
            converted_title = clean_headline(to_traditional(art["title"]))
            if converted_title != art["title"]:
                art["original_title"] = art["title"]
                art["translation_note"] = "簡體轉繁體"
            art["title"] = converted_title
            art["excerpt"] = to_traditional(art["excerpt"])
    elif lang == "en":
        texts = []
        for art in articles:
            texts.append(art["title"])
            texts.append(art["excerpt"])
        translated = translate_english(texts)
        for i, art in enumerate(articles):
            zh_title, zh_excerpt = translated[2 * i], translated[2 * i + 1]
            if zh_title:
                art["original_title"] = art["title"]
                art["title"] = clean_headline(zh_title)
                art["translation_note"] = "譯自英文原文（機器翻譯）"
                if zh_excerpt:
                    art["excerpt"] = zh_excerpt
            else:
                art["translation_note"] = "英文原文（翻譯服務暫時無法使用）"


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
    image_art = lead if lead.get("image") else next(
        (a for a in arts if a.get("image")), None
    )
    return {
        "title": lead["title"],
        "lead_link": lead["link"],
        "lead_outlet": lead["outlet"],
        "image": image_art["image"] if image_art else "",
        "image_outlet": image_art["outlet"] if image_art else "",
        "original_title": lead.get("original_title", ""),
        "translation_note": lead.get("translation_note", ""),
        "category": lead["category"],
        "region": lead["region"],
        "level": level,
        "outlets": outlets,
        "family_count": len(families),
        "latest": latest,
        "first_seen": arts[0]["published"],
        "importance": importance,
        "fact_summary": [],
        "fact_summary_sources": [],
        "timeline": [
            {
                "time": a["published"],
                "outlet": a["outlet"],
                "family": a["family"],
                "lang": a.get("lang", "zh-Hant"),
                "title": a["title"],
                "excerpt": a["excerpt"],
                "link": a["link"],
                "image": a.get("image", ""),
                "original_title": a.get("original_title", ""),
                "translation_note": a.get("translation_note", ""),
            }
            for a in arts
        ],
    }


# ---------- 完整事實摘要與事件發展脈絡 ----------
# 原則：只抽取少量關鍵事實句並壓縮、標示出處，不重製全文；
# 時間線呈現事件本身的發展順序，不是各家媒體的發布時間。

BOILERPLATE_MARKERS = [
    "訂閱", "廣告", "版權所有", "延伸閱讀", "相關新聞", "相關報導", "點此",
    "圖片來源", "照片來源", "資料照片", "編輯：", "核稿：", "責任編輯",
    "本文經授權", "未經授權", "本報合成", "擷取自", "合成圖", "示意圖",
    "更新時間", "最後更新",
    "cookie", "隱私權政策", "使用條款", "追蹤我們",
    "subscribe", "advertisement", "copyright", "read more", "related:",
    "follow us", "sign up", "all rights reserved", "share this",
]
SEQUENCE_MARKERS = [
    "此前", "早前", "起初", "最初", "隨後", "接著", "之後", "後來", "然後",
    "目前", "截至", "最新", "再度", "再次", "持續", "最終", "結果", "因此",
    "導致", "造成", "預計", "將於", "下一步", "同時", "另一方面",
    "previously", "earlier", "then", "later", "afterwards", "currently",
    "so far", "latest", "again", "expected to", "will ",
]
CONSEQUENCE_MARKERS = [
    "死亡", "罹難", "受傷", "送醫", "宣布", "決定", "通過", "取消", "延後",
    "影響", "造成", "導致", "救援", "逮捕", "起訴", "判決", "達成", "同意",
    "killed", "died", "injured", "announced", "decided", "cancelled",
    "canceled", "rescued", "arrested", "agreed",
]


class _ParagraphParser(HTMLParser):
    """trafilatura 不可用時的備援：只取 <p> 段落文字。"""

    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.paragraphs = []
        self._depth = 0
        self._buf = []

    def handle_starttag(self, tag, attrs):
        if tag == "p":
            self._depth += 1
            self._buf = []

    def handle_endtag(self, tag):
        if tag == "p" and self._depth:
            text = clean_text("".join(self._buf))
            if text:
                self.paragraphs.append(text)
            self._depth -= 1
            self._buf = []

    def handle_data(self, data):
        if self._depth:
            self._buf.append(data)


def extract_main_text(html_text, url):
    """萃取文章主文。優先 trafilatura，失敗時退回段落擷取。"""
    extracted = ""
    try:
        import trafilatura
        extracted = trafilatura.extract(
            html_text, url=url, include_comments=False,
            include_tables=False, favor_precision=True,
        ) or ""
    except Exception:
        extracted = ""
    if len(extracted) < 200:
        parser = _ParagraphParser()
        try:
            parser.feed(html_text)
        except Exception:
            pass
        paragraphs = [
            p for p in parser.paragraphs
            if len(p) >= 30
            and not any(m.lower() in p.lower() for m in BOILERPLATE_MARKERS)
        ]
        fallback = "\n".join(paragraphs)
        if len(fallback) > len(extracted):
            extracted = fallback
    return extracted.strip()


def split_sentences(text):
    sentences = []
    for paragraph in re.split(r"\n+", text or ""):
        paragraph = clean_text(paragraph)
        if not paragraph:
            continue
        parts = re.split(r"(?<=[。！？!?])\s+|(?<=[.!?])\s+(?=[A-Z\"“])", paragraph)
        for part in parts:
            part = part.strip()
            if part:
                sentences.append(part)
    return sentences


def clean_sentence(sentence):
    text = clean_text(sentence)
    # 移除電頭／欄目標記，保留事實本身
    text = re.sub(r"^[（(][^）)]{0,40}(?:報導|電|訊)[）)]\s*", "", text)
    text = re.sub(r"^【[^】]{1,12}】\s*", "", text)
    text = re.sub(r"\s*[（(](?:中央社|自由時報|公視|央廣|BBC|DW)[^）)]*[）)]\s*$", "", text)
    text = re.sub(r"\s*[（(](?:編譯|記者|撰稿)[：:][^）)]*[）)]\s*\d*\s*$", "", text)
    text = re.sub(r"\s*\d{7}\s*$", "", text)  # 中央社文末日期編號
    return text.strip()


def compress_sentence(text, limit=125):
    if len(text) <= limit:
        return text
    cut = text[:limit]
    # 在子句邊界截斷，避免硬切在詞中間；不加刪節號冒充完整句
    boundary = max(cut.rfind(mark) for mark in "，、；：,;:")
    if boundary >= 55:
        cut = cut[:boundary]
    return cut.rstrip("，、；：,;: ")


def sentence_score(sentence, index, title_tokens):
    score = 0.0
    if index < 3:
        score += 3.0 - index * 0.7
    elif index < 8:
        score += 1.0
    overlap = len(tokens(sentence) & title_tokens)
    score += min(overlap, 6) * 0.55
    if re.search(r"\d", sentence):
        score += 1.6
    if re.search(r"\d{1,2}日|\d{1,2}月|\d{1,2}:\d{2}|今天|今日|昨日|昨天|昨晚|前天|明天|後天|今晨|今晚|上午|下午|晚上|凌晨|清晨|中午|傍晚|today|yesterday|tomorrow|last night|this morning", sentence, re.I):
        score += 1.2
    score += sum(0.9 for m in CONSEQUENCE_MARKERS if m in sentence.lower())
    score += sum(0.7 for m in SEQUENCE_MARKERS if m in sentence.lower())
    if any(m in sentence for m in ("表示", "指出", "說", "宣布", "證實", "said", "says")):
        score += 0.6
    if 25 <= len(sentence) <= 110:
        score += 0.8
    if len(sentence) > 125:
        score -= 2.5
    return score


def candidate_sentences(text, title):
    """從主文挑出候選事實句（保留原文順序與位置，供摘要與脈絡共用）。"""
    title_tokens = tokens(title)
    candidates = []
    for index, raw in enumerate(split_sentences(text)):
        sentence = clean_sentence(raw)
        if len(sentence) < 14 or len(sentence) > 260:
            continue
        if any(m.lower() in sentence.lower() for m in BOILERPLATE_MARKERS):
            continue
        normalized = re.sub(r"\W", "", sentence)
        title_normalized = re.sub(r"\W", "", title)
        if "�" in sentence or normalized == title_normalized:
            continue  # 亂碼，或只是重複標題本身
        if sentence.count("http") or sentence.endswith(("：", ":")):
            continue
        candidates.append({
            "text": compress_sentence(sentence),
            "index": index,
            "score": round(sentence_score(sentence, index, title_tokens), 2),
        })
    # 依分數挑選，但避免連續取用原文相鄰句（避免整段照抄）
    ranked = sorted(candidates, key=lambda c: c["score"], reverse=True)
    chosen, chosen_indexes = [], set()
    for cand in ranked:
        if any(abs(cand["index"] - i) <= 1 for i in chosen_indexes):
            continue
        if any(similarity(tokens(cand["text"]), tokens(c["text"])) > 0.62
               for c in chosen):
            continue
        chosen.append(cand)
        chosen_indexes.add(cand["index"])
        if len(chosen) >= 12:
            break
    if len(chosen) < 4:  # 內容短時放寬相鄰限制
        for cand in ranked:
            if cand in chosen:
                continue
            chosen.append(cand)
            if len(chosen) >= 6:
                break
    return sorted(chosen, key=lambda c: c["index"])


def _cache_path(url):
    return FACT_CACHE_DIR / (hashlib.sha256(url.encode()).hexdigest() + ".json")


_IMAGE_SKIP_MARKERS = (
    "logo", "icon", "avatar", "placeholder", "sprite", "favicon",
    "default", "blank", "pixel", "tracking", "banner-ad", "advert",
)


def _usable_image_url(url, base_url):
    if not url:
        return ""
    url = html.unescape(url.strip())
    if url.startswith("//"):
        url = "https:" + url
    elif not url.startswith("http"):
        from urllib.parse import urljoin
        url = urljoin(base_url, url)
    if not url.startswith("http"):
        return ""
    lowered = url.lower()
    if any(marker in lowered for marker in _IMAGE_SKIP_MARKERS):
        return ""
    if lowered.split("?")[0].endswith((".svg", ".gif", ".ico")):
        return ""
    return url


def parse_article_image(html_text, base_url):
    """從原文頁面取主圖：og:image / twitter:image / JSON-LD / 文章首圖。

    只取頁面自己宣告的分享圖或主文圖片網址（熱連結，標示來源媒體），
    抓不到回傳空字串，維持純文字不破圖。
    """
    head = html_text[:400_000]
    # 1. og:image / twitter:image（property/name 與 content 順序不拘）
    meta_patterns = [
        r'<meta[^>]+(?:property|name)=["\'](?:og:image(?::url)?|'
        r'twitter:image(?::src)?)["\'][^>]*>',
        r'<link[^>]+rel=["\']image_src["\'][^>]*>',
    ]
    for pattern in meta_patterns:
        for tag in re.findall(pattern, head, re.I):
            m = re.search(r'(?:content|href)=["\']([^"\']+)["\']', tag, re.I)
            if m:
                url = _usable_image_url(m.group(1), base_url)
                if url:
                    return url
    # 2. JSON-LD 的 image 欄位
    for block in re.findall(
            r'<script[^>]+type=["\']application/ld\+json["\'][^>]*>'
            r'(.*?)</script>', head, re.I | re.S):
        try:
            data = json.loads(block)
        except Exception:
            continue
        stack = [data]
        while stack:
            node = stack.pop()
            if isinstance(node, dict):
                image = node.get("image")
                urls = []
                if isinstance(image, str):
                    urls = [image]
                elif isinstance(image, list):
                    urls = [i if isinstance(i, str)
                            else i.get("url", "") if isinstance(i, dict)
                            else "" for i in image]
                elif isinstance(image, dict):
                    urls = [image.get("url", "")]
                for raw_url in urls:
                    url = _usable_image_url(raw_url, base_url)
                    if url:
                        return url
                stack.extend(node.values())
            elif isinstance(node, list):
                stack.extend(node)
    # 3. 主文第一張像樣的圖片（src / data-src / srcset 最大者）
    for tag in re.findall(r'<img[^>]+>', html_text, re.I):
        attrs = dict(re.findall(r'([\w-]+)=["\']([^"\']*)["\']', tag))
        width = attrs.get("width", "")
        if width.isdigit() and int(width) < 200:
            continue
        srcset = attrs.get("srcset") or attrs.get("data-srcset") or ""
        candidates = []
        for part in srcset.split(","):
            bits = part.strip().split()
            if bits:
                size = 0
                if len(bits) > 1 and bits[1].endswith("w"):
                    size = int(bits[1][:-1]) if bits[1][:-1].isdigit() else 0
                candidates.append((size, bits[0]))
        raw_url = (max(candidates)[1] if candidates
                   else attrs.get("src") or attrs.get("data-src")
                   or attrs.get("data-original") or "")
        url = _usable_image_url(raw_url, base_url)
        if url:
            return url
    return ""


def fetch_article_candidates(entry):
    """抓取一篇文章，回傳 (候選事實句, 方式, 主圖網址)。
    主文萃取失敗時事實句為 None，但仍盡量回傳 og:image 等主圖補圖。
    只快取挑選出的候選句與圖片網址，不保存全文。"""
    cache_file = _cache_path(entry["link"])
    try:
        if cache_file.exists():
            cached = json.loads(cache_file.read_text(encoding="utf-8"))
            if cached.get("candidates"):
                return cached["candidates"], "cache", cached.get("image", "")
    except Exception:
        pass
    req = urllib.request.Request(
        entry["link"],
        headers={
            "User-Agent": "NOIZ/1.0 (+https://drunkmay.github.io/NOIZ/; "
                          "fact-summary reader)",
            "Accept": "text/html,application/xhtml+xml",
            "Accept-Language": "zh-TW,zh;q=0.9,en;q=0.6",
        },
    )
    try:
        with urllib.request.urlopen(req, timeout=FACT_FETCH_TIMEOUT) as resp:
            content_type = resp.headers.get_content_type()
            if content_type not in ("text/html", "application/xhtml+xml"):
                return None, f"非 HTML（{content_type}）", ""
            raw = resp.read(2_500_000)
            charset = resp.headers.get_content_charset() or "utf-8"
    except Exception as exc:
        return None, str(exc)[:120], ""
    try:
        html_text = raw.decode(charset, errors="ignore")
    except (LookupError, UnicodeDecodeError):
        html_text = raw.decode("utf-8", errors="ignore")
    image = parse_article_image(html_text, entry["link"])
    text = extract_main_text(html_text, entry["link"])
    if len(text) < 160:
        return None, "主文萃取過短（可能付費牆或阻擋）", image
    candidates = candidate_sentences(text, entry["title"])
    if len(candidates) < 2:
        return None, "可用事實句不足", image
    try:
        FACT_CACHE_DIR.mkdir(parents=True, exist_ok=True)
        cache_file.write_text(
            json.dumps({"url": entry["link"], "candidates": candidates,
                        "image": image},
                       ensure_ascii=False),
            encoding="utf-8",
        )
    except Exception:
        pass
    return candidates, "fetched", image


# ---------- 事件發生時間抽取 ----------
# 原則：每個脈絡節點都要有事件發生時間。相對時間（昨天、今天中午、昨晚）
# 以該報導的發布日期（台北時間）換算成絕對日期顯示；完全沒有時間資訊
# 才標「時間未明」，絕不假造精確時間，也不用「進展」冒充時間。

_CN_NUM = {"零": 0, "一": 1, "二": 2, "兩": 2, "三": 3, "四": 4, "五": 5,
           "六": 6, "七": 7, "八": 8, "九": 9}
_NUM_TOKEN = r"(?:\d{1,2}|[零一二兩三四五六七八九十]{1,3})"

# 時段 -> (顯示字, 排序用約略時刻)
_PERIODS = [
    ("凌晨", "凌晨", 2.0), ("清晨", "清晨", 5.5), ("早上", "早上", 7.5),
    ("上午", "上午", 10.0), ("中午", "中午", 12.0), ("下午", "下午", 15.0),
    ("傍晚", "傍晚", 18.0), ("晚上", "晚上", 20.0), ("晚間", "晚上", 20.0),
    ("夜間", "晚上", 21.0), ("深夜", "深夜", 23.0), ("午夜", "午夜", 0.0),
]
_PERIOD_WORDS = {word: (label, hour) for word, label, hour in _PERIODS}
_EN_PERIODS = [
    ("early morning", "清晨", 5.5), ("morning", "早上", 8.0),
    ("midday", "中午", 12.0), ("noon", "中午", 12.0),
    ("afternoon", "下午", 15.0), ("evening", "傍晚", 18.5),
    ("night", "晚上", 21.0), ("midnight", "午夜", 0.0),
]
# 相對日 -> (與發布日相差天數, 附帶時段或 None)
_RELATIVE_DAYS = [
    ("大前天", -3, None), ("前天", -2, None),
    ("昨天晚上", -1, "晚上"), ("昨天夜裡", -1, "晚上"),
    ("昨晚", -1, "晚上"), ("昨夜", -1, "晚上"),
    ("昨天", -1, None), ("昨日", -1, None),
    ("今天凌晨", 0, "凌晨"), ("今日凌晨", 0, "凌晨"),
    ("今晨", 0, "清晨"), ("今早", 0, "早上"),
    ("今天晚上", 0, "晚上"), ("今晚", 0, "晚上"),
    ("今天", 0, None), ("今日", 0, None),
    ("明天早上", 1, "早上"), ("明早", 1, "早上"),
    ("明天晚上", 1, "晚上"), ("明晚", 1, "晚上"),
    ("明天", 1, None), ("明日", 1, None),
    ("後天", 2, None),
    ("yesterday evening", -1, "傍晚"), ("last night", -1, "晚上"),
    ("yesterday", -1, None), ("this morning", 0, "早上"),
    ("this afternoon", 0, "下午"), ("this evening", 0, "傍晚"),
    ("tonight", 0, "晚上"), ("today", 0, None), ("tomorrow", 1, None),
]
_EN_MONTHS = {name: i + 1 for i, name in enumerate(
    ["january", "february", "march", "april", "may", "june", "july",
     "august", "september", "october", "november", "december"])}
_EN_MONTHS.update({name[:3]: num for name, num in list(_EN_MONTHS.items())})


def _parse_num(token):
    token = token.strip()
    if token.isdigit():
        return int(token)
    if "十" in token:
        left, _, right = token.partition("十")
        tens = _CN_NUM.get(left, 1) if left else 1
        ones = _CN_NUM.get(right, 0) if right else 0
        return tens * 10 + ones
    return _CN_NUM.get(token)


def _find_clock(sentence):
    """找明確時刻。回傳 (時, 分, 時段字或 None) 或 None。"""
    m = re.search(
        r"(凌晨|清晨|早上|上午|中午|下午|傍晚|晚上|晚間|夜間|深夜)?\s*"
        r"(" + _NUM_TOKEN + r")\s*(?:時|點)"
        r"(?:\s*(" + _NUM_TOKEN + r")\s*分?|\s*(半))?",
        sentence,
    )
    if m:
        period, hour_token, minute_token, half = m.groups()
        hour = _parse_num(hour_token)
        minute = 30 if half else (_parse_num(minute_token)
                                   if minute_token else 0)
        # 「一時」多半是「暫時」而非時刻；中文數字時刻需有時段字才採信
        if hour is not None and minute is not None and hour <= 24 \
                and minute < 60 \
                and (hour_token.isdigit() or period):
            if period in ("下午", "傍晚", "晚上", "晚間", "夜間", "深夜") \
                    and hour < 12:
                hour += 12
            elif period == "中午" and hour < 11:
                hour += 12
            elif period == "凌晨" and hour == 12:
                hour = 0
            return hour % 24, minute, period
    m = re.search(r"(?<!\d)([01]?\d|2[0-3]):([0-5]\d)(?!\d)", sentence)
    if m:
        return int(m.group(1)), int(m.group(2)), None
    m = re.search(r"(?<!\d)(1[0-2]|[1-9])(?::([0-5]\d))?\s*([ap])\.?m\.?",
                  sentence, re.I)
    if m:
        hour = int(m.group(1)) % 12
        if m.group(3).lower() == "p":
            hour += 12
        return hour, int(m.group(2) or 0), None
    return None


def _find_period(sentence):
    """找時段字。回傳 (顯示字, 約略時刻) 或 None。"""
    best = None
    for word, label, hour in _PERIODS:
        pos = sentence.find(word)
        if pos >= 0 and (best is None or pos < best[0]):
            best = (pos, label, hour)
    lowered = sentence.lower()
    for word, label, hour in _EN_PERIODS:
        pos = lowered.find(word)
        if pos >= 0 and (best is None or pos < best[0]):
            best = (pos, label, hour)
    return (best[1], best[2]) if best else None


def _date_label(event_date, pub_date):
    if event_date.year != pub_date.year:
        return f"{event_date.year}/{event_date.month}/{event_date.day}"
    return f"{event_date.month}/{event_date.day}"


def _timed_result(event_date, pub_date, clock=None, period=None,
                  suffix=None):
    """組裝有絕對日期的時間標示與排序值（ordinal + 日內比例）。"""
    label = _date_label(event_date, pub_date)
    if clock:
        label += f" {clock[0]:02d}:{clock[1]:02d}"
        fraction = (clock[0] + clock[1] / 60) / 24
        precision = "datetime"
    elif period:
        label += f" {period[0]}"
        fraction = period[1] / 24
        precision = "period"
    elif suffix:
        label += f" {suffix}"
        fraction = 0.5
        precision = "date"
    else:
        fraction = 0.5  # 只有日期：以當日中段排序，不假裝知道時刻
        precision = "date"
    return {
        "label": label,
        "sort": event_date.toordinal() + fraction,
        "has_time": True,
        "precision": precision,
    }


def event_time(sentence, published_iso):
    """抽取句子明示的事件發生時間。

    回傳 dict：label（顯示文字）、sort（排序值，None 表示無法定位）、
    has_time（是否有具體時間）、precision。
    相對時間以該報導發布日期（台北時間）換算成絕對日期；
    沒有時間資訊回傳「時間未明」，不假造。
    """
    published = parse_date(published_iso) if published_iso else None
    pub_local = published.astimezone(TAIPEI) if published else None
    unknown = {"label": "時間未明", "sort": None,
               "has_time": False, "precision": "unknown"}
    if not pub_local:
        return unknown
    pub_date = pub_local.date()
    clock = _find_clock(sentence)
    period = _find_period(sentence)
    lowered = sentence.lower()

    def relative_result():
        for marker, day_offset, marker_period in _RELATIVE_DAYS:
            if marker in lowered:
                event_date = pub_date + timedelta(days=day_offset)
                use_period = period
                if marker_period and not clock:
                    label, hour = _PERIOD_WORDS[marker_period]
                    use_period = (label, hour)
                return _timed_result(event_date, pub_date, clock, use_period)
        return None

    # 句首的相對時間是主事件時間，優先於句中後段的比較日期
    # （例：「今天公布數據…相較於12月15日」應標今天，不是 12/15）
    rel_positions = [lowered.find(marker)
                     for marker, _, _ in _RELATIVE_DAYS
                     if marker in lowered]
    if rel_positions and min(rel_positions) <= 10:
        result = relative_result()
        if result:
            return result

    # 元旦／除夕／跨年：換算絕對日期
    if "元旦" in sentence:
        year = pub_date.year + (1 if pub_date.month == 12 else 0)
        return _timed_result(datetime(year, 1, 1).date(), pub_date,
                             clock, period)
    if "除夕" in sentence or "跨年夜" in sentence:
        year = pub_date.year - (1 if pub_date.month == 1 else 0)
        return _timed_result(datetime(year, 12, 31).date(), pub_date,
                             clock, period)

    # 本月稍早／本月初：只有月份精度，不冒充某一天
    if re.search(r"本月稍早|本月初|本月", sentence):
        return {"label": f"{pub_date.year}/{pub_date.month}（本月稍早）",
                "sort": datetime(pub_date.year, pub_date.month, 1)
                .date().toordinal() + 0.5,
                "has_time": True, "precision": "month"}

    # 1. 明示年月日 / 月日（含「1月2、3日」這類日期範圍，取起始日）
    m = re.search(
        r"(?:(\d{4})年)?\s*(\d{1,2})月\s*(\d{1,2})"
        r"(?:\s*[、至\-–~]\s*\d{1,2})?\s*日", sentence)
    if not m:
        m_en = re.search(
            r"\b(january|february|march|april|may|june|july|august|"
            r"september|october|november|december|jan|feb|mar|apr|jun|"
            r"jul|aug|sep|sept|oct|nov|dec)\.?\s+(\d{1,2})\b", lowered)
        if m_en:
            month = _EN_MONTHS[m_en.group(1)[:3]]
            m = ("en", month, int(m_en.group(2)))
    if m:
        if isinstance(m, tuple):
            year, month, day = pub_date.year, m[1], m[2]
        else:
            year = int(m.group(1) or pub_date.year)
            month, day = int(m.group(2)), int(m.group(3))
        try:
            event_date = datetime(year, month, day).date()
        except ValueError:
            event_date = None
        if event_date:
            if not (isinstance(m, tuple) or m.group(1)):
                # 沒寫年份且日期在半年後，多半是去年底
                if (event_date - pub_date).days > 180:
                    event_date = event_date.replace(year=year - 1)
            return _timed_result(event_date, pub_date, clock, period)

    # 2. 相對日（昨天、今天中午、昨晚、明天…）換算絕對日期
    result = relative_result()
    if result:
        return result

    # 3. 明示「N日」：解析成最接近發布日的該月該日
    m = re.search(r"(?<!\d)(\d{1,2})日", sentence)
    if m and not re.search(r"(?:為期|共|長達|連續|第)\s*\d{1,2}日", sentence):
        day = int(m.group(1))
        candidates = []
        for month_offset in (-1, 0, 1):
            year = pub_date.year + (pub_date.month + month_offset - 1) // 12
            month = (pub_date.month + month_offset - 1) % 12 + 1
            try:
                candidates.append(datetime(year, month, day).date())
            except ValueError:
                pass
        if candidates:
            event_date = min(
                candidates, key=lambda d: abs((d - pub_date).days))
            return _timed_result(event_date, pub_date, clock, period)

    # 4. 星期（上週三、本週五、週一…）：換算絕對日期
    m = re.search(r"(上|本|這|下)?(?:週|周|星期)([一二三四五六日天])", sentence)
    if m:
        weekday = {"一": 0, "二": 1, "三": 2, "四": 3, "五": 4,
                   "六": 5, "日": 6, "天": 6}[m.group(2)]
        monday = pub_date - timedelta(days=pub_date.weekday())
        if m.group(1) == "上":
            event_date = monday - timedelta(days=7 - weekday)
        elif m.group(1) == "下":
            event_date = monday + timedelta(days=7 + weekday)
        elif m.group(1) in ("本", "這"):
            event_date = monday + timedelta(days=weekday)
        else:
            # 裸星期：取最近一次（今天或之前），未來語境取下一次
            event_date = monday + timedelta(days=weekday)
            if event_date > pub_date and not re.search(
                    r"將|預計|計畫|計劃|打算", sentence):
                event_date -= timedelta(days=7)
        return _timed_result(event_date, pub_date, clock, period)

    # 5. 上週／本週／上個月／去年／明年：給出對應區間或年份
    monday = pub_date - timedelta(days=pub_date.weekday())
    if re.search(r"上週|上周|last week", lowered):
        start = monday - timedelta(days=7)
        end = start + timedelta(days=6)
        return {"label": f"上週（{_date_label(start, pub_date)}–"
                         f"{_date_label(end, pub_date)}）",
                "sort": start.toordinal() + 0.5,
                "has_time": True, "precision": "week"}
    if re.search(r"本週|本周|這週|this week", lowered):
        end = monday + timedelta(days=6)
        return {"label": f"本週（{_date_label(monday, pub_date)}–"
                         f"{_date_label(end, pub_date)}）",
                "sort": monday.toordinal() + 0.5,
                "has_time": True, "precision": "week"}
    if re.search(r"上個月|上月|last month", lowered):
        year = pub_date.year - (1 if pub_date.month == 1 else 0)
        month = 12 if pub_date.month == 1 else pub_date.month - 1
        return {"label": f"{year}/{month}（上個月）",
                "sort": datetime(year, month, 1).date().toordinal() + 0.5,
                "has_time": True, "precision": "month"}
    if re.search(r"去年|last year", lowered):
        year = pub_date.year - 1
        return {"label": f"{year}年",
                "sort": datetime(year, 1, 1).date().toordinal() + 0.5,
                "has_time": True, "precision": "year"}
    if re.search(r"明年|next year", lowered):
        year = pub_date.year + 1
        return {"label": f"{year}年",
                "sort": datetime(year, 1, 1).date().toordinal() + 0.5,
                "has_time": True, "precision": "year"}

    # 6. 明示年份（背景節點）
    m = re.search(r"(?<!\d)((?:19|20)\d{2})年(初|底|中)?", sentence)
    if m:
        year = int(m.group(1))
        suffix = m.group(2) or ""
        month = {"初": 1, "中": 7, "底": 12}.get(suffix, 1)
        return {"label": f"{year}年{suffix}",
                "sort": datetime(year, month, 1).date().toordinal() + 0.5,
                "has_time": True, "precision": "year"}

    # 7. 稍早：發布日當天稍早（有日期、時刻未明）
    if re.search(r"稍早|earlier today", lowered):
        result = _timed_result(pub_date, pub_date, suffix="稍早")
        pub_fraction = (pub_local.hour + pub_local.minute / 60) / 24
        result["sort"] = pub_date.toordinal() + max(pub_fraction - 0.02, 0)
        result["precision"] = "date"
        return result

    # 8. 只有時刻或時段：依發布時間推定日期。
    #    已發生的事件取最近一次該時刻（發布當日或前一日）；
    #    未來語境（將／預計）取發布當日或次日。不假造分鐘級資訊。
    future = bool(re.search(r"將|預計|計畫|計劃|打算|will|scheduled",
                             lowered))
    if clock:
        event_dt = datetime(pub_date.year, pub_date.month, pub_date.day,
                            clock[0], clock[1], tzinfo=TAIPEI)
        if future:
            if event_dt < pub_local - timedelta(hours=1):
                event_dt += timedelta(days=1)
        elif event_dt > pub_local + timedelta(hours=1):
            event_dt -= timedelta(days=1)
        return _timed_result(event_dt.date(), pub_date, clock)
    if period:
        event_date = pub_date
        if not future and period[1] > pub_local.hour + 2:
            event_date -= timedelta(days=1)
        elif future and period[1] < pub_local.hour - 2:
            event_date += timedelta(days=1)
        return _timed_result(event_date, pub_date, period=period)

    # 日前／近日／此前等只有模糊先後，沒有可換算的日期
    return unknown


def stage_of(sentence):
    """沒有明示時間時，依敘事標記判斷階段（只供排序定位，不作時間標示）。"""
    text = sentence.lower()
    if any(m in text for m in ("此前", "早前", "起初", "最初", "過去", "背景",
                               "日前", "近日", "previously", "earlier",
                               "originally")):
        return "背景"
    if any(m in text for m in ("預計", "將於", "下一步", "計畫", "計劃",
                               "expected to", "plans to", "will ")):
        return "後續"
    if any(m in text for m in ("目前", "截至", "最新", "至今", "currently",
                               "so far", "latest")):
        return "最新進展"
    return "發展"


def _similar_text(a, b):
    return similarity(tokens(a), tokens(b)) > 0.5


def build_fact_summary(pool):
    """從候選句池挑關鍵事實：分數優先、跨來源去重、總長度設上限。"""
    ranked = sorted(pool, key=lambda c: c["score"], reverse=True)
    chosen, total = [], 0
    for cand in ranked:
        if any(_similar_text(cand["text"], c["text"]) for c in chosen):
            continue
        if total + len(cand["text"]) > FACT_SUMMARY_MAX_CHARS and chosen:
            continue
        chosen.append(cand)
        total += len(cand["text"])
        if len(chosen) >= FACT_SUMMARY_MAX_BULLETS:
            break
    # 多來源時盡量讓第二家媒體也有一個事實點
    outlets = {c["outlet"] for c in pool}
    if len(outlets) >= 2 and len({c["outlet"] for c in chosen}) < 2:
        extra = next(
            (c for c in ranked
             if c["outlet"] not in {x["outlet"] for x in chosen}
             and not any(_similar_text(c["text"], x["text"]) for x in chosen)),
            None,
        )
        if extra:
            if len(chosen) >= FACT_SUMMARY_MAX_BULLETS:
                chosen[-1] = extra
            else:
                chosen.append(extra)
    # 關鍵事實依重要性排序（跨來源的原文位置不可直接比較）
    return sorted(chosen, key=lambda c: c["score"], reverse=True)


_PRECISION_RANK = {"datetime": 5, "period": 4, "date": 3, "week": 2,
                   "month": 2, "year": 1, "clock_only": 2, "unknown": 0}


def build_timeline_nodes(pool, published_iso=None):
    """事件發展脈絡：每節點標示事件發生時間，依事件時間排序。

    相對時間以各報導自己的發布日期換算絕對日期；時間未明的節點
    依敘事階段與原文位置穿插，不假造時間。相同事實跨來源合併，
    合併時保留較精確的時間標示。
    """
    enriched = []
    for cand in pool:
        info = event_time(
            cand["text"], cand.get("published") or published_iso)
        enriched.append({
            **cand,
            "time_label": info["label"],
            "has_time": info["has_time"],
            "precision": info["precision"],
            "_sort": info["sort"],
            "_stage": stage_of(cand["text"]),
            "outlets": [cand["outlet"]],
        })

    def desirability(c):
        bonus = 2.5 if c["has_time"] else 0.0
        bonus += _PRECISION_RANK.get(c["precision"], 0) * 0.3
        if any(m in c["text"].lower() for m in SEQUENCE_MARKERS):
            bonus += 1.0
        return c["score"] + bonus

    selected = []
    for cand in sorted(enriched, key=desirability, reverse=True):
        duplicate = next(
            (s for s in selected if _similar_text(cand["text"], s["text"])),
            None,
        )
        if duplicate:
            if cand["outlet"] not in duplicate["outlets"]:
                duplicate["outlets"].append(cand["outlet"])
            # 同一事實保留較精確的事件時間
            if _PRECISION_RANK.get(cand["precision"], 0) > \
                    _PRECISION_RANK.get(duplicate["precision"], 0):
                for key in ("time_label", "has_time", "precision", "_sort"):
                    duplicate[key] = cand[key]
            continue
        selected.append(cand)
        if len(selected) >= 6:
            break

    # 時間未明／只有時刻的節點：依敘事階段與原文位置估計排序位置，
    # 穿插在有時間的節點之間（僅供排序，標示仍為時間未明）。
    timed = [c["_sort"] for c in selected if c["_sort"] is not None]
    max_index = max((c["index"] for c in selected), default=1) or 1
    for cand in selected:
        if cand["_sort"] is not None:
            cand["_sort_key"] = cand["_sort"]
            continue
        if timed:
            low, high = min(timed), max(timed)
            if cand["_stage"] == "背景":
                cand["_sort_key"] = low - 0.5 + cand["index"] * 0.001
            elif cand["_stage"] in ("後續", "最新進展"):
                cand["_sort_key"] = high + 0.5 + cand["index"] * 0.001
            elif high > low:
                cand["_sort_key"] = low + (high - low) * \
                    (cand["index"] / (max_index + 1))
            else:
                cand["_sort_key"] = low + cand["index"] * 0.001
        else:
            stage_rank = {"背景": -2.0, "發展": 0.0,
                          "最新進展": 1.0, "後續": 2.0}.get(
                              cand["_stage"], 0.0)
            cand["_sort_key"] = stage_rank + cand["index"] * 0.01
    selected.sort(key=lambda c: (c["_sort_key"], c["index"]))
    return selected


def fallback_nodes(story):
    """抓不到原文時，用 RSS 摘要句子做 1-2 個關鍵事實節點。"""
    pool = []
    for entry in story["timeline"]:
        for index, raw in enumerate(split_sentences(entry["excerpt"])):
            sentence = clean_sentence(raw)
            if len(sentence) < 14:
                continue
            pool.append({
                "text": compress_sentence(sentence),
                "index": index,
                "score": sentence_score(sentence, index, tokens(story["title"])),
                "outlet": entry["outlet"],
                "lang": entry.get("lang", "zh-Hant"),
                "published": entry.get("time"),
            })
    if not pool:
        return []
    return build_timeline_nodes(pool, story["latest"])[:2]


def enrich_stories(stories):
    """為主列表最近 FACT_STORY_LIMIT 則新聞整理事實摘要與事件脈絡。
    回傳統計 dict（各媒體抓取成功率等）。"""
    started = time.monotonic()
    main_stories = [s for s in stories if s["level"] != "待交叉確認"]
    targets = main_stories[:FACT_STORY_LIMIT]

    # 每則抓代表報導；多來源再抓第二家不同媒體
    tasks = []  # (story, entry)
    for story in targets:
        lead = next(
            (t for t in story["timeline"] if t["link"] == story["lead_link"]),
            story["timeline"][0],
        )
        tasks.append((story, lead))
        second = next(
            (t for t in story["timeline"]
             if t.get("family") != lead.get("family")),
            None,
        )
        if second:
            tasks.append((story, second))

    results = {}  # id(entry) -> candidates or None
    fetched_images = {}  # id(entry) -> 原文主圖網址
    stats = {}
    images_before = sum(1 for s in targets if s.get("image"))
    deadline = started + FACT_FETCH_DEADLINE_SECONDS
    with ThreadPoolExecutor(max_workers=FACT_FETCH_CONCURRENCY) as pool_exec:
        future_map = {
            pool_exec.submit(fetch_article_candidates, entry): (story, entry)
            for story, entry in tasks
        }
        for future in as_completed(future_map):
            story, entry = future_map[future]
            outlet_stat = stats.setdefault(
                entry["outlet"], {"attempted": 0, "success": 0, "failed": 0})
            outlet_stat["attempted"] += 1
            if time.monotonic() > deadline:
                results[id(entry)] = None
                outlet_stat["failed"] += 1
                continue
            try:
                candidates, _how, image = future.result(
                    timeout=FACT_FETCH_TIMEOUT + 5)
            except Exception:
                candidates, image = None, ""
            results[id(entry)] = candidates
            if image:
                fetched_images[id(entry)] = image
                if not entry.get("image"):
                    entry["image"] = image
            if candidates:
                outlet_stat["success"] += 1
            else:
                outlet_stat["failed"] += 1

    # 補圖：沒有 RSS 圖片的新聞，用抓原文時取得的 og:image 等主圖
    for story in targets:
        if story.get("image"):
            continue
        for entry in story["timeline"]:
            image = fetched_images.get(id(entry)) or entry.get("image")
            if image:
                story["image"] = image
                story["image_outlet"] = entry["outlet"]
                break
    images_after = sum(1 for s in targets if s.get("image"))

    # 先組裝未翻譯的摘要與節點，收集英文句子一次批次翻譯
    english_texts, english_refs = [], []
    summary_count = 0
    target_ids = {id(s) for s in targets}
    for story in stories:
        pool = []
        if id(story) in target_ids:
            for entry in story["timeline"]:
                candidates = results.get(id(entry))
                if candidates:
                    for cand in candidates:
                        pool.append({
                            **cand,
                            "outlet": entry["outlet"],
                            "lang": entry.get("lang", "zh-Hant"),
                            # 相對時間以該報導自己的發布日換算
                            "published": entry.get("time"),
                        })
        if pool:
            bullets = build_fact_summary(pool)
            nodes = build_timeline_nodes(pool, story["latest"])
            if len(bullets) >= 2 or sum(len(b["text"]) for b in bullets) >= 80:
                story["fact_summary"] = [
                    {"text": b["text"], "outlet": b["outlet"],
                     "lang": b["lang"]}
                    for b in bullets
                ]
                story["fact_summary_sources"] = sorted(
                    {b["outlet"] for b in bullets})
                summary_count += 1
            story["timeline_nodes"] = [
                {"text": n["text"], "time_label": n["time_label"],
                 "has_time": n["has_time"], "_sort_key": n["_sort_key"],
                 "outlets": n["outlets"], "lang": n["lang"]}
                for n in nodes
            ]
        else:
            story["timeline_nodes"] = [
                {"text": n["text"], "time_label": n["time_label"],
                 "has_time": n["has_time"], "_sort_key": n["_sort_key"],
                 "outlets": n["outlets"], "lang": n["lang"]}
                for n in fallback_nodes(story)
            ]
        if len(story["timeline_nodes"]) < 2 or len(story["outlets"]) < 2:
            story["timeline_note"] = "目前僅有單一時間點的報導，尚無後續發展。"
        else:
            story["timeline_note"] = ""
        for item in story["fact_summary"] + story["timeline_nodes"]:
            if item.get("lang") == "zh-Hans":
                item["text"] = to_traditional(item["text"])
            elif item.get("lang") == "en":
                english_refs.append(item)
                english_texts.append(item["text"])

    if english_texts:
        # 去重後翻譯，相同句子只翻一次
        unique = list(dict.fromkeys(english_texts))
        translated = translate_english(unique)
        mapping = {src: dst for src, dst in zip(unique, translated) if dst}
        for item in english_refs:
            if item["text"] in mapping:
                item["text"] = compress_sentence(mapping[item["text"]], 140)
        # 翻譯後再次去重節點（英文與中文版可能變成同一事實）
        for story in stories:
            deduped = []
            for node in story["timeline_nodes"]:
                dup = next(
                    (d for d in deduped if _similar_text(node["text"], d["text"])),
                    None,
                )
                if dup:
                    for outlet in node["outlets"]:
                        if outlet not in dup["outlets"]:
                            dup["outlets"].append(outlet)
                    if node.get("has_time") and not dup.get("has_time"):
                        dup["time_label"] = node["time_label"]
                        dup["has_time"] = True
                        dup["_sort_key"] = node["_sort_key"]
                else:
                    deduped.append(node)
            deduped.sort(key=lambda n: n.get("_sort_key", 0))
            story["timeline_nodes"] = deduped

    for story in stories:
        story["fact_summary"] = [
            f for f in story["fact_summary"] if "�" not in f["text"]]
        story["timeline_nodes"] = [
            n for n in story["timeline_nodes"] if "�" not in n["text"]]
        for item in story["fact_summary"] + story["timeline_nodes"]:
            item.pop("lang", None)
            item.pop("_sort_key", None)

    all_nodes = [n for s in stories for n in s["timeline_nodes"]]
    nodes_with_time = sum(1 for n in all_nodes if n.get("has_time"))
    return {
        "target_stories": len(targets),
        "fact_summary_stories": summary_count,
        "fallback_stories": len(targets) - summary_count,
        "fetch_by_outlet": stats,
        "fetch_seconds": round(time.monotonic() - started, 1),
        "timeline_nodes": len(all_nodes),
        "timeline_nodes_with_time": nodes_with_time,
        "timeline_nodes_unknown_time": len(all_nodes) - nodes_with_time,
        "target_stories_with_image_before": images_before,
        "target_stories_with_image_after": images_after,
        "stories_with_image": sum(1 for s in stories if s.get("image")),
        "stories_total": len(stories),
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

    fact_report = enrich_stories(stories)
    print(f"事實摘要：主列表最近 {fact_report['target_stories']} 則中，"
          f"{fact_report['fact_summary_stories']} 則有完整事實摘要、"
          f"{fact_report['fallback_stories']} 則退回 RSS 摘要"
          f"（抓取耗時 {fact_report['fetch_seconds']} 秒）")
    for outlet, stat in sorted(fact_report["fetch_by_outlet"].items()):
        print(f"  原文抓取 {outlet}：成功 {stat['success']}/{stat['attempted']}")
    total_nodes = fact_report["timeline_nodes"] or 1
    print(f"事件脈絡節點：共 {fact_report['timeline_nodes']} 個，"
          f"有具體事件時間 {fact_report['timeline_nodes_with_time']} 個"
          f"（{fact_report['timeline_nodes_with_time'] / total_nodes:.0%}）、"
          f"時間未明 {fact_report['timeline_nodes_unknown_time']} 個")
    target_total = fact_report["target_stories"] or 1
    print(f"圖片：主列表最近 {fact_report['target_stories']} 則中，"
          f"補圖前有圖 {fact_report['target_stories_with_image_before']} 則"
          f"（{fact_report['target_stories_with_image_before'] / target_total:.0%}）、"
          f"補圖後 {fact_report['target_stories_with_image_after']} 則"
          f"（{fact_report['target_stories_with_image_after'] / target_total:.0%}）；"
          f"全部 {fact_report['stories_total']} 則中有圖 "
          f"{fact_report['stories_with_image']} 則")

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
        "fact_summary_report": fact_report,
    }
    DIST.mkdir(exist_ok=True)
    (DIST / "data.json").write_text(
        json.dumps(payload, ensure_ascii=False, indent=1), encoding="utf-8"
    )
    (DIST / "index.html").write_text(render_html(payload), encoding="utf-8")
    write_pwa_assets()
    (DIST / ".nojekyll").write_text("", encoding="utf-8")
    multi = sum(1 for s in stories if s["level"] == "多來源確認")
    print(f"\n共 {len(all_articles)} 則報導 -> {len(stories)} 則事件"
          f"（多來源確認 {multi} 則、快報 {len(breaking)} 則）")
    print(f"網站已產生：{DIST / 'index.html'}")
    return 0


# ---------- PWA 資產（圖示以程式產生，不使用外部圖片） ----------
def _png_bytes(size):
    """黑底白字 NOIZ + 電光藍底線的方形 PNG（RGB，粗線條字樣）。"""
    bg, fg, accent = (10, 10, 11), (245, 245, 246), (36, 91, 255)
    pixels = bytearray(bg * size * size)
    # 每個字母以線段定義（座標 0..1），逐像素計算距離繪製粗線條
    letters = {
        "N": [((0, 1), (0, 0)), ((0, 0), (1, 1)), ((1, 1), (1, 0))],
        "I": [((0, 0), (1, 0)), ((0.5, 0), (0.5, 1)), ((0, 1), (1, 1))],
        "Z": [((0, 0), (1, 0)), ((1, 0), (0, 1)), ((0, 1), (1, 1))],
    }
    box_w, box_h = size * 0.155, size * 0.26
    gap = size * 0.045
    total_w = box_w * 4 + gap * 3
    x0, y0 = (size - total_w) / 2, size * 0.34
    stroke = size * 0.032

    def seg_dist(px, py, a, b):
        ax, ay = a; bx, by = b
        dx, dy = bx - ax, by - ay
        t = 0 if dx == dy == 0 else max(
            0, min(1, ((px - ax) * dx + (py - ay) * dy) / (dx * dx + dy * dy)))
        cx, cy = ax + t * dx, ay + t * dy
        return ((px - cx) ** 2 + (py - cy) ** 2) ** 0.5

    for li, char in enumerate("NOIZ"):
        lx = x0 + li * (box_w + gap)
        for y in range(size):
            for x in range(size):
                if not (lx - stroke <= x <= lx + box_w + stroke
                        and y0 - stroke <= y <= y0 + box_h + stroke):
                    continue
                u, v = (x - lx) / box_w, (y - y0) / box_h
                if char == "O":
                    # 橢圓環
                    d = abs(((u - 0.5) / 0.5) ** 2 + ((v - 0.5) / 0.5) ** 2 - 1)
                    hit = d < (stroke / box_w) * 2.2
                else:
                    hit = any(
                        seg_dist(x, y,
                                 (lx + a[0] * box_w, y0 + a[1] * box_h),
                                 (lx + b[0] * box_w, y0 + b[1] * box_h))
                        <= stroke / 2
                        for a, b in letters[char]
                    )
                if hit:
                    i = (y * size + x) * 3
                    pixels[i:i + 3] = bytes(fg)
    bar_w, bar_h = int(size * 0.18), max(3, size // 64)
    bar_y = int(y0 + box_h + size * 0.07)
    for y in range(bar_y, min(size, bar_y + bar_h)):
        for x in range((size - bar_w) // 2, (size + bar_w) // 2):
            i = (y * size + x) * 3
            pixels[i:i + 3] = bytes(accent)

    raw = b"".join(
        b"\x00" + bytes(pixels[y * size * 3:(y + 1) * size * 3])
        for y in range(size)
    )

    def chunk(kind, data):
        return (struct.pack(">I", len(data)) + kind + data
                + struct.pack(">I", zlib.crc32(kind + data) & 0xFFFFFFFF))

    return (b"\x89PNG\r\n\x1a\n"
            + chunk(b"IHDR", struct.pack(">IIBBBBB", size, size, 8, 2, 0, 0, 0))
            + chunk(b"IDAT", zlib.compress(raw, 9))
            + chunk(b"IEND", b""))

def write_pwa_assets():
    icons = DIST / "icons"
    icons.mkdir(parents=True, exist_ok=True)
    (icons / "icon-192.png").write_bytes(_png_bytes(192))
    (icons / "icon-512.png").write_bytes(_png_bytes(512))
    (icons / "apple-touch-icon.png").write_bytes(_png_bytes(180))
    manifest = {
        "name": "NOIZ｜沒有噪音，只有事實",
        "short_name": "NOIZ",
        "description": "經過交叉確認的台灣與國際新聞，只留事實。",
        "lang": "zh-Hant-TW",
        "start_url": ".",
        "scope": ".",
        "display": "standalone",
        "background_color": "#0a0a0b",
        "theme_color": "#0a0a0b",
        "icons": [
            {"src": "icons/icon-192.png", "sizes": "192x192",
             "type": "image/png", "purpose": "any maskable"},
            {"src": "icons/icon-512.png", "sizes": "512x512",
             "type": "image/png", "purpose": "any maskable"},
        ],
    }
    (DIST / "manifest.webmanifest").write_text(
        json.dumps(manifest, ensure_ascii=False, indent=1), encoding="utf-8")
    (DIST / "sw.js").write_text(
        "const CACHE='noiz-v1';\n"
        "self.addEventListener('install',e=>{self.skipWaiting();"
        "e.waitUntil(caches.open(CACHE).then(c=>c.addAll("
        "['./','manifest.webmanifest','icons/icon-192.png',"
        "'icons/icon-512.png','icons/apple-touch-icon.png'])))});\n"
        "self.addEventListener('activate',e=>{e.waitUntil("
        "caches.keys().then(keys=>Promise.all(keys.filter(k=>k!==CACHE)"
        ".map(k=>caches.delete(k)))).then(()=>self.clients.claim()))});\n"
        "self.addEventListener('fetch',e=>{"
        "if(e.request.method!=='GET')return;"
        "e.respondWith(fetch(e.request).then(r=>{"
        "const copy=r.clone();"
        "caches.open(CACHE).then(c=>c.put(e.request,copy));return r;"
        "}).catch(()=>caches.match(e.request))) });\n",
        encoding="utf-8",
    )


def _initial_cards_html(payload, limit=24):
    """無 JavaScript 時先顯示第一批新聞（JS 載入後會接管渲染）。"""
    esc = html.escape
    cards = []
    main = [s for s in payload["stories"] if s["level"] != "待交叉確認"]
    for story in main[:limit]:
        lead = story["timeline"][-1] if story["timeline"] else {}
        latest = parse_date(story["latest"]) if story.get("latest") else None
        when = ""
        if latest:
            local = latest.astimezone(TAIPEI)
            when = f"{local.month}/{local.day} {local.hour:02d}:{local.minute:02d}"
        meta_parts = list(dict.fromkeys(
            p for p in (story.get("region"), story.get("category")) if p))
        badge_cls = {"多來源確認": "badge",
                     "待交叉確認": "badge b-pend"}.get(
                         story["level"], "badge b-auth")
        nodes = "".join(
            f'<div><span class="node-time'
            f'{" unknown" if not n.get("has_time") else ""}">'
            f'{esc(n["time_label"])}</span>{esc(n["text"])}'
            f'<span class="node-outlets">'
            f'（{esc("、".join(n["outlets"]))}）</span></div>'
            for n in story.get("timeline_nodes", []))
        thumb = ""
        if story.get("image"):
            thumb = (f'<img class="thumb" src="{esc(story["image"], quote=True)}"'
                     f' alt="" loading="lazy" referrerpolicy="no-referrer"'
                     f' onerror="this.remove()">')
        cards.append(
            f'<article class="card"><div class="card-body">'
            f'<div><span class="{badge_cls}">{esc(story["level"])}</span>'
            f'<span class="meta">{esc("・".join(meta_parts))}・{when}</span></div>'
            f'<div class="title"><a href="{esc(story.get("lead_link", "#"), quote=True)}"'
            f' target="_blank" rel="noopener">{esc(story["title"])}</a></div>'
            f'<div class="meta">來源：{esc("、".join(story["outlets"]))}</div>'
            + (f'<div class="excerpt">{esc(lead["excerpt"])}</div>'
               if lead.get("excerpt") else "")
            + f'<details><summary>事件脈絡'
              f'（{len(story.get("timeline_nodes", []))} 個節點）</summary>'
              f'<div class="timeline">{nodes}</div></details>'
            f'</div>{thumb}</article>'
        )
    return "\n".join(cards)


def render_html(payload):
    data_json = json.dumps(payload, ensure_ascii=False).replace("</", "<\\/")
    generated = payload["generated_at"][:16].replace("T", " ")
    return (TEMPLATE
            .replace("__INITIAL_CARDS__", _initial_cards_html(payload))
            .replace("__DATA_JSON__", data_json)
            .replace("__GENERATED__", generated))


TEMPLATE = r"""<!DOCTYPE html>
<html lang="zh-Hant-TW">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1, viewport-fit=cover">
<title>NOIZ｜沒有噪音，只有事實</title>
<meta name="description" content="台灣與國際新聞：多來源交叉確認、據實描述、不帶主觀色彩的標題、重要新聞快報與事件發展脈絡。">
<meta name="theme-color" media="(prefers-color-scheme: light)" content="#fafafa">
<meta name="theme-color" media="(prefers-color-scheme: dark)" content="#0a0a0b">
<link rel="manifest" href="manifest.webmanifest">
<link rel="icon" type="image/png" sizes="192x192" href="icons/icon-192.png">
<link rel="apple-touch-icon" sizes="180x180" href="icons/apple-touch-icon.png">
<meta name="mobile-web-app-capable" content="yes">
<meta name="apple-mobile-web-app-capable" content="yes">
<meta name="apple-mobile-web-app-status-bar-style" content="black-translucent">
<meta name="apple-mobile-web-app-title" content="NOIZ">
<style>
:root{
  --bg:#fafafa;--card:#fff;--text:#111113;--muted:#6f7278;--line:#e6e6e8;
  --accent:#245bff;--accent-soft:rgba(36,91,255,.09);
  --shadow:0 1px 2px rgba(0,0,0,.04),0 8px 24px rgba(0,0,0,.05);
  --radius:18px;--wrap:min(1240px,100% - 40px);
}
@media(prefers-color-scheme:dark){
  :root{--bg:#0a0a0b;--card:#141416;--text:#f5f5f6;--muted:#a1a1aa;
    --line:#26262a;--accent:#6ea8ff;--accent-soft:rgba(110,168,255,.13);
    --shadow:0 1px 2px rgba(0,0,0,.4),0 10px 28px rgba(0,0,0,.35)}
}
*{box-sizing:border-box}
html{-webkit-text-size-adjust:100%;scroll-behavior:smooth}
body{margin:0;background:var(--bg);color:var(--text);line-height:1.6;
  font-family:-apple-system,BlinkMacSystemFont,"SF Pro Text","PingFang TC",
  "Microsoft JhengHei","Noto Sans TC",sans-serif;
  -webkit-font-smoothing:antialiased}
header,main,footer{width:var(--wrap);margin-inline:auto}
header{padding:44px 0 10px}
h1{margin:0;font-size:clamp(2.6rem,7vw,4.4rem);font-weight:850;
  letter-spacing:.14em;line-height:1}
h1::after{content:"";display:block;width:44px;height:5px;border-radius:99px;
  background:var(--accent);margin-top:16px}
.tagline{margin-top:16px;font-size:1.02rem;font-weight:600}
.sub{color:var(--muted);font-size:.86rem;margin-top:5px}
h2{font-size:1.18rem;font-weight:800;letter-spacing:.02em;margin:34px 0 14px}
.sticky-bar{position:sticky;top:0;z-index:20;background:var(--bg);
  border-bottom:1px solid var(--line);margin-top:22px}
.sticky-inner{width:var(--wrap);margin-inline:auto;display:flex;align-items:center;
  flex-wrap:wrap;gap:12px;padding:10px 0}
.verified-toggle{flex:none;display:inline-flex;align-items:center;gap:8px;
  min-height:40px;padding:7px 14px 7px 10px;border:1px solid var(--line);
  border-radius:999px;background:var(--card);cursor:pointer;
  font-size:.92rem;font-weight:700;user-select:none}
.verified-toggle input{appearance:none;-webkit-appearance:none;width:38px;height:22px;
  border-radius:999px;background:var(--line);position:relative;cursor:pointer;
  margin:0;transition:background .15s;flex:none}
.verified-toggle input::after{content:"";position:absolute;top:3px;left:3px;
  width:16px;height:16px;border-radius:50%;background:#fff;
  box-shadow:0 1px 3px rgba(0,0,0,.3);transition:left .15s}
.verified-toggle input:checked{background:var(--accent)}
.verified-toggle input:checked::after{left:19px}
.verified-toggle:has(input:checked){border-color:var(--accent);color:var(--accent)}
.search{flex:0 1 340px;min-width:180px;min-height:44px;padding:10px 18px;
  border:1px solid var(--line);border-radius:999px;background:var(--card);
  color:var(--text);font-size:1rem;outline:none;transition:border-color .15s,box-shadow .15s}
.search:focus{border-color:var(--accent);box-shadow:0 0 0 4px var(--accent-soft)}
nav{flex:1;min-width:0}
nav .tabs{display:flex;gap:8px;padding:2px 0;overflow-x:auto;
  scrollbar-width:none;-webkit-overflow-scrolling:touch}
nav .tabs::-webkit-scrollbar{display:none}
nav button{flex:none;min-height:40px;border:1px solid var(--line);
  background:var(--card);color:var(--text);border-radius:999px;
  padding:8px 16px;cursor:pointer;font-size:.95rem;font-weight:600;
  transition:background .15s,color .15s,border-color .15s}
nav button:hover{border-color:var(--accent);color:var(--accent)}
nav button.active{background:var(--text);color:var(--bg);border-color:var(--text)}
main{padding-bottom:56px}
.load-more{display:flex;flex-direction:column;align-items:center;gap:8px;
  margin:26px 0 6px}
.load-more button{min-height:48px;border:1px solid var(--line);
  background:var(--card);color:var(--text);border-radius:999px;
  padding:12px 34px;cursor:pointer;font-size:.98rem;font-weight:700;
  box-shadow:var(--shadow);transition:border-color .15s,color .15s,transform .15s}
.load-more button:hover{border-color:var(--accent);color:var(--accent);
  transform:translateY(-1px)}
.load-more .progress{color:var(--muted);font-size:.85rem}
#back-top{position:fixed;right:18px;bottom:calc(18px + env(safe-area-inset-bottom));
  z-index:30;min-height:48px;border:1px solid var(--line);border-radius:999px;
  background:var(--text);color:var(--bg);padding:12px 20px;cursor:pointer;
  font-size:.92rem;font-weight:700;box-shadow:0 10px 28px rgba(0,0,0,.22);
  opacity:0;pointer-events:none;transform:translateY(10px);
  transition:opacity .18s,transform .18s}
#back-top.show{opacity:1;pointer-events:auto;transform:none}
#back-top:hover{background:var(--accent);color:#fff}
#list,#pending{display:grid;grid-template-columns:1fr;gap:16px}
#breaking{display:grid;grid-template-columns:1fr;gap:16px}
.card{background:var(--card);border:1px solid var(--line);border-radius:var(--radius);
  padding:18px;display:flex;flex-direction:column;gap:8px;min-width:0;
  box-shadow:var(--shadow);transition:transform .16s,border-color .16s,box-shadow .16s}
.card:hover{transform:translateY(-2px);border-color:color-mix(in srgb,var(--accent) 45%,var(--line))}
.breaking{border-top:3px solid var(--accent)}
.card-body{display:contents}
.badge{display:inline-block;font-size:.72rem;font-weight:700;letter-spacing:.04em;
  border-radius:999px;padding:2px 9px;margin-right:8px;vertical-align:1px;
  background:var(--accent-soft);color:var(--accent)}
.b-auth{background:color-mix(in srgb,var(--muted) 14%,transparent);color:var(--muted)}
.b-pend{background:transparent;border:1px solid var(--line);color:var(--muted)}
.meta{color:var(--muted);font-size:.82rem}
.title{font-size:1.08rem;font-weight:750;line-height:1.45;letter-spacing:.01em}
.title-btn{background:none;border:0;padding:4px 0;margin:0;font:inherit;color:inherit;
  text-align:left;cursor:pointer;min-height:44px}
.title-btn:hover{color:var(--accent)}
.title-btn:focus-visible,.thumb-btn:focus-visible,button:focus-visible,
a:focus-visible{outline:2px solid var(--accent);outline-offset:2px}
.excerpt{color:var(--muted);font-size:.93rem;display:-webkit-box;
  -webkit-line-clamp:3;-webkit-box-orient:vertical;overflow:hidden}
.thumb-btn{order:-1;background:none;border:0;padding:0;cursor:pointer;width:100%}
.thumb{width:100%;aspect-ratio:16/9;object-fit:cover;border-radius:12px;
  display:block;background:var(--line)}
details{margin-top:auto;padding-top:6px}
summary{cursor:pointer;color:var(--muted);font-size:.88rem;font-weight:600;
  min-height:44px;display:flex;align-items:center}
summary:hover{color:var(--accent)}
.timeline{border-left:2px solid var(--line);margin:10px 0 4px 6px;padding-left:18px}
.timeline>div{margin:12px 0;position:relative}
.timeline>div::before{content:"";position:absolute;left:-24px;top:9px;width:8px;height:8px;
  border-radius:50%;background:var(--accent);box-shadow:0 0 0 3px var(--accent-soft)}
a{color:inherit}
footer{padding:22px 0 44px;color:var(--muted);font-size:.84rem;border-top:1px solid var(--line)}
.fact-summary{background:var(--bg);border:1px solid var(--line);
  border-left:3px solid var(--accent);border-radius:14px;padding:16px 20px;margin:18px 0}
.fact-summary h2{margin-top:0}
.fact-summary ul{margin:8px 0;padding-left:20px}
.fact-summary li{margin:8px 0}
.fact-note{color:var(--muted);font-size:.82rem;margin-top:12px}
.node-time{display:inline-block;font-weight:800;color:var(--accent);margin-right:8px;white-space:nowrap}
.node-time.unknown{color:var(--muted);font-weight:600}
.node-outlets{color:var(--muted);font-size:.85rem}
.report-line{color:var(--muted);font-size:.82rem;margin-top:20px;
  border-top:1px solid var(--line);padding-top:12px}
dialog#detail{border:1px solid var(--line);border-radius:22px;background:var(--card);
  color:var(--text);width:min(760px,92vw);max-width:760px;max-height:92dvh;
  padding:0;overflow:auto;box-shadow:0 24px 70px rgba(0,0,0,.28)}
dialog#detail::backdrop{background:rgba(0,0,0,.55);backdrop-filter:blur(4px)}
.detail-inner{padding:24px 28px 30px}
.detail-close{position:sticky;top:0;float:right;border:1px solid var(--line);
  background:var(--card);color:var(--text);border-radius:999px;width:44px;height:44px;
  font-size:1.05rem;cursor:pointer;z-index:2}
.detail-close:hover{border-color:var(--accent);color:var(--accent)}
.detail-img{width:100%;aspect-ratio:16/9;object-fit:cover;border-radius:14px;
  display:block;background:var(--line)}
.img-caption{color:var(--muted);font-size:.8rem;margin-top:7px}
.detail-title{font-size:clamp(1.35rem,3.4vw,1.8rem);font-weight:820;line-height:1.35;margin:12px 0 8px}
.detail-excerpt{margin:12px 0;white-space:pre-wrap}
.original{color:var(--muted);font-size:.9rem;border-left:3px solid var(--line);
  padding-left:12px;margin:12px 0}
.read-btn{display:inline-flex;align-items:center;min-height:50px;background:var(--accent);
  color:#fff;text-decoration:none;border-radius:999px;padding:12px 24px;
  font-weight:750;margin:18px 0 4px;transition:filter .15s,transform .15s}
.read-btn:hover{filter:brightness(1.08);transform:translateY(-1px)}
@media(min-width:700px){
  #list,#pending{grid-template-columns:repeat(2,minmax(0,1fr))}
  #breaking{grid-template-columns:repeat(2,minmax(0,1fr))}
}
@media(min-width:1120px){
  #list,#pending{grid-template-columns:repeat(3,minmax(0,1fr))}
  .card{padding:20px}
}
@media(max-width:640px){
  :root{--wrap:calc(100% - 28px);--radius:16px}
  header{padding-top:30px}
  .card{padding:16px}
  .title{font-size:1.05rem}
  .sticky-inner{gap:8px;padding:8px 0}
  .search{flex:1 1 100%;width:100%;min-height:42px;padding:9px 16px}
  nav button{min-height:38px;padding:7px 14px}
  .verified-toggle{min-height:38px;padding:6px 12px 6px 8px;font-size:.88rem}
  #back-top{right:14px;padding:11px 16px}
  dialog#detail{width:100vw;max-width:100vw;height:100dvh;max-height:100dvh;
    margin:0;border:0;border-radius:0}
  .detail-inner{padding:18px 18px calc(26px + env(safe-area-inset-bottom))}
  .read-btn{width:100%;justify-content:center}
}
@media(prefers-reduced-motion:reduce){
  *{transition:none!important;scroll-behavior:auto!important}
}
</style>
</head>
<body>
<header>
<h1>NOIZ</h1>
<div class="tagline">沒有噪音，只有事實。</div>
<div class="sub">經過交叉確認的新聞・最後更新 __GENERATED__（台北時間）・每 30 分鐘自動更新</div>
</header>
<div class="sticky-bar"><div class="sticky-inner">
<input class="search" id="q" type="search" placeholder="搜尋關鍵字或來源" aria-label="搜尋新聞">
<nav aria-label="新聞分類"><div class="tabs" id="tabs"></div></nav>
<label class="verified-toggle" title="只顯示多來源確認的新聞">
<input type="checkbox" id="verified-only"><span>只看已確認</span></label>
</div></div>
<main>
<section id="breaking-wrap"><h2>重要新聞快報</h2><div id="breaking"></div></section>
<h2 id="list-title">最新新聞</h2>
<div id="list">__INITIAL_CARDS__</div>
<div class="load-more" id="main-more">
  <button type="button" id="main-more-btn">載入更多</button>
  <span class="progress" id="main-progress" aria-live="polite"></span>
</div>
<details id="pending-wrap"><summary>待交叉確認（單一來源，尚未有其他媒體報導同一事件）</summary>
<div id="pending"></div>
<div class="load-more" id="pending-more">
  <button type="button" id="pending-more-btn">載入更多</button>
  <span class="progress" id="pending-progress" aria-live="polite"></span>
</div>
</details>
</main>
<button type="button" id="back-top" aria-label="回到頂部">↑ 回到頂部</button>
<footer>
<p>驗證方式：同一事件被兩個以上獨立媒體以不同報導刊出，標示為「多來源確認」；多家媒體標題完全相同（通常轉載同一通訊稿）標示為「多家刊載」，不算獨立交叉確認；僅中央社或 BBC 報導者標示為「單一權威來源」；其他單一來源收在「待交叉確認」，不混入主列表。快報只放 6 小時內、多來源確認的重要新聞。</p>
<p>簡體來源以 OpenCC 轉為繁體；英文來源為機器翻譯，譯文僅供參考，內容以原文為準，詳情頁會附原文標題。圖片由各來源 RSS 提供，版權屬原始媒體所有。</p>
<p>詳情頁的「完整事實摘要」由系統從原文抽取少量關鍵事實句整理而成並標示出處，不重製新聞全文；「事件發展脈絡」每個節點標示事件發生時間（相對時間以報導發布日換算為絕對日期），依事件時間排序，不是各家媒體的發布時間；沒有時間資訊的節點標示「時間未明」。內容版權屬各原始媒體所有，完整報導請點連結至原文閱讀。</p>
</footer>
<dialog id="detail" aria-label="新聞詳情"><div class="detail-inner" id="detail-body"></div></dialog>
<script>
const DATA = __DATA_JSON__;
const $ = id => document.getElementById(id);
const PAGE_SIZE = 24;
let category = "全部";
let shown = [];
let filteredMain = [], filteredPending = [];
let mainCount = PAGE_SIZE, pendingCount = PAGE_SIZE;
let verifiedOnly = false;
try{ verifiedOnly = localStorage.getItem("noiz-verified-only") === "1"; }catch(e){}
$("verified-only").checked = verifiedOnly;
function fmt(iso){ if(!iso) return ""; const d=new Date(iso);
  return d.toLocaleString("zh-TW",{timeZone:"Asia/Taipei",month:"numeric",day:"numeric",hour:"2-digit",minute:"2-digit",hour12:false}); }
function badge(level){ const cls = level==="多來源確認"?"b-multi":level==="待交叉確認"?"b-pend":"b-auth";
  return `<span class="badge ${cls}">${level}</span>`; }
function esc(s){ return (s||"").replace(/[&<>"']/g,c=>({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c])); }
function metaLine(s){
  const parts = [...new Set([s.region, s.category].filter(Boolean))];
  return esc(parts.join("・")) + "・" + fmt(s.latest);
}
function nodesHtml(s){
  const nodes = s.timeline_nodes || [];
  if(!nodes.length) return `<p class="meta">目前僅有單一時間點的報導，尚無後續發展。</p>`;
  return nodes.map(n=>`<div><span class="node-time${n.has_time?"":" unknown"}">${esc(n.time_label)}</span>${esc(n.text)}
    <span class="node-outlets">（${n.outlets.map(esc).join("、")}）</span></div>`).join("")
    + (s.timeline_note?`<p class="meta">${esc(s.timeline_note)}</p>`:"");
}
function reportLine(s){
  const parts = [...new Set(s.timeline.map(t=>`${esc(t.outlet)} ${fmt(t.time)}`))];
  return `<div class="report-line">報導來源：${parts.join("、")}</div>`;
}
function card(s, breaking){
  const idx = shown.push(s) - 1;
  const lead = s.timeline[s.timeline.length-1];
  const thumb = s.image ? `<button class="thumb-btn" data-open="${idx}" aria-label="查看詳情：${esc(s.title)}">
    <img class="thumb" src="${esc(s.image)}" alt="" loading="lazy" referrerpolicy="no-referrer"
      onerror="this.closest('.thumb-btn').remove()"></button>` : "";
  return `<article class="card${breaking?" breaking":""}">
    <div class="card-body">
    <div>${badge(s.level)}<span class="meta">${metaLine(s)}</span></div>
    <div class="title"><button class="title-btn" data-open="${idx}">${esc(s.title)}</button></div>
    <div class="meta">來源：${s.outlets.map(esc).join("、")}${s.translation_note?"・"+esc(s.translation_note):""}</div>
    ${lead.excerpt?`<div class="excerpt">${esc(lead.excerpt)}</div>`:""}
    <details><summary>事件脈絡（${(s.timeline_nodes||[]).length} 個節點）</summary><div class="timeline">${nodesHtml(s)}</div></details>
    </div>${thumb}
  </article>`;
}
function openDetail(s){
  const facts = s.fact_summary || [];
  const excerpts = [...new Set(s.timeline.map(t=>t.excerpt).filter(Boolean))].slice(0,2);
  const summaryHtml = facts.length ? `
    <section class="fact-summary"><h2>完整事實摘要</h2>
      <ul>${facts.map(f=>`<li>${esc(f.text)}<span class="node-outlets">（${esc(f.outlet)}）</span></li>`).join("")}</ul>
      <div class="fact-note">事實摘要由系統整理自下列來源，完整報導請見原文。</div>
    </section>` : `
    <section class="fact-summary"><h2>新聞摘要</h2>
      ${excerpts.map(e=>`<p class="detail-excerpt">${esc(e)}</p>`).join("")}
      <div class="fact-note">目前僅能取得來源提供的摘要，完整報導請見原文。</div>
    </section>`;
  $("detail-body").innerHTML = `
    <button class="detail-close" id="detail-close" aria-label="關閉詳情">✕</button>
    ${s.image?`<img class="detail-img" src="${esc(s.image)}" alt="" referrerpolicy="no-referrer"
      onerror="this.remove()">
      <div class="img-caption">圖片來源：${esc(s.image_outlet||s.lead_outlet)}</div>`:""}
    <div style="margin-top:12px">${badge(s.level)}<span class="meta">${metaLine(s)}</span></div>
    <h3 class="detail-title">${esc(s.title)}</h3>
    ${s.translation_note?`<div class="meta">${esc(s.translation_note)}${s.translation_note.includes("機器翻譯")?"，譯文僅供參考，以原文為準":""}</div>`:""}
    ${s.original_title?`<div class="original">原文標題：${esc(s.original_title)}</div>`:""}
    ${summaryHtml}
    <div class="meta">來源：${s.outlets.map(esc).join("、")}</div>
    <h2>事件發展脈絡</h2>
    <div class="timeline">${nodesHtml(s)}</div>
    <a class="read-btn" href="${esc(s.lead_link)}" target="_blank" rel="noopener">閱讀原文（${esc(s.lead_outlet)}）</a>
    ${reportLine(s)}`;
  const dlg = $("detail");
  if(!dlg.open) dlg.showModal();
  $("detail-close").addEventListener("click",()=>dlg.close());
  $("detail-close").focus();
}
document.addEventListener("click",e=>{
  const btn = e.target.closest("[data-open]");
  if(btn){ openDetail(shown[Number(btn.dataset.open)]); return; }
  const dlg = $("detail");
  if(e.target === dlg) dlg.close();
});
function updateMore(prefix, shownCount, total){
  const btn = $(prefix+"-more-btn"), prog = $(prefix+"-progress");
  if(!total){ btn.style.display="none"; prog.textContent=""; return; }
  if(shownCount >= total){
    btn.style.display = "none";
    prog.textContent = `已顯示全部 ${total} 則・已到底`;
  }else{
    btn.style.display = "";
    prog.textContent = `已顯示 ${shownCount} / 共 ${total} 則`;
  }
}
function render(){
  shown = [];
  mainCount = PAGE_SIZE;
  pendingCount = PAGE_SIZE;
  const q = $("q").value.trim();
  const match = s => (!verifiedOnly || s.level==="多來源確認")
    && (category==="全部"||s.category===category||s.region===category)
    && (!q || s.title.includes(q) || s.outlets.some(o=>o.includes(q))
      || (s.fact_summary||[]).some(f=>f.text.includes(q)||f.outlet.includes(q))
      || (s.timeline_nodes||[]).some(n=>n.text.includes(q)||n.outlets.some(o=>o.includes(q)))
      || s.timeline.some(t=>t.title.includes(q)||t.excerpt.includes(q)||t.outlet.includes(q)));
  const br = DATA.breaking.filter(match);
  const showBreaking = br.length && category==="全部" && !q;
  $("breaking-wrap").style.display = showBreaking ? "" : "none";
  $("breaking").innerHTML = showBreaking ? br.map(s=>card(s,true)).join("") : "";
  filteredMain = DATA.stories.filter(s=>s.level!=="待交叉確認" && match(s));
  filteredPending = DATA.stories.filter(s=>s.level==="待交叉確認" && match(s));
  $("pending-wrap").style.display = verifiedOnly ? "none" : "";
  $("list").innerHTML = filteredMain.length
    ? filteredMain.slice(0, mainCount).map(s=>card(s,false)).join("")
    : "<p class='meta'>" + (verifiedOnly
        ? "目前沒有符合條件的多來源確認新聞。"
        : "這個分類目前沒有符合條件的新聞。") + "</p>";
  $("pending").innerHTML = filteredPending.length
    ? filteredPending.slice(0, pendingCount).map(s=>card(s,false)).join("")
    : "<p class='meta'>目前沒有待交叉確認的新聞。</p>";
  updateMore("main", Math.min(mainCount, filteredMain.length), filteredMain.length);
  updateMore("pending", Math.min(pendingCount, filteredPending.length), filteredPending.length);
}
function loadMore(which){
  if(which === "main"){
    const next = filteredMain.slice(mainCount, mainCount + PAGE_SIZE);
    if(next.length) $("list").insertAdjacentHTML("beforeend",
      next.map(s=>card(s,false)).join(""));
    mainCount += next.length;
    updateMore("main", Math.min(mainCount, filteredMain.length), filteredMain.length);
  }else{
    const next = filteredPending.slice(pendingCount, pendingCount + PAGE_SIZE);
    if(next.length) $("pending").insertAdjacentHTML("beforeend",
      next.map(s=>card(s,false)).join(""));
    pendingCount += next.length;
    updateMore("pending", Math.min(pendingCount, filteredPending.length), filteredPending.length);
  }
}
$("main-more-btn").addEventListener("click",()=>loadMore("main"));
$("pending-more-btn").addEventListener("click",()=>loadMore("pending"));
const backTop = $("back-top");
function toggleBackTop(){
  backTop.classList.toggle("show", window.scrollY > window.innerHeight);
}
window.addEventListener("scroll", toggleBackTop, {passive:true});
toggleBackTop();
backTop.addEventListener("click",()=>{
  const reduce = window.matchMedia("(prefers-reduced-motion: reduce)").matches;
  window.scrollTo({top:0, behavior: reduce ? "auto" : "smooth"});
});
$("tabs").innerHTML = DATA.categories.map(c=>
  `<button data-c="${c}" class="${c===category?"active":""}">${c}</button>`).join("");
$("tabs").addEventListener("click",e=>{ const b=e.target.closest("button"); if(!b) return;
  category=b.dataset.c;
  document.querySelectorAll("#tabs button").forEach(x=>x.classList.toggle("active",x.dataset.c===category));
  render(); });
$("q").addEventListener("input",render);
$("verified-only").addEventListener("change",e=>{
  verifiedOnly = e.target.checked;
  try{ localStorage.setItem("noiz-verified-only", verifiedOnly ? "1" : "0"); }catch(err){}
  render();
});
render();
if("serviceWorker" in navigator){
  window.addEventListener("load",()=>{
    navigator.serviceWorker.register("sw.js").catch(()=>{});
  });
}
</script>
</body>
</html>
"""


if __name__ == "__main__":
    sys.exit(main())
