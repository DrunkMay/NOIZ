#!/usr/bin/env python3
"""
NOIZ 驗證新聞網站產生器。

流程：抓取白名單 RSS -> 簡體／英文翻譯為繁體中文 -> 清理標題
      -> 跨媒體分組 -> 標示驗證等級 -> 產生 dist/index.html 與 dist/data.json

翻譯套件（OpenCC、ctranslate2/sentencepiece、deep-translator）皆為選用：
未安裝或服務失敗時自動退回原文，不中斷更新。
版權原則：只保存／顯示 RSS 提供的標題、短摘要、來源、時間、圖片網址與
原文連結，不抓取、不重製新聞全文。圖片直接引用來源 feed 提供的網址。
"""
import html
import json
import re
import sys
import time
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
            "excerpt": excerpt[:400],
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
        if len(art["excerpt"]) > 400:
            art["excerpt"] = art["excerpt"][:400].rstrip() + "…"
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
        "timeline": [
            {
                "time": a["published"],
                "outlet": a["outlet"],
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
.card{background:var(--card);border:1px solid var(--line);border-radius:12px;padding:14px 16px;margin:10px 0;display:flex;gap:14px}
.card-body{flex:1;min-width:0}
.breaking{border-left:4px solid var(--accent)}
.badge{display:inline-block;font-size:.78rem;border-radius:6px;padding:1px 8px;margin-right:6px;vertical-align:1px}
.b-multi{background:var(--ok);color:#fff}.b-auth{background:var(--warn);color:#fff}.b-pend{background:var(--pending);color:#fff}
.meta{color:var(--muted);font-size:.85rem;margin-top:4px}
.title{font-size:1.08rem;font-weight:600;margin:2px 0}
.title-btn{background:none;border:0;padding:0;margin:0;font:inherit;color:inherit;text-align:left;cursor:pointer}
.title-btn:hover{text-decoration:underline}
.title-btn:focus-visible,.thumb-btn:focus-visible,button:focus-visible,a:focus-visible{outline:2px solid var(--accent);outline-offset:2px}
.excerpt{color:var(--muted);font-size:.93rem;margin-top:6px;display:-webkit-box;-webkit-line-clamp:3;-webkit-box-orient:vertical;overflow:hidden}
.thumb-btn{background:none;border:0;padding:0;cursor:pointer;flex:none;align-self:flex-start}
.thumb{width:128px;height:86px;object-fit:cover;border-radius:8px;display:block;background:var(--line)}
@media(max-width:560px){.thumb{width:96px;height:72px}}
details{margin-top:8px}summary{cursor:pointer;color:var(--muted);font-size:.9rem}
.timeline{border-left:2px solid var(--line);margin:10px 0 4px 6px;padding-left:16px}
.timeline div{margin:10px 0;position:relative}
.timeline div::before{content:"";position:absolute;left:-21px;top:7px;width:8px;height:8px;border-radius:50%;background:var(--muted)}
a{color:inherit}
footer{max-width:860px;margin:auto;padding:16px;color:var(--muted);font-size:.85rem;border-top:1px solid var(--line)}
.search{width:100%;padding:10px 14px;border:1px solid var(--line);border-radius:10px;background:var(--card);color:var(--text);font-size:1rem;margin-top:12px}
dialog#detail{border:1px solid var(--line);border-radius:16px;background:var(--card);color:var(--text);max-width:min(680px,94vw);width:100%;max-height:92dvh;padding:0;overflow:auto}
dialog#detail::backdrop{background:rgba(0,0,0,.55)}
.detail-inner{padding:20px 22px 26px}
.detail-close{position:sticky;top:0;float:right;border:1px solid var(--line);background:var(--card);color:var(--text);border-radius:999px;width:36px;height:36px;font-size:1.05rem;cursor:pointer;z-index:2}
.detail-img{width:100%;max-height:360px;object-fit:cover;border-radius:12px;display:block;background:var(--line)}
.img-caption{color:var(--muted);font-size:.8rem;margin-top:6px}
.detail-title{font-size:1.35rem;line-height:1.4;margin:10px 0 6px}
.detail-excerpt{margin:12px 0;white-space:pre-wrap}
.original{color:var(--muted);font-size:.9rem;border-left:3px solid var(--line);padding-left:10px;margin:10px 0}
.read-btn{display:inline-block;background:var(--text);color:var(--bg);text-decoration:none;border-radius:999px;padding:10px 20px;font-weight:600;margin:14px 0 4px}
</style>
</head>
<body>
<header>
<h1>NOIZ</h1>
<div class="sub">沒有噪音，只有事實。只放經過交叉確認的新聞，標題據實描述、不帶主觀色彩；每則附來源與原文連結。點標題或圖片可查看詳情。</div>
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
<p>簡體來源以 OpenCC 轉為繁體；英文來源為機器翻譯，譯文僅供參考，內容以原文為準，詳情頁會附原文標題。圖片由各來源 RSS 提供，版權屬原始媒體所有。</p>
<p>本站僅顯示 RSS 提供的標題、短摘要、圖片與原文連結，內容版權屬各原始媒體所有，完整報導請點連結至原文閱讀。</p>
</footer>
<dialog id="detail" aria-label="新聞詳情"><div class="detail-inner" id="detail-body"></div></dialog>
<script>
const DATA = __DATA_JSON__;
const $ = id => document.getElementById(id);
let category = "全部";
let shown = [];
function fmt(iso){ if(!iso) return ""; const d=new Date(iso);
  return d.toLocaleString("zh-TW",{timeZone:"Asia/Taipei",month:"numeric",day:"numeric",hour:"2-digit",minute:"2-digit",hour12:false}); }
function badge(level){ const cls = level==="多來源確認"?"b-multi":level==="待交叉確認"?"b-pend":"b-auth";
  return `<span class="badge ${cls}">${level}</span>`; }
function esc(s){ return (s||"").replace(/[&<>"']/g,c=>({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c])); }
function timelineHtml(s){
  return s.timeline.map(t=>`<div><div class="meta">${fmt(t.time)}・${esc(t.outlet)}${t.translation_note?"・"+esc(t.translation_note):""}</div>
    <a href="${esc(t.link)}" target="_blank" rel="noopener">${esc(t.title)}</a>
    ${t.original_title?`<div class="original">原文標題：${esc(t.original_title)}</div>`:""}
    ${t.excerpt?`<div class="excerpt" style="-webkit-line-clamp:unset">${esc(t.excerpt)}</div>`:""}</div>`).join("");
}
function card(s, breaking){
  const idx = shown.push(s) - 1;
  const lead = s.timeline[s.timeline.length-1];
  const thumb = s.image ? `<button class="thumb-btn" data-open="${idx}" aria-label="查看詳情：${esc(s.title)}">
    <img class="thumb" src="${esc(s.image)}" alt="" loading="lazy" referrerpolicy="no-referrer"
      onerror="this.closest('.thumb-btn').remove()"></button>` : "";
  return `<article class="card${breaking?" breaking":""}">
    <div class="card-body">
    <div>${badge(s.level)}<span class="meta">${esc(s.region)}・${esc(s.category)}・${fmt(s.latest)}</span></div>
    <div class="title"><button class="title-btn" data-open="${idx}">${esc(s.title)}</button></div>
    <div class="meta">來源：${s.outlets.map(esc).join("、")}${s.translation_note?"・"+esc(s.translation_note):""}</div>
    ${lead.excerpt?`<div class="excerpt">${esc(lead.excerpt)}</div>`:""}
    <details><summary>時間線（${s.timeline.length} 則報導）</summary><div class="timeline">${timelineHtml(s)}</div></details>
    </div>${thumb}
  </article>`;
}
function openDetail(s){
  const excerpts = [...new Set(s.timeline.map(t=>t.excerpt).filter(Boolean))];
  $("detail-body").innerHTML = `
    <button class="detail-close" id="detail-close" aria-label="關閉詳情">✕</button>
    ${s.image?`<img class="detail-img" src="${esc(s.image)}" alt="" referrerpolicy="no-referrer"
      onerror="this.remove()">
      <div class="img-caption">圖片來源：${esc(s.image_outlet||s.lead_outlet)}</div>`:""}
    <div style="margin-top:12px">${badge(s.level)}<span class="meta">${esc(s.region)}・${esc(s.category)}・${fmt(s.latest)}</span></div>
    <h3 class="detail-title">${esc(s.title)}</h3>
    ${s.translation_note?`<div class="meta">${esc(s.translation_note)}${s.translation_note.includes("機器翻譯")?"，譯文僅供參考，以原文為準":""}</div>`:""}
    ${s.original_title?`<div class="original">原文標題：${esc(s.original_title)}</div>`:""}
    <div class="meta">來源：${s.outlets.map(esc).join("、")}</div>
    ${excerpts.map(e=>`<p class="detail-excerpt">${esc(e)}</p>`).join("")}
    <a class="read-btn" href="${esc(s.lead_link)}" target="_blank" rel="noopener">閱讀原文（${esc(s.lead_outlet)}）</a>
    <h2>時間線（${s.timeline.length} 則報導）</h2>
    <div class="timeline">${timelineHtml(s)}</div>`;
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
function render(){
  shown = [];
  const q = $("q").value.trim();
  const match = s => (category==="全部"||s.category===category||s.region===category)
    && (!q || s.title.includes(q) || s.timeline.some(t=>t.title.includes(q)||t.excerpt.includes(q)));
  const br = DATA.breaking.filter(match);
  const showBreaking = br.length && category==="全部" && !q;
  $("breaking-wrap").style.display = showBreaking ? "" : "none";
  $("breaking").innerHTML = showBreaking ? br.map(s=>card(s,true)).join("") : "";
  const main = DATA.stories.filter(s=>s.level!=="待交叉確認" && match(s));
  const pending = DATA.stories.filter(s=>s.level==="待交叉確認" && match(s));
  $("list").innerHTML = main.length ? main.map(s=>card(s,false)).join("") : "<p class='meta'>這個分類目前沒有符合條件的新聞。</p>";
  $("pending").innerHTML = pending.length ? pending.map(s=>card(s,false)).join("") : "<p class='meta'>目前沒有待交叉確認的新聞。</p>";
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
