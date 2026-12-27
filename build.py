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
import urllib.parse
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

# family 用來判斷「獨立來源」：同一官方媒體體系（如中國官方媒體
# 新華社／人民日報／央視／環球時報）共用同一 family，不單獨構成
# 多來源確認。origin 為來源性質標示（如「中國官方媒體」「中國媒體」），
# 會顯示在來源清單與透明度頁；一般來源留空。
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
    {"outlet": "中央社", "family": "CNA", "authoritative": True, "category": "台灣", "region": "台灣", "url": "https://feeds.feedburner.com/rsscna/lifehealth"},  # 生活健康混合 feed，預設不標健康，由標題關鍵字決定主題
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
    {"outlet": "自由時報", "family": "LTN", "authoritative": False, "category": "娛樂", "region": "台灣", "url": "https://news.ltn.com.tw/rss/entertainment.xml"},
    # BBC 中文（繁體）/ BBC 英文（翻譯）/ DW 中文（簡體，轉繁體）/ 央廣 / 公視
    {"outlet": "BBC中文", "family": "BBC", "authoritative": True, "category": "國際", "region": "國際", "url": "https://feeds.bbci.co.uk/zhongwen/trad/rss.xml"},
    {"outlet": "BBC", "family": "BBC", "authoritative": True, "category": "國際", "region": "國際", "lang": "en", "url": "https://feeds.bbci.co.uk/news/world/rss.xml"},
    {"outlet": "DW中文", "family": "DW", "authoritative": False, "category": "國際", "region": "國際", "lang": "zh-Hans", "url": "https://rss.dw.com/xml/rss-chi-all"},
    {"outlet": "央廣 Rti", "family": "RTI", "authoritative": False, "category": "台灣", "region": "台灣", "url": "https://www.rti.org.tw/rss"},
    {"outlet": "公視新聞", "family": "PTS", "authoritative": False, "category": "台灣", "region": "台灣", "url": "https://news.pts.org.tw/xml/newsfeed.xml"},
    # ETtoday（feedburner 分發，比照中央社官方 RSS 服務頁模式）
    {"outlet": "ETtoday", "family": "ETTODAY", "authoritative": False, "category": "台灣", "region": "台灣", "url": "https://feeds.feedburner.com/ettoday/realtime"},
    {"outlet": "ETtoday", "family": "ETTODAY", "authoritative": False, "category": "娛樂", "region": "台灣", "url": "https://feeds.feedburner.com/ettoday/star"},
    # Yahoo奇摩新聞（聚合平台，多轉載各媒體；僅取綜合 feed 避免重複）
    {"outlet": "Yahoo奇摩新聞", "family": "YAHOO", "authoritative": False, "origin": "聚合平台", "category": "台灣", "region": "台灣", "url": "https://tw.news.yahoo.com/rss"},
    # 中國官方媒體：同一官方體系共用 family=CN_STATE，不單獨構成
    # 多來源確認；單一來源比照一般單一來源（待交叉確認）。
    # 新華社/人民日報/環球時報/澎湃/財新/中新網中文查無可用官方
    # feed（斷線、停更或付費），故以 CGTN 與中新社英文版 ECNS 為代表。
    {"outlet": "CGTN", "family": "CN_STATE", "authoritative": False, "origin": "中國官方媒體", "category": "兩岸", "region": "兩岸", "lang": "en", "url": "https://www.cgtn.com/subscribe/rss/section/china.xml"},
    {"outlet": "CGTN", "family": "CN_STATE", "authoritative": False, "origin": "中國官方媒體", "category": "國際", "region": "國際", "lang": "en", "url": "https://www.cgtn.com/subscribe/rss/section/world.xml"},
    {"outlet": "中新社 ECNS", "family": "CN_STATE", "authoritative": False, "origin": "中國官方媒體", "category": "兩岸", "region": "兩岸", "lang": "en", "url": "https://www.ecns.cn/rss/rss.xml"},
    # 國際媒體（英文，機器翻譯）
    {"outlet": "半島電視台", "family": "ALJAZEERA", "authoritative": False, "category": "國際", "region": "國際", "lang": "en", "url": "https://www.aljazeera.com/xml/rss/all.xml"},
    {"outlet": "衛報", "family": "GUARDIAN", "authoritative": False, "category": "國際", "region": "國際", "lang": "en", "url": "https://www.theguardian.com/world/rss"},
    # 豬包小花園（專屬分類）：恐怖小說上架資訊、書評與社群分享。
    # 只用公開合法來源：PTT 官方 Atom feed（ptt.cc/atom/<看板>.xml）
    # 與出版社官方部落格 RSS。IG/FB 公開貼文在靜態建置環境無法合法
    # 穩定抓取（需登入／API 權限），改在分類頁放專頁連結入口。
    # 花園內容不進每日精選、快報與新聞主列表，驗證標示為來源性質
    # （社群分享／出版社資訊），不冒充新聞交叉確認。
    {"outlet": "PTT marvel 恐怖板", "family": "PTT_MARVEL", "authoritative": False, "origin": "社群分享", "category": "豬包小花園", "region": "台灣", "garden": True, "garden_level": "社群分享", "max_age_hours": 24 * 60, "limit": 25, "url": "https://www.ptt.cc/atom/marvel.xml"},
    {"outlet": "PTT Book 書籍板", "family": "PTT_BOOK", "authoritative": False, "origin": "社群分享", "category": "豬包小花園", "region": "台灣", "garden": True, "garden_level": "社群分享", "max_age_hours": 24 * 90, "limit": 25, "filter_keywords": ["恐怖", "靈異", "怪談", "驚悚", "克蘇魯", "都市傳說", "殘穢", "鬼談", "笭菁", "小野不由美", "三津田信三", "背筋", "恠", "凶宅", "鬼故事"], "url": "https://www.ptt.cc/atom/Book.xml"},
    {"outlet": "獨步文化", "family": "APEXPRESS", "authoritative": False, "origin": "出版社新書", "category": "豬包小花園", "region": "台灣", "garden": True, "garden_level": "出版社資訊", "max_age_hours": 24 * 365 * 3, "limit": 10, "url": "https://apexpress.blog66.fc2.com/?xml&category=58"},
]

CATEGORIES = ["全部", "台灣", "國際", "兩岸", "政治", "經濟", "社會", "科技", "健康", "天氣災害", "體育", "文化", "娛樂", "豬包小花園"]
GARDEN_CATEGORY = "豬包小花園"

# 分類專屬色：卡片頂部色條、分類圓點/標籤、無圖佔位色塊共用。
# 飽和度刻意壓低，深/淺模式都靠 color-mix 與文字色混合保對比，不刺眼。
CATEGORY_COLORS = {
    "台灣": "#4a7a64", "國際": "#4a6396", "兩岸": "#6a5f8a",
    "政治": "#96605c", "經濟": "#8a7440", "社會": "#96704e",
    "科技": "#4e7d86", "健康": "#96687c", "天氣災害": "#55688c",
    "體育": "#5d7d52", "文化": "#7d5f86", "娛樂": "#8f6274",
    "豬包小花園": "#d99a2b",
}


def category_color(story):
    """卡片主色：優先用分類色，其次地區色，最後品牌藍。"""
    return (CATEGORY_COLORS.get(story.get("category"))
            or CATEGORY_COLORS.get(story.get("region")) or "#245bff")


def category_label(story):
    return story.get("category") or story.get("region") or "新聞"


# 無圖佔位（編輯風欄目封面）：分類英文小字與專屬線條圖示（inline SVG，
# viewBox 64×64、stroke=currentColor）。純 CSS/SVG，不用外部圖片與來源 logo。
CATEGORY_EN = {
    "台灣": "TAIWAN", "國際": "WORLD", "兩岸": "CROSS-STRAIT",
    "政治": "POLITICS", "經濟": "ECONOMY", "社會": "SOCIETY",
    "科技": "TECHNOLOGY", "健康": "HEALTH", "天氣災害": "WEATHER",
    "體育": "SPORTS", "文化": "CULTURE", "娛樂": "ENTERTAINMENT",
    "豬包小花園": "HONEY GARDEN",
    "新聞": "NEWS",
}
CATEGORY_ICONS = {
    # 台灣島形輪廓＋海浪
    "台灣": ('<path d="M35 5c4 4 6 10 5 16 3 6 1 14-3 20-3 6-6 12-10 17'
             '-2-6-3-12-1-18-3-6-1-14 2-20 2-6 4-11 7-15Z"/>'
             '<path d="M8 50q4-4 8 0t8 0M6 57q4-4 8 0t8 0"/>'),
    # 地球經緯線
    "國際": ('<circle cx="32" cy="32" r="24"/>'
             '<ellipse cx="32" cy="32" rx="11" ry="24"/>'
             '<path d="M8 32h48M13.5 19h37M13.5 45h37"/>'),
    # 兩岸相對＋橋
    "兩岸": ('<path d="M11 7c8 13 8 37 0 50M53 7c-8 13-8 37 0 50"/>'
             '<path d="M19 30h26M24 30v6M32 30v6M40 30v6"/>'
             '<path d="M21 47q5.5-4 11 0t11 0"/>'),
    # 議事堂圓頂＋柱列
    "政治": ('<path d="M32 8v7M20 29a12 12 0 0 1 24 0"/>'
             '<path d="M13 29h38M18 36v12M27 36v12M37 36v12M46 36v12"/>'
             '<path d="M14 48h36M10 55h44"/>'),
    # 長條圖＋趨勢線
    "經濟": ('<path d="M10 7v46h46"/>'
             '<path d="M19 53V39M29 53V31M39 53V35M49 53V23"/>'
             '<path d="M16 33l11-8 8 5 14-15M42 15h7v7"/>'),
    # 人群
    "社會": ('<circle cx="32" cy="19" r="7"/><circle cx="15" cy="25" r="5"/>'
             '<circle cx="49" cy="25" r="5"/>'
             '<path d="M19 53a13 11 0 0 1 26 0M5 48a10 8 0 0 1 13-7'
             'M59 48a10 8 0 0 0-13-7"/>'),
    # 晶片
    "科技": ('<rect x="20" y="20" width="24" height="24" rx="3"/>'
             '<rect x="27.5" y="27.5" width="9" height="9" rx="1.5"/>'
             '<path d="M26 20V9M32 20V9M38 20V9M26 55V44M32 55V44M38 55V44'
             'M20 26H9M20 32H9M20 38H9M55 26H44M55 32H44M55 38H44"/>'),
    # 醫療十字＋圓
    "健康": ('<circle cx="32" cy="32" r="24"/>'
             '<path d="M32 19v26M19 32h26"/>'),
    # 雲＋雨＋閃電
    "天氣災害": ('<path d="M20 42a10 10 0 0 1-1-20 14 14 0 0 1 27 3'
                 ' 9 9 0 0 1-2 17Z"/>'
                 '<path d="M22 49l-2 6M32 49l-2 6M43 46l-6 9h6l-4 7"/>'),
    # 獎盃
    "體育": ('<path d="M22 9h20v13a10 10 0 0 1-20 0Z"/>'
             '<path d="M22 13H13a9 9 0 0 0 10 10M42 13h9a9 9 0 0 1-10 10"/>'
             '<path d="M32 32v9M24 50h16M27 41h10l1.5 9h-13Z"/>'),
    # 攤開的書
    "文化": ('<path d="M32 16c-6-5-14-6-20-4v38c6-2 14-1 20 4'
             ' 6-5 14-6 20-4V12c-6-2-14-1-20 4ZM32 16v38"/>'
             '<path d="M17 20c4-1 8 0 11 2M36 22c3-2 7-3 11-2"/>'),
    # 場記板＋播放鍵
    "娛樂": ('<path d="M13 25h38v26a2 2 0 0 1-2 2H15a2 2 0 0 1-2-2Z"/>'
             '<path d="M13 25l3.5-11h38L51 25"/>'
             '<path d="M23 15l5 9M35 14.5l5 9.5M47 14.5l4 8"/>'
             '<path d="M28 32l11 6.5L28 45Z"/>'),
    # 小花園：原創蜂蜜罐＋蜜蜂＋小花（蜂蜜森林風，不用任何角色圖像）
    "豬包小花園": ('<path d="M22 26h20l3 26a4 4 0 0 1-4 4H23a4 4 0 0 1-4-4Z"/>'
             '<path d="M20 26c0-4 5-6 12-6s12 2 12 6c-4 3-8 1-12 3'
             '-4-2-8 0-12-3Z"/>'
             '<path d="M27 38c3 2 7 2 10 0M28 47h8"/>'
             '<circle cx="47" cy="16" r="5"/>'
             '<path d="M44 12c-4-5-10-5-12-1 3 3 8 3 12 1Z'
             'M50 12c4-5 10-5 12-1-3 3-8 3-12 1Z"/>'
             '<path d="M44.5 14.5v3M49.5 14.5v3"/>'
             '<circle cx="13" cy="44" r="3.2"/>'
             '<path d="M13 48v8M13 52c-4 0-7-3-7-7 4 0 7 3 7 7Z"/>'),
    # 報紙（ fallback ）
    "新聞": ('<rect x="11" y="13" width="35" height="39" rx="2"/>'
             '<path d="M46 21h6v27a4 4 0 0 1-4 4"/>'
             '<path d="M17 21h15M17 28h23M17 35h23M17 42h14"/>'),
}
_PH_ANGLES = (128, 150, 110, 164)


def _ph_variant(story_id):
    """依新聞 id 決定佔位變化（漸層角度/圖示位置/紋理偏移），同分類不整排相同。
    JS 端 placeholderHtml 用同一演算法，初始卡片與動態卡片一致。"""
    seed = sum((i + 1) * ord(c) for i, c in enumerate(str(story_id or "")))
    return seed % 4, (seed * 7) % 14


# 事件脈絡展開按鈕圖示：豎線＋三個節點（實心/空心/實心）＋右側短線，
# 與 JS 端 card() 內的同名 SVG 保持一致。
TIMELINE_ICON = (
    '<svg class="tl-icon" viewBox="0 0 16 16" fill="none" '
    'stroke="currentColor" stroke-width="1.5" stroke-linecap="round" '
    'aria-hidden="true"><path d="M4.5 2v12"/>'
    '<circle cx="4.5" cy="3.2" r="1.7" fill="currentColor" stroke="none"/>'
    '<circle cx="4.5" cy="8" r="1.45"/>'
    '<circle cx="4.5" cy="12.8" r="1.7" fill="currentColor" stroke="none"/>'
    '<path d="M8.5 3.2h5M8.5 8h3.6M8.5 12.8h5"/></svg>')


def placeholder_html(story):
    """無圖卡片的編輯風佔位：分類圖示＋圓點紋理＋同心圓環＋欄目封面排版。"""
    label = category_label(story)
    icon = CATEGORY_ICONS.get(label, CATEGORY_ICONS["新聞"])
    en = CATEGORY_EN.get(label, "NEWS")
    variant, tex = _ph_variant(story.get("id"))
    return (
        f'<span class="thumb-ph ph-v{variant}" aria-hidden="true" '
        f'style="--ph-angle:{_PH_ANGLES[variant]}deg;--ph-tex:{tex}px">'
        f'<span class="thumb-ph-frame"></span>'
        f'<span class="thumb-ph-ring"></span>'
        f'<svg class="thumb-ph-icon" viewBox="0 0 64 64" fill="none" '
        f'stroke="currentColor" stroke-width="1.6" stroke-linecap="round" '
        f'stroke-linejoin="round">{icon}</svg>'
        f'<span class="thumb-ph-top"><span class="thumb-ph-brand">NOIZ</span>'
        f'<span class="thumb-ph-issue">FACTS ONLY</span></span>'
        f'<span class="thumb-ph-cat">{html.escape(label)}</span>'
        f'<span class="thumb-ph-foot"><span class="thumb-ph-en">{en}</span>'
        f'<span class="thumb-ph-line"></span></span></span>')


# 關鍵字覆寫分類：標題強關鍵字優先於來源 feed 預設分類。
# 順序即優先序（天氣災害最先，避免「大雪航班受影響」被其他類別搶走）。
# 健康只限醫療/疾病/疫情等真正健康主題，不用「醫院」等過寬詞
# （事故送醫不是健康新聞）。摘要只輔助天氣災害與兩岸，避免內文
# 偶然提及造成誤分類。
KEYWORD_CATEGORIES = [
    ("天氣災害", ["颱風", "地震", "豪雨", "大雨特報", "洪水", "淹水",
                  "土石流", "寒流", "熱浪", "野火", "海嘯", "大雪", "暴雪",
                  "風雪", "降雪", "氣象署", "中央氣象", "航班取消",
                  "機場關閉", "跑道關閉", "停飛", "交通癱瘓", "列車停駛",
                  "電車停駛"]),
    ("健康", ["疫情", "病毒", "疫苗", "流感", "登革熱", "衛福部", "疾管署",
              "食藥署", "癌症", "食安", "藥證", "藥物", "疾病", "感染",
              "確診", "病例", "醫療", "健保", "長照", "營養", "心理健康",
              "公共衛生"]),
    ("體育", ["棒球", "籃球", "足球", "網球", "羽球", "桌球", "奧運",
              "選手", "球員", "聯賽", "冠軍賽", "完投", "全壘打"]),
    ("娛樂", ["電影", "票房", "演唱會", "專輯", "歌手", "演員", "影集",
              "戲劇", "金曲獎", "金馬獎", "金鐘獎", "頒獎典禮", "巡演",
              "綜藝節目", "動漫", "遊戲發售", "新遊戲", "新歌", "單曲",
              "影展", "首映", "上映", "樂團", "偶像團體", "影視", "票房紀錄",
              "奧斯卡", "葛萊美", "艾美獎", "影后", "影帝", "歌后", "歌王"]),
    ("科技", ["半導體", "晶片", "人工智慧", "AI", "台積電", "輝達",
              "NVIDIA", "資安", "太空", "衛星", "機器人", "電動車",
              "太陽能", "鋰電池", "輸入法", "倉頡", "中文電腦",
              "駭客", "遭駭", "異常存取", "資訊系統", "軟體", "程式設計"]),
    ("經濟", ["台股", "股市", "匯率", "央行", "通膨", "GDP", "關稅",
              "貿易", "出口", "房價", "物價", "薪資", "就業", "訂單"]),
    ("文化", ["展覽", "音樂會", "博物館", "書展",
              "攝影記者", "文學", "藝術節", "美術館", "交響樂團"]),
    ("政治", ["總統", "立法院", "行政院", "選舉", "罷免", "議員",
              "政黨", "內閣", "法案", "修法", "跑票", "除名", "市長",
              "縣長", "訪美", "軍艦", "海巡署", "AIT", "美國在台協會",
              "外交部", "駐美", "訪日", "出訪"]),
    ("社會", ["交通事故", "車禍", "出軌", "壅塞", "車潮", "台鐵", "高鐵",
              "捷運", "國道", "偷拍", "航警", "逮捕", "起訴", "判決",
              "火災", "飼主", "接駁", "單線雙向", "恢復通車",
              "從母姓", "從父姓", "戶政", "戶籍", "姓氏", "新生兒",
              "出生嬰兒", "結婚登記", "離婚登記", "人口統計", "高齡化",
              "少子化", "詐騙", "毒品", "通緝犯"]),
    ("兩岸", ["中國", "北京", "解放軍", "台海", "陸委會", "國台辦",
              "香港"]),
]
# 地區標示規則：地區＝主要影響與報導角度（來源 feed 地區為準），
# 分類＝新聞主題。標題出現外國地名且無台灣影響線索時，地區改標
# 國際（如北海道大雪交通癱瘓）；有國籍航空/台籍旅客等台灣影響
# 線索時保留台灣（如北海道大雪部分國籍航空航班受影響＝台灣・天氣災害）。
_FOREIGN_PLACES = ["日本", "北海道", "東京", "韓國", "首爾", "美國", "英國",
                   "法國", "德國", "歐洲", "澳洲", "泰國", "越南", "菲律賓",
                   "印度", "俄羅斯", "烏克蘭", "以色列", "加薩", "加拿大",
                   "墨西哥", "巴西", "印尼", "馬來西亞", "新加坡", "美軍",
                   "古巴", "俄羅斯", "海參崴"]
_TAIWAN_IMPACT = ["台灣", "台籍", "國籍航空", "華航", "長榮", "星宇",
                  "台商", "台北", "桃園", "高雄"]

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

# ---------- 翻譯品質：正規化、專名、完整性檢查 ----------
# 引擎優先序：快取 -> Google（降速重試）-> MyMemory（額度小，只救
# 標題等短句）-> Argos 離線（最後手段）。全部免費、無金鑰。
TRANSLATION_STATS = {"cache": 0, "google": 0, "mymemory": 0, "argos": 0,
                     "failed": 0, "suspect_rejected": 0, "retranslated": 0}
_MYMEMORY_BUDGET = {"remaining": 4500}  # 匿名 5000 字/日，留餘裕
_GLOSSARY = [
    ("Sheikh Hasina", "謝赫·哈西娜"), ("Donald Trump", "川普"),
    ("Joe Biden", "拜登"), ("Xi Jinping", "習近平"),
    ("Vladimir Putin", "普丁"), ("Volodymyr Zelenskyy", "澤倫斯基"),
    ("Volodymyr Zelensky", "澤倫斯基"),
    ("Benjamin Netanyahu", "納坦雅胡"), ("Narendra Modi", "莫迪"),
    ("Keir Starmer", "施凱爾"), ("Emmanuel Macron", "馬克宏"),
    ("Friedrich Merz", "梅爾茨"), ("Bangladesh", "孟加拉"),
    ("Kyiv", "基輔"), ("Gaza", "加薩"), ("Kremlin", "克里姆林宮"),
    ("White House", "白宮"), ("Downing Street", "唐寧街"),
    ("Hong Kong", "香港"), ("Taipei", "台北"), ("Beijing", "北京"),
    ("Washington", "華盛頓"), ("London", "倫敦"), ("Paris", "巴黎"),
    ("Berlin", "柏林"), ("Moscow", "莫斯科"), ("Tokyo", "東京"),
    ("Seoul", "首爾"), ("Ukraine", "烏克蘭"), ("Israel", "以色列"),
    ("Zelensky", "澤倫斯基"), ("Trump", "川普"), ("Hasina", "哈西娜"),
    ("Netanyahu", "納坦雅胡"), ("Putin", "普丁"), ("Modi", "莫迪"),
]
_PHRASE_FIXES = [
    ("違抗的音符", "強硬聲明"), ("反抗的音符", "強硬聲明"),
    ("挑釁的音符", "強硬聲明"), ("謝赫哈西娜", "謝赫·哈西娜"),
    ("謝赫·雜湊納", "謝赫·哈西娜"), ("特朗普", "川普"),
    ("謝赫·哈西娜（謝赫·哈西娜）", "謝赫·哈西娜"),
    ("謝赫·哈西娜 (謝赫·哈西娜)", "謝赫·哈西娜"),
    ("澤連斯基", "澤倫斯基"), ("普京", "普丁"),
]
_CJK = r"\u4e00-\u9fff"


def normalize_zh(text):
    """譯文標點與格式正規化：半形標點轉全形、數字千分位、
    中英文適當空格、專名統一。"""
    if not text:
        return text
    text = text.strip()
    for en, zh in _GLOSSARY:
        text = re.sub(r"(?<![A-Za-z])" + re.escape(en) + r"(?![A-Za-z])", zh, text)
    for wrong, right in _PHRASE_FIXES:
        text = text.replace(wrong, right)
    # 數字千分位空格：1 400 -> 1,400（重複處理 1 400 000）
    for _ in range(3):
        text = re.sub(r"(\d)\s(\d{3})(?=\D|$)", r"\1,\2", text)
    # 引號轉全形（內容含中文時）
    text = re.sub(r'"([^"]*[' + _CJK + r'][^"]*)"', r"「\1」", text)
    # 半形標點轉全形（避開小數點、網址、時間）
    text = re.sub(r"(?<=[" + _CJK + r"）」』%])\s*,\s*", "，", text)
    text = re.sub(r"(?<=\d)\s*,\s+(?=[" + _CJK + r"])", "，", text)
    text = re.sub(r"(?<=[" + _CJK + r"])\s*;\s*", "；", text)
    text = re.sub(r"(?<=[" + _CJK + r"])\s*:\s*", "：", text)
    text = re.sub(r"(?<=[" + _CJK + r"])\s*\?(?=\s|$|[」』）])", "？", text)
    text = re.sub(r"(?<=[" + _CJK + r"])\s*!(?=\s|$|[」』）])", "！", text)
    text = re.sub(r"(?<=[" + _CJK + r"」』）])\s*\.(?=\s|$|[」』）])", "。", text)
    # 中文之間多餘空格移除；中英文之間補空格
    text = re.sub(r"(?<=[" + _CJK + r"])\s+(?=[" + _CJK + r"])", "", text)
    text = re.sub(r"(?<=[" + _CJK + r"])(?=[A-Za-z0-9])", " ", text)
    text = re.sub(r"(?<=[A-Za-z0-9])(?=[" + _CJK + r"])", " ", text)
    text = re.sub(r"\s+([，。；：？！、」』）])", r"\1", text)
    text = re.sub(r"([「『（])\s+", r"\1", text)
    return re.sub(r"\s+", " ", text).strip()


def translation_suspect(source, zh):
    """完整性檢查：譯文明顯過短、漏數字或仍多為英文時判定可疑。"""
    if not zh:
        return True
    src_words = len(re.findall(r"[A-Za-z]+", source))
    cjk = len(re.findall(r"[" + _CJK + r"]", zh))
    if src_words >= 8 and cjk < src_words * 1.1:
        return True
    if len(source) > 30 and len(zh) < len(source) * 0.22:
        return True
    src_numbers = set(re.findall(r"\d[\d,]*", source))
    zh_numbers = set(n.replace(",", "") for n in re.findall(r"\d[\d,]*", zh))
    if src_numbers and not {n.replace(",", "") for n in src_numbers} <= zh_numbers:
        # 年份等數字漏譯（容許中文數字表達的情況除外，寧可重譯確認）
        if not re.search(r"[一二三四五六七八九十百千萬億]", zh):
            return True
    latin_words = len(re.findall(r"[A-Za-z]{3,}", zh))
    if latin_words > max(4, cjk):
        return True
    return False


def _translation_cache():
    path = FACT_CACHE_DIR / "translations.json"
    try:
        return path, json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return path, {}


_GOOGLE_DOWN = {"down": False}


def _google_translate(texts):
    """Google 翻譯：小批次、循序、退避重試；合併失敗改逐句慢速。
    一旦被限流就熔斷本輪後續請求，避免逐句重試拖慢建置，
    直接交給 MyMemory／Argos。"""
    if _GOOGLE_DOWN["down"]:
        return [None] * len(texts)
    try:
        from deep_translator import GoogleTranslator
    except Exception:
        return [None] * len(texts)
    sep = "\n@@@\n"
    translator = GoogleTranslator(source="en", target="zh-TW")

    def call(joined):
        for attempt, wait in enumerate((0, 3, 8)):
            if wait:
                time.sleep(wait)
            try:
                return translator.translate(joined)
            except Exception as exc:
                print(f"Google 翻譯失敗（第 {attempt + 1} 次）：{exc}",
                      file=sys.stderr)
                if "too many" in str(exc).lower() or "429" in str(exc):
                    _GOOGLE_DOWN["down"] = True
                    return None
        return None

    out, chunk, chunk_len = [], [], 0

    def flush(chunk):
        if not chunk:
            return []
        result = call(sep.join(chunk))
        if result:
            parts = [part.strip() for part in result.split("@@@")]
            if len(parts) == len(chunk):
                return parts
        if len(chunk) == 1:
            return [None]
        # 合併失敗：降速逐句重試（限流熔斷時不逐句硬撐）
        if _GOOGLE_DOWN["down"]:
            return [None] * len(chunk)
        singles = []
        for text in chunk:
            time.sleep(1.2)
            singles.append(call(text))
        return singles

    for text in texts:
        if chunk and chunk_len + len(text) > 1800:
            out.extend(flush(chunk))
            chunk, chunk_len = [], 0
            time.sleep(0.8)
        chunk.append(text)
        chunk_len += len(text) + len(sep)
    out.extend(flush(chunk))
    return out


def _mymemory_translate(text):
    """MyMemory 免費 API（匿名 5000 字/日、單次 q 上限 500 bytes）。
    只用於救援短句並受每輪預算限制；查證自官方 usage limits 頁。"""
    if len(text) > _MYMEMORY_BUDGET["remaining"]:
        return None
    chunks, current = [], ""
    for sentence in re.split(r"(?<=[.!?])\s+", text):
        if len((current + " " + sentence).encode()) > 450 and current:
            chunks.append(current)
            current = sentence
        else:
            current = (current + " " + sentence).strip()
    if current:
        chunks.append(current)
    if any(len(c.encode()) > 500 for c in chunks):
        return None
    translated = []
    for chunk in chunks:
        query = urllib.parse.urlencode(
            {"q": chunk, "langpair": "en|zh-TW"})
        req = urllib.request.Request(
            "https://api.mymemory.translated.net/get?" + query,
            headers={"User-Agent": "NOIZ/1.0 (news reader)"})
        try:
            with urllib.request.urlopen(req, timeout=15) as resp:
                data = json.loads(resp.read().decode("utf-8", "ignore"))
        except Exception as exc:
            print(f"MyMemory 翻譯失敗：{exc}", file=sys.stderr)
            return None
        if data.get("quotaFinished"):
            _MYMEMORY_BUDGET["remaining"] = 0
            return None
        result = (data.get("responseData") or {}).get("translatedText", "")
        if str(data.get("responseStatus")) not in ("200", "None") \
                or not result or "QUERY LENGTH LIMIT" in result \
                or "INVALID" in result.upper()[:40]:
            return None
        translated.append(result.strip())
        _MYMEMORY_BUDGET["remaining"] -= len(chunk)
        time.sleep(0.4)
    return "".join(translated)


def translate_english(texts, return_meta=False):
    """英文 -> 繁體中文。快取 -> Google -> MyMemory（短句救援）
    -> Argos 離線；每階段做完整性檢查，可疑譯文自動換引擎重譯。
    回傳等長清單（失敗 None）；return_meta 時另回傳每項
    {engine, ok}。"""
    if not texts:
        return ([], []) if return_meta else []
    results = [None] * len(texts)
    meta = [{"engine": None, "ok": False} for _ in texts]
    cache_path, cache = _translation_cache()
    pending = []
    for i, text in enumerate(texts):
        if not text:
            results[i] = text
            meta[i] = {"engine": "cache", "ok": True}
            continue
        key = hashlib.sha1(text.encode()).hexdigest()
        hit = cache.get(key)
        if hit and not translation_suspect(text, hit):
            results[i] = normalize_zh(hit)
            meta[i] = {"engine": "cache", "ok": True}
            TRANSLATION_STATS["cache"] += 1
        else:
            pending.append(i)

    def accept(index, zh, engine):
        zh = normalize_zh(to_traditional(zh)) if zh else None
        if zh and not translation_suspect(texts[index], zh):
            results[index] = zh
            meta[index] = {"engine": engine, "ok": True}
            TRANSLATION_STATS[engine] += 1
            if engine in ("google", "mymemory"):
                cache[hashlib.sha1(texts[index].encode()).hexdigest()] = zh
            return True
        if zh:
            TRANSLATION_STATS["suspect_rejected"] += 1
            # 保留可疑譯文當最後備案（之後標示不完整）
            if results[index] is None:
                results[index] = zh
                meta[index] = {"engine": engine, "ok": False}
        return False

    if pending:
        google = _google_translate([texts[i] for i in pending])
        still = []
        for i, zh in zip(pending, google):
            if not accept(i, zh, "google"):
                still.append(i)
        pending = still
    if pending:
        # MyMemory 額度小：短句（標題）優先
        still = []
        for i in sorted(pending, key=lambda x: len(texts[x])):
            if len(texts[i]) <= 300:
                TRANSLATION_STATS["retranslated"] += 1
                if accept(i, _mymemory_translate(texts[i]), "mymemory"):
                    continue
            still.append(i)
        pending = still
    if pending:
        argos = _argos_translate([texts[i] for i in pending]) or []
        for i, zh in zip(pending, argos):
            TRANSLATION_STATS["retranslated"] += 1
            accept(i, zh, "argos")
    for i in range(len(texts)):
        if results[i] is None:
            TRANSLATION_STATS["failed"] += 1
    try:
        FACT_CACHE_DIR.mkdir(parents=True, exist_ok=True)
        if len(cache) > 4000:
            cache = dict(list(cache.items())[-4000:])
        cache_path.write_text(json.dumps(cache, ensure_ascii=False),
                              encoding="utf-8")
    except Exception:
        pass
    return (results, meta) if return_meta else results



def clean_text(raw):
    if not raw:
        return ""
    text = re.sub(r"<[^>]+>", " ", raw)
    text = html.unescape(text)
    return re.sub(r"\s+", " ", text).strip()


# 副題常見的詮釋性詞彙：冒號/破折號後出現這些且無關鍵數字時，
# 視為延伸說明而非主事實，精簡時移除。
_SUBTITLE_ABSTRACT = ["歷史", "現實", "背後", "真相", "解析", "解讀", "影響",
                      "未來", "挑戰", "啟示", "故事", "一座", "一場", "一個",
                      "如何", "為何", "為什麼", "認識", "觀察", "評論",
                      "觀點", "專題", "特寫", "幕後", "前傳", "續集",
                      "why", "how ", "story", "explained", "analysis"]
_COLUMN_LABELS = ["watch", "comicomment", "live", "analysis", "explainer",
                  "觀看", "直播", "快訊", "即時", "更新", "中英對照讀新聞",
                  "長平觀察", "專欄", "評論", "分析", "特稿", "專題"]


def _has_digit(text):
    return any(ch.isdigit() for ch in text)


def simplify_headline(title):
    """標題只描述最重要的事實：移除欄目標籤、來源式前綴、括號註解與
    詮釋性副題；過長時截取第一個完整事實句。保守處理：含關鍵數字的
    後段不刪、主體太短不截，避免扭曲原意。原文標題另行保留供查。"""
    t = title.strip()
    # 欄目/來源式前綴：NBA》、日職》、Watch:、Iran war live: 等
    m = re.match(r"^([^》]{1,10})》\s*", t)
    if m and len(t) - len(m.group(0)) >= 8:
        t = t[len(m.group(0)):]
    m = re.match(r"^([^：:]{1,24})[：:]\s*", t)
    label = m.group(1).strip().lower() if m else ""
    if m and (label in _COLUMN_LABELS or label.endswith(" live")):
        t = t[len(m.group(0)):]
    t = re.sub(r"^\s*[〔\(（][^〕\)）]{0,20}(記者|報導|編譯|攝影|圖|影)"
               r"[^〕\)）]{0,20}[〕\)）]\s*", "", t)
    # 括號註解：無數字者移除（圖/影/更新/懶人包等）；含數字保留
    def _paren(m):
        inner = m.group(1)
        if _has_digit(inner):
            return m.group(0)
        if (m.end() >= len(t) - 1 or any(
                k in inner for k in ("圖", "影", "記者", "更新", "完整",
                                     "懶人", "附", "來源", "資料"))):
            return ""
        return m.group(0)
    t = re.sub(r"[（\(]([^）\)]{1,30})[）\)]", _paren, t).strip()
    # 引述式後段：「主事件 單位：引言」-> 只留主事件；
    # 引言含關鍵數字時改為移除引述者、保留事實（主事件＋引言）。
    m = re.match(r"^(.{10,}?)\s+([\u4e00-\u9fff]{2,8})：(.+)$", t)
    if m and not _has_digit(m.group(2)):
        head, quote = m.group(1).strip(), m.group(3).strip()
        if _has_digit(quote):
            t = f"{head} {quote}"
        elif len(head) >= 12:
            t = head
    # 冒號/破折號副題：前段已是完整事實、後段詮釋性且無數字 -> 移除後段
    for sep in ("：", ":", "——", "—", " – ", " - "):
        if sep in t:
            head, _, tail = t.partition(sep)
            head, tail = head.strip(), tail.strip()
            min_head = 14 if any('\u4e00' <= c <= '\u9fff' for c in head) else 32
            if (len(head) >= min_head and tail and not _has_digit(tail)
                    and any(k in tail for k in _SUBTITLE_ABSTRACT)):
                t = head
                break
    # 分號/句號後第二事實：過長且後段無關鍵數字 -> 只留第一句
    if len(t) > 36:
        m = re.match(r"^(.{14,}?)[；;。]\s*(.+)$", t)
        if m and not _has_digit(m.group(2)):
            t = m.group(1).strip()
    # 過長標題在子句邊界截取主句（後段無數字才截，不刪關鍵數字）
    limit = 42 if any('一' <= ch <= '鿿' for ch in t) else 92
    if len(t) > limit:
        best = None
        for m in re.finditer(r"[，,、]", t):
            pos = m.start()
            if 20 <= pos <= limit and not _has_digit(t[pos + 1:]):
                best = pos
        if best:
            t = t[:best].strip()
    return re.sub(r"\s+", " ", t).strip(" ：:，,、-—") or title


def clean_headline(raw, garden=False):
    title = clean_text(raw)
    if garden:
        # 花園標題保留 PTT 分類標籤（[經驗]/[創作] 等是內容性質）
        # 與「恐怖」主題詞；其餘煽動詞照常移除，維持中性。
        title = title.lstrip("★☆ ")
    else:
        # 移除開頭的【快訊】、[獨家]、影／圖輯 等欄目標記
        title = re.sub(r"^\s*[\[【][^\]】]{1,12}[\]】]\s*", "", title)
        title = re.sub(r"^\s*(影音|影|圖輯|圖|直播)\s*[／/：:]\s*", "", title)
    for word in SENSATIONAL:
        if garden and word == "恐怖":
            continue
        title = title.replace(word, "")
    title = title.replace("！", " ").replace("!", " ").replace("？", " ").replace("?", " ")
    title = re.sub(r"\s+", " ", title).strip(" ：:，,、-—／/")
    title = simplify_headline(title)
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
    # PTT 官方 Atom 對非瀏覽器 UA 較嚴格，花園來源用瀏覽器 UA 抓公開 feed
    ua = ("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
          "AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.0 Safari/605.1.15"
          if feed.get("garden")
          else "NOIZ/1.0 (RSS reader; +https://github.com)")
    req = urllib.request.Request(feed["url"], headers={"User-Agent": ua})
    with urllib.request.urlopen(req, timeout=20) as resp:
        data = resp.read()
    root = ET.fromstring(data)
    items = [el for el in root.iter() if local_name(el.tag) in ("item", "entry")]
    raw_articles = []
    for item in items[:feed.get("limit", PER_FEED_LIMIT)]:
        raw_title = clean_text(child_text(item, {"title"}))
        title = clean_headline(raw_title, garden=bool(feed.get("garden")))
        link = item_link(item)
        if not title or not link.startswith("http"):
            continue
        published = parse_date(
            child_text(item, {"pubDate", "date", "published", "updated"})
        )
        excerpt = clean_text(
            child_text(item, {"description", "summary", "encoded", "content"})
        )
        if feed.get("garden"):
            # 社群/出版社原文只留短摘要，不重製全文；截掉 PTT 站務尾巴
            for marker in ("※ 發信站", "※ 文章網址", "※ 編輯"):
                if marker in excerpt:
                    excerpt = excerpt.split(marker)[0].strip()
            excerpt = excerpt[:280]
            keywords = feed.get("filter_keywords")
            if keywords and not any(
                    k in raw_title or k in excerpt for k in keywords):
                continue
        raw_articles.append({
            "title": title,
            "link": link,
            "outlet": feed["outlet"],
            "family": feed["family"],
            "authoritative": feed["authoritative"],
            "origin": feed.get("origin", ""),
            "excerpt": excerpt[:EXCERPT_MAX_CHARS],
            "published": published.isoformat() if published else None,
            "image": item_image(item),
            "lang": feed.get("lang", "zh-Hant"),
            "original_title": raw_title if raw_title != title else "",
            "translation_note": "",
            "garden": bool(feed.get("garden")),
            "garden_level": feed.get("garden_level", ""),
            "_feed": feed,
        })
    translate_articles(raw_articles)
    articles = []
    for art in raw_articles:
        feed_ref = art.pop("_feed")
        if len(art["excerpt"]) > EXCERPT_MAX_CHARS:
            art["excerpt"] = art["excerpt"][:EXCERPT_MAX_CHARS].rstrip() + "…"
        if feed_ref.get("garden"):
            # 花園內容不走新聞關鍵字分類，固定專屬分類
            art["category"] = GARDEN_CATEGORY
            art["region"] = feed_ref["region"]
        else:
            category, region = classify(art["title"], art["excerpt"], feed_ref)
            art["category"], art["region"] = category, region
        articles.append(art)
    return articles


def translate_articles(articles):
    """依來源語言把標題與摘要轉為繁體中文，保留原文標題供對照。"""
    lang = articles[0]["lang"] if articles else "zh-Hant"
    if lang == "zh-Hans":
        for art in articles:
            converted_title = clean_headline(
                normalize_zh(to_traditional(art["title"])))
            if converted_title != art["title"]:
                art["original_title"] = art["original_title"] or art["title"]
                art["translation_note"] = "簡體轉繁體"
            art["title"] = converted_title
            art["excerpt"] = normalize_zh(to_traditional(art["excerpt"]))
    elif lang == "en":
        texts = []
        for art in articles:
            texts.append(art["title"])
            texts.append(art["excerpt"])
        translated, meta = translate_english(texts, return_meta=True)
        for i, art in enumerate(articles):
            zh_title, zh_excerpt = translated[2 * i], translated[2 * i + 1]
            if zh_title and meta[2 * i]["ok"]:
                art["original_title"] = art["original_title"] or art["title"]
                art["title"] = clean_headline(zh_title)
                art["translation_note"] = "譯自英文原文（機器翻譯）"
                if zh_excerpt:
                    art["excerpt"] = zh_excerpt
            elif zh_title:
                # 譯文完整性不合格：中文譯題附原文，不給殘缺譯文
                art["original_title"] = art["original_title"] or art["title"]
                art["title"] = f"{clean_headline(zh_title)}（{art['title']}）"
                art["translation_note"] = "機器翻譯可能不完整，附原文標題"
                if zh_excerpt:
                    art["excerpt"] = zh_excerpt
            else:
                art["translation_note"] = "英文原文（翻譯服務暫時無法使用）"


def _keyword_in(keyword, text):
    if keyword.isascii():
        return re.search(r"(?<![A-Za-z])" + re.escape(keyword)
                         + r"(?![A-Za-z])", text) is not None
    return keyword in text


def classify(title, excerpt, feed):
    category = None
    # 第一輪：標題強關鍵字（優先於 feed 預設分類）
    for cat, keywords in KEYWORD_CATEGORIES:
        if cat == "兩岸" and feed["region"] == "國際":
            continue
        if any(_keyword_in(k, title) for k in keywords):
            category = cat
            break
    # 第二輪：摘要輔助，僅天氣災害與兩岸，且標題須有交通/影響線索，
    # 避免內文偶然提及（送醫、股市）造成誤分類
    if category is None:
        if (any(k in title for k in ["航班", "機場", "交通", "停駛", "取消"])
                and any(k in excerpt for k in KEYWORD_CATEGORIES[0][1])):
            category = "天氣災害"
        elif (feed["region"] != "國際"
                and any(k in excerpt for k in KEYWORD_CATEGORIES[-1][1])
                and any(k in title for k in ["兩岸", "台海", "中共"])):
            category = "兩岸"
    if category is None and any(
            k in title for k in ("辭世", "逝世", "病逝", "過世", "辭世享壽")):
        for cat, keywords in KEYWORD_CATEGORIES:
            if cat in ("科技", "文化", "體育", "經濟", "健康", "娛樂") and any(
                    _keyword_in(k, excerpt) for k in keywords):
                category = cat
                break
    if category is None:
        category = feed["category"]
    region = feed["region"]
    if category == "兩岸":
        region = "兩岸"
    elif (region == "兩岸" and category in ("政治", "社會", "文化")
          and not any(k in title for k in KEYWORD_CATEGORIES[-1][1])):
        region = "台灣"  # 台灣本地政治/社會新聞誤入兩岸 feed 時歸回台灣
    elif (region == "台灣" and category in ("天氣災害", "台灣", "國際", "政治", "經濟")
          and any(p in title for p in _FOREIGN_PLACES)
          and not any(k in title for k in _TAIWAN_IMPACT)):
        region = "國際"
        if category == "台灣":
            category = "國際"
    return category, region


def tokens(title):
    """中文雙字組 + 英文詞 + 數字，用於跨媒體標題相似度。"""
    lowered = title.lower()
    grams = set()
    chinese = re.findall(r"[\u4e00-\u9fff]+", lowered)
    for run in chinese:
        for i in range(len(run) - 1):
            grams.add(run[i:i + 2])
    # 英文詞要在移除空白前抽取，否則整句會黏成一個 token、去重失效
    grams.update(re.findall(r"[a-z]{3,}", lowered))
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
        # 聚類只比鑑別 token，通用詞（表示/今天/新聞）不促成誤併
        art_tokens = _distinctive_tokens(art["title"]) or tokens(art["title"])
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


def garden_stories(articles):
    """花園內容每則獨立成卡，不與新聞聚類、不做交叉確認：
    level 直接標示來源性質（社群分享／出版社資訊）。"""
    stories = []
    for art in articles:
        story = finalize_story({
            "articles": [art], "_tokens": [], "_families": {art["family"]},
            "_latest": parse_date(art["published"]) if art["published"] else None,
        })
        story["level"] = art.get("garden_level") or "社群分享"
        story["garden"] = True
        stories.append(story)
    return stories


def finalize_story(story):
    arts = sorted(story["articles"], key=lambda a: a["published"] or "")
    families = {a["family"] for a in arts}
    outlets = []
    outlet_labels = []
    for a in arts:
        if a["outlet"] not in outlets:
            outlets.append(a["outlet"])
            origin = a.get("origin", "")
            outlet_labels.append(
                f"{a['outlet']}（{origin}）" if origin else a["outlet"])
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
    # 代表標題：優先權威來源，其次非官方體系來源，最後最早的一則；
    # 避免單用中國官方媒體的標題代表多來源事件。
    lead = (next((a for a in arts if a["authoritative"]), None)
            or next((a for a in arts if not a.get("origin")), None)
            or arts[0])
    latest = arts[-1]["published"]
    importance = sum(
        1 for a in arts for k in IMPORTANT_KEYWORDS if k in a["title"]
    ) + len(families) * 2
    image_art = lead if lead.get("image") else next(
        (a for a in arts if a.get("image")), None
    )
    return {
        # 穩定 ID：以事件最早一篇報導連結為準，新報導加入也不變，
        # 供分享錨點（#story-<id>）使用。
        "id": hashlib.sha1(arts[0]["link"].encode()).hexdigest()[:12],
        "has_new_progress": False,
        "title": lead["title"],
        "lead_link": lead["link"],
        "lead_outlet": lead["outlet"],
        "image": image_art["image"] if image_art else "",
        "image_outlet": image_art["outlet"] if image_art else "",
        "original_title": lead.get("original_title", ""),
        "translation_note": lead.get("translation_note", ""),
        "category": lead["category"],
        "region": lead["region"],
        "garden": bool(lead.get("garden")),
        "level": level,
        "outlets": outlets,
        "outlet_labels": outlet_labels,
        "family_count": len(families),
        "latest": latest,
        "first_seen": arts[0]["published"],
        "importance": importance,
        "fact_summary": [],
        "fact_summary_sources": [],
        "timeline_nodes": [],
        "timeline_mode": "none",
        "timeline_note": "",
        "timeline": [
            {
                "time": a["published"],
                "outlet": a["outlet"],
                "origin": a.get("origin", ""),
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
    # 推薦/熱門區塊與站務文案（Yahoo 等聚合頁常把推薦新聞摘要混入主文萃取）
    "熱門新聞", "推薦新聞", "推薦閱讀", "推薦文章", "為您推薦", "編輯推薦",
    "更多新聞", "更多報導", "猜你喜歡", "你可能也想看", "大家都在看",
    "熱門話題", "熱門文章", "熱門影音", "相關文章", "首選來源",
    "最佳瀏覽效果", "不得轉載", "公開播送", "公開傳輸", "守護新聞自由",
    "選擇與事實站在一起", "您的每一份贊助",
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



# 通用詞雙字組：不具主題鑑別力，相關性與聚類比對時剔除，
# 避免不同事件只因「表示／今天／新聞」等通用詞被誤併或誤判相關。
_GENERIC_TOKENS = {
    "表示", "指出", "認為", "今天", "今日", "昨日", "昨天", "明天", "明日",
    "新聞", "報導", "記者", "媒體", "目前", "已經", "進行", "相關", "事件",
    "發生", "影響", "造成", "導致", "宣布", "決定", "表示說", "說道",
    "上午", "下午", "晚上", "清晨", "凌晨", "中午", "傍晚", "深夜",
    "今年", "去年", "明年", "本月", "上月", "本週", "上週", "時間",
    "the", "and", "for", "with", "from", "that", "this", "will", "has",
    "have", "was", "were", "are", "been", "after", "before", "over",
    "said", "says", "new", "more", "than", "into", "out", "its", "his",
    "her", "they", "them", "who", "what", "when", "where", "which",
}
_RECOMMEND_HEADINGS = (
    "熱門新聞", "推薦新聞", "推薦閱讀", "為您推薦", "編輯推薦", "更多新聞",
    "相關新聞", "相關報導", "延伸閱讀", "猜你喜歡", "大家都在看",
    "熱門話題", "熱門文章", "最新新聞", "熱門影音", "你可能也想看",
    "recommended", "related stories", "more stories", "most popular",
    "trending now", "you may also like",
)


def _distinctive_tokens(text):
    """主題鑑別 token：去通用詞、純數字與日期詞後的雙字組/英文詞。"""
    if not text:
        return set()
    normalized = to_traditional(text)
    return {t for t in tokens(normalized)
            if t not in _GENERIC_TOKENS and not t.replace(".", "").isdigit()}


def _truncate_recommendations(text):
    """主文後段出現推薦/熱門區塊標題時截斷，其後文字不進候選池。
    標題須是短行（避免誤傷內文提及）；截斷後主文過短則不截斷，
    改由句子相關性門檻把關。"""
    lines = (text or "").split("\n")
    for i, line in enumerate(lines):
        stripped = line.strip().strip("：:｜|·-— ")
        if 0 < len(stripped) <= 24 and any(
                h in stripped.lower() for h in _RECOMMEND_HEADINGS):
            kept = "\n".join(lines[:i]).strip()
            if len(kept) >= 200:
                return kept
            return text
    return text


def _relevance_filter(candidates, title_texts, excerpt_texts=()):
    """句子相關性門檻：候選句必須與主事件相關才保留。

    錨點 = 事件標題（中英原文標題皆算）與 RSS 摘要的主題 token。
    通過條件（任一）：
    - 與標題共享 >=2 個鑑別 token；
    - 與標題共享 >=1 個且與摘要共享 >=2 個；
    - 與摘要共享 >=4 個（摘要本身即主事件敘述）；
    - 文章開頭句（index<=1）且與標題或摘要有任一共享；
    - 與已通過的種子句共享 >=4 個鑑別 token（同事件後續敘述，
      如只寫「園區…」「警方…」未重提標題實體者）。
    推薦新聞摘要與主事件零重疊、也與種子句不連貫，會被剔除。
    錨點不足（標題太短）時不啟用過濾，避免整則新聞被清空。
    """
    title_tokens = set()
    for t in title_texts:
        title_tokens |= _distinctive_tokens(t)
    excerpt_tokens = set()
    for t in excerpt_texts:
        excerpt_tokens |= _distinctive_tokens(t)
    if len(title_tokens) < 2 and len(excerpt_tokens) < 4:
        return candidates
    scored = []
    for cand in candidates:
        st = _distinctive_tokens(cand["text"])
        scored.append((cand, st, len(st & title_tokens),
                       len(st & excerpt_tokens)))
    seeds, seed_tokens = [], set()
    for cand, st, t_ov, e_ov in scored:
        if (t_ov >= 2 or (t_ov >= 1 and e_ov >= 2) or e_ov >= 4
                or (cand.get("index", 99) <= 1 and (t_ov >= 1 or e_ov >= 2))):
            seeds.append(cand)
            seed_tokens |= st
    if not seeds:
        return candidates  # 錨點對不上（如翻譯落差）時不過濾，避免清空
    kept = []
    seed_ids = {id(c) for c in seeds}
    for cand, st, t_ov, e_ov in scored:
        if id(cand) in seed_ids or len(st & seed_tokens) >= 4:
            kept.append(cand)
    return kept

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
    return _truncate_recommendations(extracted.strip())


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


def candidate_sentences(text, title, extra_titles=(), excerpt=""):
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
    chosen = _relevance_filter(
        chosen, [title, *extra_titles], [excerpt] if excerpt else [])
    return sorted(chosen, key=lambda c: c["index"])


def _cache_path(url):
    return FACT_CACHE_DIR / (hashlib.sha256(url.encode()).hexdigest() + ".json")


_IMAGE_SKIP_MARKERS = (
    "logo", "icon", "avatar", "placeholder", "sprite", "favicon",
    "default", "blank", "pixel", "tracking", "banner-ad", "advert",
    # 已知來源預設佔位圖：中央社無照片文章的 og:image 是藍色 logo 圖
    "pic_fb", "/images/pic_", "og_default", "default_og", "share_default",
    # 自由時報無照片文章 og:image 是紅色 LTN logo 圖
    "250_ltn", "/assets/images/all/", "ltn.png",
    # 中央社網站圖/廣告圖（非新聞照片）
    "line-ad", "/website/img/", "cna_logo", "logo_cna",
    "fb_share", "noimage", "no_image", "no-photo", "nophoto",
    "ogimage", "og-image-default", "site-image", "brand-image",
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


def _image_identity(url):
    """圖片身分正規化：去掉 query 與尺寸參數，同一張圖不同尺寸視為同一張。"""
    if not url:
        return ""
    parts = urllib.parse.urlsplit(url)
    path = urllib.parse.unquote(parts.path).lower()
    # BBC: /ace/standard/240/... 與 /ace/branded_news/1200/... 同圖
    path = re.sub(r"/ace/(?:standard|branded_news)/\d+/", "/ace/", path)
    # 路徑中的純數字尺寸段（/600/、/1024/、/800s/）
    path = re.sub(r"/\d{2,4}[a-z]?/", "/", path)
    # 檔名尺寸後綴（_600、-1200x900、_250 等）
    path = re.sub(r"[_-]\d{2,4}(?:x\d{2,4})?(?=\.[a-z0-9]+$)", "", path)
    path = re.sub(r"/\d{2,4}x\d{2,4}_", "/", path)
    return parts.netloc.lower() + path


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
            # v2 起候選句經相關性過濾；舊快取可能混入推薦新聞，作廢重抓
            if cached.get("candidates") and cached.get("v", 1) >= 2:
                return (cached["candidates"], "cache",
                        _usable_image_url(cached.get("image", ""),
                                          entry["link"]))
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
    candidates = candidate_sentences(
        text, entry["title"],
        extra_titles=[entry.get("original_title", "")],
        excerpt=entry.get("excerpt", ""))
    if len(candidates) < 2:
        return None, "可用事實句不足", image
    try:
        FACT_CACHE_DIR.mkdir(parents=True, exist_ok=True)
        cache_file.write_text(
            json.dumps({"v": 2, "url": entry["link"],
                            "candidates": candidates,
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
# 才視為無具體時間，絕不假造精確時間；這類節點不逐一標示，
# 只在含明確順序詞時以敘事階段呈現，否則不進時間軸。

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
    沒有時間資訊回傳 has_time=False，不假造。
    """
    published = parse_date(published_iso) if published_iso else None
    pub_local = published.astimezone(TAIPEI) if published else None
    unknown = {"label": "", "sort": None,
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

    # 1. 明示年月日 / 月日（含「1月2、3日」這類日期範圍，取起始日）。
    #    英文原文在此（翻譯前）就抽時間，涵蓋 BBC 常用的
    #    「9 September 2025」「9 September」與「September 9, 2025」，
    #    避免翻譯後格式改變而遺失日期。
    explicit = None  # (year or None, month, day)
    m = re.search(
        r"(?:(\d{4})年)?\s*(\d{1,2})月\s*(\d{1,2})"
        r"(?:\s*[、至\-–~]\s*\d{1,2})?\s*日", sentence)
    if m:
        explicit = (int(m.group(1)) if m.group(1) else None,
                    int(m.group(2)), int(m.group(3)))
    if explicit is None:
        m = re.search(r"(?<!\d)((?:19|20)\d{2})[/.\-](\d{1,2})[/.\-]"
                      r"(\d{1,2})(?!\d)", sentence)
        if m:
            explicit = (int(m.group(1)), int(m.group(2)), int(m.group(3)))
    if explicit is None:
        month_alt = (r"january|february|march|april|may|june|july|august|"
                     r"september|october|november|december|jan|feb|mar|apr|"
                     r"jun|jul|aug|sept|sep|oct|nov|dec")
        m = re.search(r"\b(\d{1,2})(?:st|nd|rd|th)?\s+(" + month_alt +
                      r")\.?(?:\s*,?\s*((?:19|20)\d{2}))?\b", lowered)
        if m:
            explicit = (int(m.group(3)) if m.group(3) else None,
                        _EN_MONTHS[m.group(2)[:3]], int(m.group(1)))
        else:
            m = re.search(r"\b(" + month_alt +
                          r")\.?\s+(\d{1,2})(?:st|nd|rd|th)?"
                          r"(?:\s*,?\s*((?:19|20)\d{2}))?\b", lowered)
            if m:
                explicit = (int(m.group(3)) if m.group(3) else None,
                            _EN_MONTHS[m.group(1)[:3]], int(m.group(2)))
    if explicit:
        year = explicit[0] or pub_date.year
        try:
            event_date = datetime(year, explicit[1], explicit[2]).date()
        except ValueError:
            event_date = None
        if event_date:
            if explicit[0] is None and (event_date - pub_date).days > 180:
                # 沒寫年份且日期在半年後，多半是去年底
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
    if re.search(r"下週|下周|下星期|next week", lowered):
        start = monday + timedelta(days=7)
        end = start + timedelta(days=6)
        return {"label": f"後續・下週（{_date_label(start, pub_date)}–"
                         f"{_date_label(end, pub_date)}）",
                "sort": start.toordinal() + 0.5,
                "has_time": True, "precision": "week"}
    if re.search(r"下個月|下月|next month", lowered):
        year = pub_date.year + (1 if pub_date.month == 12 else 0)
        month = 1 if pub_date.month == 12 else pub_date.month + 1
        return {"label": f"後續・{year}/{month}（下個月）",
                "sort": datetime(year, month, 1).date().toordinal() + 0.5,
                "has_time": True, "precision": "month"}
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


# 敘事階段只認明確順序詞；沒有順序線索的句子回傳 None，
# 不進時間軸（留在事實摘要），避免任意穿插假裝時序。
_STAGE_MARKERS = [
    ("背景", [r"此前", r"之前", r"早前", r"起初", r"最初", r"原本",
              r"背景", r"日前", r"近日", r"previously", r"earlier",
              r"originally", r"\bbefore\b"]),
    ("發展", [r"隨後", r"接著", r"之後", r"後來", r"然後", r"其後",
              r"\bthen\b", r"\blater\b", r"afterwards", r"subsequently",
              r"following that"]),
    ("最新進展", [r"目前", r"截至", r"最新", r"至今", r"currently",
                  r"so far", r"\blatest\b", r"as of now"]),
    ("後續", [r"預計", r"即將", r"將於", r"將在", r"將會", r"下一步",
              r"計畫", r"計劃", r"打算", r"expected to", r"plans to",
              r"\bwill\b", r"scheduled to", r"in the coming days"]),
]
_STAGE_ORDER = {"背景": 0, "發展": 2, "最新進展": 3, "後續": 4}


def stage_of(sentence):
    """依明確順序詞判斷敘事階段；無順序線索回傳 None。"""
    text = sentence.lower()
    best = None  # (出現位置, 階段)
    for stage, patterns in _STAGE_MARKERS:
        for pattern in patterns:
            m = re.search(pattern, text)
            if m and (best is None or m.start() < best[0]):
                best = (m.start(), stage)
    return best[1] if best else None


# 媒體自身行為與純評論不是事件，不進時間軸。
_NON_EVENT_PATTERNS = [
    r"(bbc|英國廣播公司|本報|本台|本社|記者|中央社|自由時報|公視|央廣|dw|"
    r"德國之聲).{0,24}(接觸|聯繫|徵求|詢問|求證|置評|contacted|approached|reached out|"
    r"sought comment|asked)",
    r"(contacted|approached|reached out to|asked|sought).{0,60}(for comment|to comment|comment from)",
    r"(拒絕置評|未回應.{0,8}置評|declined to comment|"
    r"did not respond to.{0,30}comment|no response to.{0,30}comment)",
    r"^(評論|社論|觀點|分析)[：:]",
    r"(筆者認為|我認為|in my opinion)",
]


def is_non_event(sentence):
    text = sentence.lower()
    return any(re.search(pat, text) for pat in _NON_EVENT_PATTERNS)


def _similar_text(a, b):
    return similarity(tokens(a), tokens(b)) > 0.5


def build_fact_summary(pool, exclude_texts=()):
    """從候選句池挑關鍵事實：分數優先、跨來源去重、總長度設上限。
    exclude_texts 中的句子（已用於時間軸）不再重複出現在摘要。"""
    ranked = sorted(pool, key=lambda c: c["score"], reverse=True)
    chosen, total = [], 0
    for cand in ranked:
        if is_non_event(cand["text"]):
            continue
        if any(_similar_text(cand["text"], t) for t in exclude_texts):
            continue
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
             if not is_non_event(c["text"])
             and c["outlet"] not in {x["outlet"] for x in chosen}
             and not any(_similar_text(c["text"], t) for t in exclude_texts)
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


def _enrich_pool(pool, published_iso=None):
    enriched = []
    for cand in pool:
        info = event_time(cand["text"],
                          cand.get("published") or published_iso)
        stage = stage_of(cand["text"])
        enriched.append({
            **cand,
            "time_label": info["label"] if info["has_time"] else (stage or ""),
            "has_time": info["has_time"],
            "label_kind": "time" if info["has_time"] else "stage",
            "precision": info["precision"],
            "_sort": info["sort"],
            "_stage": stage,
            "outlets": [cand["outlet"]],
        })
    return enriched


def _sort_nodes(selected):
    """排序規則（介面小字會向使用者說明）：
    1. 「背景」階段節點在最前；
    2. 有具體時間的節點是主幹，嚴格依事件時間排序；
    3. 「發展／最新進展」階段節點排在主幹之後、未來時間節點之前，
       「後續」階段最後。
    階段節點不穿插在有時間節點之間，不假裝知道確切時序；
    同階段內依原文出現順序。"""
    def key(c):
        if c["has_time"]:
            published = parse_date(c.get("published") or "")
            future = bool(published and c["_sort"] is not None
                          and c["_sort"] > published.astimezone(TAIPEI)
                          .date().toordinal() + 1)
            # 未來時間節點排在「最新進展」之後、「後續」階段之前
            return (4.5 if future else 1, c["_sort"] or 0, c["index"])
        return (_STAGE_ORDER.get(c["_stage"], 2), c["index"], 0)
    selected.sort(key=key)
    for order, cand in enumerate(selected):
        cand["_sort_key"] = order
    return selected


def _select_nodes(enriched, exclude_texts=(), cap=6, stage_cap=2):
    """挑時間軸節點：優先含時間表達的事件句；無時間者必須含明確
    順序詞（有階段）才入選，且階段節點數量設上限。相同事實跨來源
    合併，保留較精確的時間標示。"""
    def desirability(c):
        bonus = 2.5 if c["has_time"] else 0.0
        bonus += _PRECISION_RANK.get(c["precision"], 0) * 0.3
        if any(m in c["text"].lower() for m in SEQUENCE_MARKERS):
            bonus += 1.0
        return c["score"] + bonus

    selected, stage_count = [], 0
    for cand in sorted(enriched, key=desirability, reverse=True):
        if is_non_event(cand["text"]):
            continue
        if not cand["has_time"] and not cand["_stage"]:
            continue  # 無時間也無順序線索：不進時間軸
        if any(_similar_text(cand["text"], t) for t in exclude_texts):
            continue
        duplicate = next(
            (x for x in selected if _similar_text(cand["text"], x["text"])),
            None,
        )
        if duplicate:
            if cand["outlet"] not in duplicate["outlets"]:
                duplicate["outlets"].append(cand["outlet"])
            if _PRECISION_RANK.get(cand["precision"], 0) > \
                    _PRECISION_RANK.get(duplicate["precision"], 0):
                was_stage = not duplicate["has_time"]
                for key in ("time_label", "has_time", "label_kind",
                            "precision", "_sort", "_stage"):
                    duplicate[key] = cand[key]
                if was_stage and duplicate["has_time"]:
                    stage_count -= 1
            continue
        if not cand["has_time"] and stage_count >= stage_cap:
            continue
        selected.append(dict(cand))
        if not cand["has_time"]:
            stage_count += 1
        if len(selected) >= cap:
            break
    return _sort_nodes(selected)


def _excerpt_texts(story):
    """詳情頁無事實摘要時會顯示的 RSS 摘要句（節點需與之去重）。"""
    excerpts = list(dict.fromkeys(
        t["excerpt"] for t in story["timeline"] if t.get("excerpt")))[:2]
    texts = []
    for excerpt in excerpts:
        texts.extend(split_sentences(excerpt))
    return texts


def assemble_content(story, pool, allow_summary):
    """組裝一則新聞的事實摘要與脈絡呈現，回傳 (bullets, nodes, mode)。

    mode="timeline"：至少 2 個有具體時間的節點，顯示事件發展脈絡；
      時間軸優先取含時間的句子，摘要避開已用句子，兩邊互斥。
    mode="background"：有時間節點不足 2 個，改顯示「背景與後續」
      （最多 3 點，階段標示），摘要優先取核心事實。
    mode="none"：節點不足以構成脈絡，不顯示該區塊（摘要已足夠）。
    """
    pool = _relevance_filter(
        pool,
        [t["title"] for t in story["timeline"]]
        + [t.get("original_title", "") for t in story["timeline"]],
        [t.get("excerpt", "") for t in story["timeline"]])
    enriched = _enrich_pool(pool, story["latest"])
    bullets, nodes, mode = [], [], "none"
    if allow_summary:
        provisional = _select_nodes(enriched, cap=6, stage_cap=2)
        if sum(1 for n in provisional if n["has_time"]) >= 2:
            nodes, mode = provisional, "timeline"
            bullets = build_fact_summary(
                pool, exclude_texts=[n["text"] for n in nodes])
            def _valid(bs):
                return bs and (len(bs) >= 2 or
                               sum(len(b["text"]) for b in bs) >= 80)
            if not _valid(bullets):
                # 摘要被時間軸擠掉時，縮減節點（只留有時間者、最多 4 個）
                # 再試，兩邊仍互斥
                trimmed = _sort_nodes(
                    [n for n in nodes if n["has_time"]][:4])
                retry = build_fact_summary(
                    pool, exclude_texts=[n["text"] for n in trimmed])
                if _valid(retry):
                    nodes, bullets = trimmed, retry
        else:
            bullets = build_fact_summary(pool)
    if mode != "timeline":
        valid = bullets and (len(bullets) >= 2 or
                             sum(len(b["text"]) for b in bullets) >= 80)
        if not valid:
            bullets = []
        exclude = [b["text"] for b in bullets] or _excerpt_texts(story)
        nodes = _select_nodes(enriched, exclude_texts=exclude,
                              cap=3, stage_cap=3)
        if len(nodes) >= 2 or (len(nodes) == 1 and not bullets
                               and allow_summary is False):
            mode = "background"
        elif len(nodes) >= 2:
            mode = "background"
        else:
            nodes, mode = [], "none"
    elif bullets and not (len(bullets) >= 2 or
                          sum(len(b["text"]) for b in bullets) >= 80):
        bullets = []
    return bullets, nodes, mode


def fallback_pool(story):
    """抓不到原文時，用 RSS 摘要句子當候選池。"""
    pool = []
    for entry in story["timeline"]:
        for index, raw in enumerate(split_sentences(entry["excerpt"])):
            sentence = clean_sentence(raw)
            if len(sentence) < 14:
                continue
            pool.append({
                "text": compress_sentence(sentence),
                "index": index,
                "score": sentence_score(sentence, index,
                                        tokens(story["title"])),
                "outlet": entry["outlet"],
                "lang": entry.get("lang", "zh-Hant"),
                "published": entry.get("time"),
            })
    return pool


def enrich_stories(stories):
    """為主列表最近 FACT_STORY_LIMIT 則新聞整理事實摘要與事件脈絡。
    回傳統計 dict（各媒體抓取成功率等）。"""
    started = time.monotonic()
    main_stories = [s for s in stories if s["level"] != "待交叉確認"
                    and not s.get("garden")]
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
    # 佔位圖偵測（徹底版）：
    # 1) 先以已知模式重新過濾所有圖片（含快取回來的舊圖、RSS 圖），
    #    命中 logo/預設圖模式者直接剔除。
    # 2) 再以「圖片身分」（正規化 URL，去 query/尺寸）跨全部報導計數：
    #    同一身分出現在 ≥2 則不同事件即判定佔位圖，全部剔除。
    # 3) 改選其他來源真實新聞圖，沒有就純文字，絕不用 logo 充數。
    for story in stories:
        for entry in story["timeline"]:
            if entry.get("image") and not _usable_image_url(
                    entry["image"], entry.get("link", "")):
                entry["image"] = ""
        if story.get("image") and not _usable_image_url(
                story["image"], story.get("lead_link", "")):
            story["image"] = ""
            story["image_outlet"] = ""
    for key in list(fetched_images):
        if not _usable_image_url(fetched_images[key], ""):
            del fetched_images[key]
    from collections import defaultdict
    identity_stories = defaultdict(set)
    for story in stories:
        identities = {_image_identity(e["image"])
                      for e in story["timeline"] if e.get("image")}
        if story.get("image"):
            identities.add(_image_identity(story["image"]))
        for entry in story["timeline"]:
            fetched = fetched_images.get(id(entry))
            if fetched:
                identities.add(_image_identity(fetched))
        for identity in identities:
            if identity:
                identity_stories[identity].add(story["id"])
    placeholder_ids = {identity for identity, owners
                       in identity_stories.items() if len(owners) >= 2}
    placeholder_urls = sorted(placeholder_ids)
    placeholder_removed = 0
    for story in stories:
        for entry in story["timeline"]:
            if _image_identity(entry.get("image", "")) in placeholder_ids:
                entry["image"] = ""
            fetched = fetched_images.get(id(entry))
            if fetched and _image_identity(fetched) in placeholder_ids:
                del fetched_images[id(entry)]
        if _image_identity(story.get("image", "")) in placeholder_ids:
            placeholder_removed += 1
            story["image"] = ""
            story["image_outlet"] = ""
        if not story.get("image"):
            for entry in story["timeline"]:
                image = fetched_images.get(id(entry)) or entry.get("image")
                if image and _image_identity(image) not in placeholder_ids:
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
            bullets, nodes, mode = assemble_content(story, pool, True)
        else:
            bullets, nodes, mode = assemble_content(
                story, fallback_pool(story), False)
        if bullets:
            story["fact_summary"] = [
                {"text": b["text"], "outlet": b["outlet"], "lang": b["lang"]}
                for b in bullets
            ]
            story["fact_summary_sources"] = sorted(
                {b["outlet"] for b in bullets})
            summary_count += 1
        story["timeline_mode"] = mode
        story["timeline_nodes"] = [
            {"text": n["text"], "time_label": n["time_label"],
             "has_time": n["has_time"], "label_kind": n["label_kind"],
             "stage": n["_stage"], "_sort_key": n["_sort_key"],
             "outlets": n["outlets"], "lang": n["lang"]}
            for n in nodes
        ]
        story["timeline_note"] = ""
        for item in story["fact_summary"] + story["timeline_nodes"]:
            if item.get("lang") == "zh-Hans":
                item["text"] = normalize_zh(to_traditional(item["text"]))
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
                        dup["label_kind"] = "time"
                        dup["stage"] = node.get("stage")
                        dup["_sort_key"] = node["_sort_key"]
                else:
                    deduped.append(node)
            deduped.sort(key=lambda n: n.get("_sort_key", 0))
            story["timeline_nodes"] = deduped

    for story in stories:
        story["fact_summary"] = [
            f for f in story["fact_summary"] if "�" not in f["text"]]
        nodes = [n for n in story["timeline_nodes"]
                 if "�" not in n["text"] and n.get("time_label")]
        # 翻譯後若節點與摘要變成同一句，移除節點（兩邊互斥）
        nodes = [n for n in nodes
                 if not any(_similar_text(n["text"], f["text"])
                            for f in story["fact_summary"])]
        # 翻譯去重後重新判定呈現方式，避免有時間節點不足還掛時間軸
        timed = sum(1 for n in nodes if n.get("has_time"))
        if story.get("timeline_mode") == "timeline" and timed < 2:
            story["timeline_mode"] = "background"
            keep = sorted(nodes, key=lambda n: (not n.get("has_time"),
                                                n.get("_sort_key", 0)))[:3]
            nodes = sorted(keep, key=lambda n: n.get("_sort_key", 0))
        if story.get("timeline_mode") == "background" and len(nodes) < 2:
            if not (len(nodes) == 1 and not story["fact_summary"]):
                nodes, story["timeline_mode"] = [], "none"
        if story.get("timeline_mode") == "none":
            nodes = []
        # 相同時間標籤的節點合併成一個節點、內容分段，
        # 來源標示逐段保留；節點數以合併後計。
        merged = []
        for node in nodes:
            same = next(
                (m for m in merged
                 if m["time_label"] == node["time_label"]
                 and bool(m.get("has_time")) == bool(node.get("has_time"))),
                None)
            if same is None:
                node = dict(node)
                node["paragraphs"] = [
                    {"text": node["text"], "outlets": list(node["outlets"])}]
                merged.append(node)
            else:
                same["paragraphs"].append(
                    {"text": node["text"], "outlets": list(node["outlets"])})
                same["text"] = " ".join(
                    p["text"] for p in same["paragraphs"])
                for outlet in node["outlets"]:
                    if outlet not in same["outlets"]:
                        same["outlets"].append(outlet)
        nodes = merged
        story["timeline_nodes"] = nodes
        # 矛盾文案只在真的只有 1 個節點時出現
        story["timeline_note"] = (
            "目前僅有單一時間點的報導，尚無後續發展。"
            if len(nodes) == 1
            and len(nodes[0].get("paragraphs", [])) == 1 else "")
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
        "timeline_nodes_stage": sum(
            1 for n in all_nodes if n.get("label_kind") == "stage"),
        "timeline_nodes_unknown_time": sum(
            1 for n in all_nodes if not n.get("time_label")),
        "translation_stats": dict(TRANSLATION_STATS),
        "timeline_mode_counts": {
            mode: sum(1 for s in stories
                      if s.get("timeline_mode") == mode)
            for mode in ("timeline", "background", "none")
        },
        "target_stories_with_image_before": images_before,
        "target_stories_with_image_after": images_after,
        "placeholder_images_removed": placeholder_removed,
        "placeholder_image_urls": sorted(placeholder_urls),
        "stories_with_image": sum(1 for s in stories if s.get("image")),
        "stories_total": len(stories),
    }


# ---- 每日精選評分 ----
# 例行資訊：不具公共重要性，不得進每日精選（重大例外仍降權）。
_ROUTINE_PATTERNS = [
    ("彩券開獎", ["大樂透", "威力彩", "今彩539", "今彩 539", "賓果賓果",
                  "彩券開獎", "開獎號碼", "頭獎開出", "頭獎獎號", "樂透開獎"]),
    ("星座運勢", ["星座運勢", "今日運勢", "本週運勢", "生肖運勢", "塔羅",
                  "運勢解析", "星座排名"]),
    ("發票開獎", ["統一發票", "發票開獎", "發票中獎", "中獎號碼"]),
    ("娛樂八卦", ["緋聞", "熱戀", "曬恩愛", "狗仔", "離婚內幕", "婚變",
                  "懷孕了", "私生活", "八卦"]),
    ("廣告式內容", ["限時優惠", "買一送一", "折扣碼", "促銷活動", "預購開跑",
                    "限量開賣", "業配", "抽獎活動"]),
]
# 例行天氣/股市：有重大災害或市場劇變時不排除（改由公共利益加權）。
_ROUTINE_WEATHER = ["天氣預報", "降雨機率", "氣溫上看", "氣溫下探",
                    "今明天氣", "週末天氣", "明日天氣", "今日天氣",
                    "紫外線指數", "空氣品質預報"]
_WEATHER_MAJOR = ["颱風", "豪雨特報", "大雨特報", "地震", "淹水", "土石流",
                  "寒流", "熱浪", "停班停課", "警戒", "災害"]
_ROUTINE_MARKET = ["收盤上漲", "收盤下跌", "台股收盤", "股市收盤",
                   "匯率收盤", "收盤報", "盤中上漲", "盤中下跌"]
_MARKET_MAJOR = ["暴跌", "崩盤", "熔斷", "歷史新高", "歷史新低", "股災",
                 "金融危機", "央行升息", "央行降息"]
_LOTTERY_MAJOR = ["破紀錄", "史上最高", "史上最大", "累積頭獎", "頭獎上看"]
# 重要娛樂事件：娛樂類原則上不進每日精選，僅多來源確認且命中
# 重大頒獎結果/票房紀錄/知名人物逝世/國際級成就時可入選（上限 1 則）。
_ENT_MAJOR = ["金曲獎", "金馬獎", "金鐘獎", "奧斯卡", "葛萊美", "艾美獎",
              "票房紀錄", "票房破", "史上最高票房", "逝世", "辭世", "病逝",
              "過世", "享壽", "獲獎", "奪獎", "得獎", "摘金", "入圍",
              "國際影展", "坎城", "威尼斯影展", "柏林影展"]
# 公共利益主題：政策/災害/戰爭外交/重大經濟/公共衛生/交通中斷。
_PUBLIC_INTEREST = [
    ("政策", ["總統", "行政院", "立法院", "法案", "政策", "選舉", "罷免",
              "內閣", "預算", "修法"]),
    ("災害", ["地震", "颱風", "爆炸", "火災", "淹水", "土石流", "海嘯",
              "野火", "崩塌", "罹難", "死亡"]),
    ("戰爭外交", ["戰爭", "空襲", "飛彈", "軍事", "外交", "停火", "入侵",
                  "制裁", "台海", "解放軍", "侵擾", "共軍", "軍機", "領土"]),
    ("重大經濟", ["關稅", "通膨", "央行", "貿易戰", "經濟成長", "失業率",
                  "能源價格", "油價"]),
    ("公共衛生", ["疫情", "病毒", "疫苗", "疾管署", "衛福部", "食安",
                  "傳染病"]),
    ("交通中斷", ["停電", "停水", "停駛", "航班取消", "機場關閉", "斷電",
                  "交通中斷", "罷工"]),
]


def daily_score(story, now, is_breaking):
    if story.get("garden"):
        return None  # 豬包小花園不進每日精選
    """回傳 (分數, 入選理由)；例行資訊回傳 None（排除）。"""
    title = story.get("title") or ""
    for label, keywords in _ROUTINE_PATTERNS:
        if any(k in title for k in keywords):
            major = (label == "彩券開獎"
                     and story["level"] == "多來源確認"
                     and any(k in title for k in _LOTTERY_MAJOR))
            if not major:
                return None
            penalty, penalty_label = -70, f"{label}降權"
            break
    else:
        penalty, penalty_label = 0, ""
        if (any(k in title for k in _ROUTINE_WEATHER)
                and not any(k in title for k in _WEATHER_MAJOR)):
            return None
        if (any(k in title for k in _ROUTINE_MARKET)
                and not any(k in title for k in _MARKET_MAJOR)):
            return None
    # 娛樂類：僅多來源確認且具重要性者可進精選，其餘（八卦/宣傳/
    # 一般影視消息）排除；入選上限 1 則由 select_daily_top 控制。
    ent_major = (category_label(story) == "娛樂"
                 and story["level"] == "多來源確認"
                 and any(k in title for k in _ENT_MAJOR))
    if category_label(story) == "娛樂" and not ent_major:
        return None
    reasons = []
    score = {"多來源確認": 100, "多家刊載": 55,
             "單一權威來源": 35, "待交叉確認": 5}.get(story["level"], 0)
    reasons.append(story["level"])
    hits = [label for label, keywords in _PUBLIC_INTEREST
            if any(k in title for k in keywords)]
    if is_breaking:
        # 快報加權以公共利益為前提，避免例行活動因關鍵字誤判衝上精選
        score += 50 if hits else 15
        reasons.append("快報級事件")
    score += min(story.get("family_count", 1), 5) * 5
    score += min(story.get("importance", 0), 8) * 2
    if hits:
        score += min(len(hits), 3) * 14
        reasons.append("公共利益：" + "、".join(hits[:3]))
    latest = parse_date(story["latest"])
    age_hours = max(0.0, (now - latest).total_seconds() / 3600)
    score += max(0.0, 20 - age_hours * (20 / 24))
    if age_hours <= 3:
        score += 10
        reasons.append("3 小時內最新")
    if story.get("has_new_progress"):
        score += 8
        reasons.append("有新進展")
    if ent_major:
        score += 15
        reasons.append("重要娛樂事件")
    # 例行活動/公告類降權（不排除）：出席活動、茶會、土地現值公告等
    # （重要娛樂頒獎結果不降權）
    if not ent_major and any(
            k in title for k in ["出席", "茶會", "歲末祝福", "公告土地現值",
                                 "視察", "開幕典禮", "頒獎典禮"]):
        score -= 25
        reasons.append("例行活動降權")
    if penalty:
        score += penalty
        reasons.append(penalty_label)
    return round(score, 1), reasons


def select_daily_top(scored, limit=10, per_category=3):
    """分類多樣性：同分類上限 3 則（娛樂固定上限 1 則）；台灣與國際
    各至少 2 則代表（候選不足時才放寬一般分類上限，娛樂上限不放寬）。
    scored 須已依分數由高到低排序。"""
    picked, picked_ids, cat_count = [], set(), {}

    def cap_for(label):
        return 1 if label == "娛樂" else per_category

    def take(story):
        picked.append(story)
        picked_ids.add(id(story))
        label = category_label(story)
        cat_count[label] = cat_count.get(label, 0) + 1

    # 先保留台灣、國際代表（各 2 則，仍受分類上限約束）
    for region in ("台灣", "國際"):
        taken = 0
        for story in scored:
            if taken >= 2 or len(picked) >= limit:
                break
            if id(story) in picked_ids or story.get("region") != region:
                continue
            label = category_label(story)
            if cat_count.get(label, 0) >= cap_for(label):
                continue
            take(story)
            taken += 1
    for story in scored:
        if len(picked) >= limit:
            break
        if id(story) in picked_ids:
            continue
        label = category_label(story)
        if cat_count.get(label, 0) >= cap_for(label):
            continue
        take(story)
    if len(picked) < limit:  # 候選不足才放寬一般分類上限補滿（娛樂仍上限 1）
        for story in scored:
            if len(picked) >= limit:
                break
            if id(story) in picked_ids:
                continue
            if category_label(story) == "娛樂" \
                    and cat_count.get("娛樂", 0) >= 1:
                continue
            take(story)
    picked.sort(key=lambda s: s["daily_score"], reverse=True)
    return picked[:limit]


def main():
    now = datetime.now(timezone.utc)
    cutoff = now - timedelta(hours=MAX_AGE_HOURS)
    all_articles, seen_links, feed_report = [], set(), []
    for feed in FEEDS:
        try:
            arts = fetch_feed(feed)
            kept = 0
            feed_cutoff = now - timedelta(
                hours=feed.get("max_age_hours", MAX_AGE_HOURS))
            for a in arts:
                published = parse_date(a["published"]) if a["published"] else None
                if published and published < feed_cutoff:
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

    news_articles = [a for a in all_articles if not a.get("garden")]
    garden_arts = [a for a in all_articles if a.get("garden")]
    stories = group_stories(news_articles) + garden_stories(garden_arts)
    stories.sort(key=lambda s: s["latest"] or "", reverse=True)
    print(f"豬包小花園：{len(garden_arts)} 則（PTT／出版社公開來源）")

    fact_report = enrich_stories(stories)
    print(f"事實摘要：主列表最近 {fact_report['target_stories']} 則中，"
          f"{fact_report['fact_summary_stories']} 則有完整事實摘要、"
          f"{fact_report['fallback_stories']} 則退回 RSS 摘要"
          f"（抓取耗時 {fact_report['fetch_seconds']} 秒）")
    for outlet, stat in sorted(fact_report["fetch_by_outlet"].items()):
        print(f"  原文抓取 {outlet}：成功 {stat['success']}/{stat['attempted']}")
    total_nodes = fact_report["timeline_nodes"] or 1
    ts = fact_report["translation_stats"]
    print(f"翻譯引擎：快取 {ts['cache']}、Google {ts['google']}、"
          f"MyMemory {ts['mymemory']}、Argos {ts['argos']}、"
          f"失敗 {ts['failed']}；完整性檢查攔下 {ts['suspect_rejected']} 則、"
          f"換引擎重譯 {ts['retranslated']} 則")
    modes = fact_report["timeline_mode_counts"]
    print(f"事件脈絡節點：共 {fact_report['timeline_nodes']} 個，"
          f"具體時間 {fact_report['timeline_nodes_with_time']} 個"
          f"（{fact_report['timeline_nodes_with_time'] / total_nodes:.0%}）、"
          f"階段標示 {fact_report['timeline_nodes_stage']} 個、"
          f"無標示 {fact_report['timeline_nodes_unknown_time']} 個；"
          f"呈現方式：時間軸 {modes['timeline']} 則、"
          f"背景與後續 {modes['background']} 則、"
          f"不顯示 {modes['none']} 則")
    target_total = fact_report["target_stories"] or 1
    print(f"圖片：主列表最近 {fact_report['target_stories']} 則中，"
          f"補圖前有圖 {fact_report['target_stories_with_image_before']} 則"
          f"（{fact_report['target_stories_with_image_before'] / target_total:.0%}）、"
          f"補圖後 {fact_report['target_stories_with_image_after']} 則"
          f"（{fact_report['target_stories_with_image_after'] / target_total:.0%}）；"
          f"全部 {fact_report['stories_total']} 則中有圖 "
          f"{fact_report['stories_with_image']} 則；"
          f"剔除重複佔位圖 {fact_report['placeholder_images_removed']} 則")

    breaking_cutoff = now - timedelta(hours=6)
    breaking = [
        s for s in stories
        if s["level"] == "多來源確認"
        and s["latest"] and parse_date(s["latest"]) >= breaking_cutoff
        and (s["family_count"] >= 3 or s["importance"] >= 6)
    ][:8]

    # 「有新進展」：最近 3 小時內有新報導加入、且事件已存在逾 1 小時
    # 的多來源事件（無前次建置資料可比對時的可解釋定義，介面有說明）。
    for story in stories:
        latest = parse_date(story["latest"]) if story["latest"] else None
        first = parse_date(story["first_seen"]) if story["first_seen"] else None
        story["has_new_progress"] = bool(
            story["family_count"] >= 2 and latest and first
            and latest >= now - timedelta(hours=3)
            and latest - first >= timedelta(hours=1))
    # 每日精選：最近 24 小時最重要的 10 則。評分以驗證等級為主，
    # 公共利益與時效加權；例行資訊（彩券開獎、星座運勢、例行天氣/
    # 股市數字、娛樂八卦、廣告、發票開獎）排除，不得進精選——除非
    # 屬重大事件（如頭獎破紀錄且多來源確認），仍大幅降權。
    breaking_ids = {id(s) for s in breaking}
    scored = []
    for s in stories:
        if not s["latest"] or parse_date(s["latest"]) < now - timedelta(hours=24):
            continue
        result = daily_score(s, now, id(s) in breaking_ids)
        if result is None:
            continue
        s["daily_score"], s["daily_reasons"] = result
        scored.append(s)
    scored.sort(key=lambda s: (-s["daily_score"], s["latest"]), reverse=False)
    scored.sort(key=lambda s: s["daily_score"], reverse=True)
    daily_top = select_daily_top(scored)
    print("每日精選 10 則：")
    for s in daily_top:
        print(f"  [{s['level']}／{category_label(s)}／{s['daily_score']:.0f}分] "
              f"{s['title']}（{'、'.join(s['daily_reasons'])}）")
    # 來源透明度統計
    source_stats = {}
    for story in stories:
        for entry in story["timeline"]:
            stat = source_stats.setdefault(entry["outlet"], {
                "outlet": entry["outlet"],
                "origin": entry.get("origin", ""), "reports": 0,
                "multi_confirm": 0, "syndicated": 0,
                "authoritative_single": 0, "pending": 0})
            stat["reports"] += 1
        for outlet in story["outlets"]:
            stat = source_stats[outlet]
            if story["level"] == "多來源確認":
                stat["multi_confirm"] += 1
            elif story["level"] == "多家刊載":
                stat["syndicated"] += 1
            elif story["level"] == "單一權威來源":
                stat["authoritative_single"] += 1
            elif not story.get("garden"):
                stat["pending"] += 1
    payload = {
        "generated_at": now.astimezone(TAIPEI).isoformat(),
        "daily_top": daily_top,
        "source_stats": sorted(source_stats.values(),
                               key=lambda x: -x["reports"]),
        "article_count": len(all_articles),
        "story_count": len([s for s in stories if not s.get("garden")]),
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
    # 離線閱讀：網路優先，成功載入就更新快取；離線時用最後一次
    # 成功載入的頁面（新聞資料內嵌於頁面），介面會標示資料時間。
    (DIST / "sw.js").write_text(
        "const CACHE='noiz-v18';\n"
        "const CORE=['./','index.html','data.json','manifest.webmanifest',"
        "'icons/icon-192.png','icons/icon-512.png',"
        "'icons/apple-touch-icon.png'];\n"
        "self.addEventListener('install',e=>{self.skipWaiting();"
        "e.waitUntil(caches.open(CACHE).then(c=>"
        "Promise.allSettled(CORE.map(u=>c.add(u)))))});\n"
        "self.addEventListener('activate',e=>{e.waitUntil("
        "caches.keys().then(keys=>Promise.all(keys.filter(k=>k!==CACHE)"
        ".map(k=>caches.delete(k)))).then(()=>self.clients.claim()))});\n"
        "self.addEventListener('fetch',e=>{"
        "if(e.request.method!=='GET')return;"
        "e.respondWith(fetch(e.request).then(r=>{"
        "if(r.ok){const copy=r.clone();"
        "caches.open(CACHE).then(c=>c.put(e.request,copy));}"
        "return r;}).catch(()=>caches.match(e.request,"
        "{ignoreSearch:true}).then(m=>m||caches.match('./'))))});\n",
        encoding="utf-8",
    )


def _initial_cards_html(payload, limit=24):
    """無 JavaScript 時先顯示第一批新聞（JS 載入後會接管渲染）。"""
    esc = html.escape
    cards = []
    main = [s for s in payload["stories"] if s["level"] != "待交叉確認"
            and not s.get("garden")]
    for story in main[:limit]:
        lead = story["timeline"][-1] if story["timeline"] else {}
        latest = parse_date(story["latest"]) if story.get("latest") else None
        when = ""
        if latest:
            local = latest.astimezone(TAIPEI)
            when = f"{local.month}/{local.day} {local.hour:02d}:{local.minute:02d}"
        meta_parts = list(dict.fromkeys(
            p for p in (story.get("region"), story.get("category")) if p))
        badge_cls = {"多來源確認": "badge b-multi",
                     "多家刊載": "badge b-syn",
                     "待交叉確認": "badge b-pend"}.get(
                         story["level"], "badge b-auth")
        def _node_paras(n):
            paras = n.get("paragraphs") or [
                {"text": n["text"], "outlets": n["outlets"]}]
            if len(paras) == 1:
                p = paras[0]
                return (f'{esc(p["text"])}<span class="node-outlets">'
                        f'（{esc("、".join(p["outlets"]))}）</span>')
            return "".join(
                f'<p class="node-para">{esc(p["text"])}'
                f'<span class="node-outlets">'
                f'（{esc("、".join(p["outlets"]))}）</span></p>'
                for p in paras)
        nodes = "".join(
            f'<div class="{"stage-node" if not n.get("has_time") else ""}">'
            f'<span class="node-time'
            f'{" stage" if not n.get("has_time") else ""}">'
            f'{esc(n["time_label"])}</span>{_node_paras(n)}</div>'
            for n in story.get("timeline_nodes", []))
        mode = story.get("timeline_mode", "none")
        mode_title = {"timeline": "事件發展脈絡",
                      "background": "背景與後續"}.get(mode, "")
        mode_note = {
            "timeline": "依事件發生時間排序；實心點為確定時間，"
                        "空心點為背景／發展／後續階段。",
            "background": "依敘事階段整理；實心點為確定時間，"
                          "空心點為背景／發展／後續階段。",
        }.get(mode, "")
        # 無圖（或圖片載入失敗）時顯示編輯風分類佔位，讓卡片等高整齊；
        # 佔位是設計圖形＋分類名，不是來源 logo。
        placeholder = placeholder_html(story)
        img = ""
        if story.get("image"):
            img = (f'<img class="thumb" width="1600" height="900" '
                   f'src="{esc(story["image"], quote=True)}"'
                   f' alt="" loading="lazy" referrerpolicy="no-referrer"'
                   f' onload="this.classList.add(\'loaded\')"'
                   f' onerror="this.remove()">')
        thumb = f'<div class="thumb-btn" aria-hidden="true">{placeholder}{img}</div>'
        meta_html = "・".join(
            f'<span class="cat-label">{esc(p)}</span>'
            if p == category_label(story) else esc(p)
            for p in meta_parts)
        cards.append(
            f'<article class="card" style="--cat:{category_color(story)}">'
            f'<div class="card-body">'
            f'<div class="card-top">'
            f'<span class="meta">{meta_html}・{when}</span></div>'
            f'<div class="title"><a href="{esc(story.get("lead_link", "#"), quote=True)}"'
            f' target="_blank" rel="noopener">{esc(story["title"])}</a></div>'
            f'<div class="meta meta-src">來源：{esc("、".join(story.get("outlet_labels") or story["outlets"]))}</div>'
            + f'<div class="excerpt">{esc(lead.get("excerpt") or "")}</div>'
            + (f'<details><summary class="tl-toggle" aria-expanded="false" '
               f'aria-label="展開{mode_title}'
               f'（{len(story.get("timeline_nodes", []))} 個節點）" '
               f'title="展開{mode_title}'
               f'（{len(story.get("timeline_nodes", []))} 個節點）" '
               f'data-aria-closed="展開{mode_title}'
               f'（{len(story.get("timeline_nodes", []))} 個節點）" '
               f'data-aria-open="收合{mode_title}">'
               f'{TIMELINE_ICON}'
               f'<span class="tl-count" aria-hidden="true">'
               f'{len(story.get("timeline_nodes", []))}</span>'
               f'<span class="chev" aria-hidden="true"></span></summary>'
               f'<p class="timeline-note">{mode_note}</p>'
               f'<div class="timeline">{nodes}</div></details>'
               if mode_title and story.get("timeline_nodes")
               else '<div class="card-spacer" aria-hidden="true"></div>')
            + f'</div>{thumb}</article>'
        )
    return "\n".join(cards)


def render_html(payload):
    data_json = json.dumps(payload, ensure_ascii=False).replace("</", "<\\/")
    generated_dt = datetime.fromisoformat(payload["generated_at"])
    weekdays = ["星期一", "星期二", "星期三", "星期四", "星期五",
                "星期六", "星期日"]
    date_label = (f"{generated_dt.month}月{generated_dt.day}日 "
                  f"{weekdays[generated_dt.weekday()]}")
    multi = sum(1 for s in payload["stories"] if s["level"] == "多來源確認")
    cat_art = json.dumps({"en": CATEGORY_EN, "icons": CATEGORY_ICONS},
                         ensure_ascii=False)
    return (TEMPLATE
            .replace("__CAT_ART_JSON__", cat_art)
            .replace("__INITIAL_CARDS__", _initial_cards_html(payload))
            .replace("__DATA_JSON__", data_json)
            .replace("__DATE_LABEL__", date_label)
            .replace("__STORY_COUNT__", str(payload["story_count"]))
            .replace("__MULTI_COUNT__", str(multi))
            .replace("__UPDATED_TIME__",
                     generated_dt.strftime("%H:%M")))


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
  --radius:18px;--wrap:min(1240px,100% - 64px);
}
@media(prefers-color-scheme:dark){
  html:not([data-theme="light"]){--bg:#0a0a0b;--card:#141416;--text:#f5f5f6;
    --muted:#a1a1aa;--line:#26262a;--accent:#6ea8ff;
    --accent-soft:rgba(110,168,255,.13);
    --shadow:0 1px 2px rgba(0,0,0,.4),0 10px 28px rgba(0,0,0,.35)}
}
html[data-theme="dark"]{--bg:#0a0a0b;--card:#141416;--text:#f5f5f6;
  --muted:#a1a1aa;--line:#26262a;--accent:#6ea8ff;
  --accent-soft:rgba(110,168,255,.13);
  --shadow:0 1px 2px rgba(0,0,0,.4),0 10px 28px rgba(0,0,0,.35)}
html[data-font="small"]{font-size:15px}
html[data-font="medium"]{font-size:16.5px}
html[data-font="large"]{font-size:18.5px}
*{box-sizing:border-box;-webkit-tap-highlight-color:transparent}
html{-webkit-text-size-adjust:100%;scroll-behavior:smooth;
  scrollbar-gutter:stable;scroll-padding-top:72px;
  transition:font-size .2s ease}
body{margin:0;background:var(--bg);color:var(--text);line-height:1.6;
  overflow-x:clip;transition:background-color .25s ease,color .25s ease;
  font-family:-apple-system,BlinkMacSystemFont,"SF Pro Text","PingFang TC",
  "Microsoft JhengHei","Noto Sans TC",sans-serif;
  -webkit-font-smoothing:antialiased}
body.dialog-open{overflow:hidden;padding-right:var(--scrollbar-w,0px)}
header,main,footer{width:var(--wrap);margin-inline:auto}
/* 頁首：編輯風刊頭。黑白灰為主、無膠囊框，資訊以文字排版呈現，
   品牌色只用在細線、關鍵數字與頁籤底線。 */
header{padding:30px 0 0}
.brand{display:flex;align-items:baseline;gap:16px;flex-wrap:wrap}
h1{margin:0;font-size:clamp(2rem,4.5vw,2.9rem);font-weight:850;
  letter-spacing:.16em;line-height:1}
h1::after{content:"";display:block;width:30px;height:3px;
  background:var(--accent);margin-top:10px}
.tagline{font-size:.98rem;font-weight:600;color:var(--muted);
  letter-spacing:.06em}
.dateline{display:flex;align-items:baseline;flex-wrap:wrap;gap:6px 10px;
  margin-top:16px;padding:9px 0;border-top:1px solid var(--line);
  color:var(--muted);font-size:.84rem;font-weight:550;letter-spacing:.02em}
.dateline .sep{opacity:.45}
.dateline strong{color:var(--text);font-weight:750;margin:0 2px}
.dateline .multi strong{color:var(--accent)}
.dateline .method{margin-left:auto;background:none;border:0;padding:2px 0;
  cursor:pointer;font:inherit;font-size:.84rem;font-weight:650;
  color:var(--text);text-decoration:underline;text-underline-offset:4px;
  text-decoration-color:color-mix(in srgb,var(--text) 35%,transparent);
  transition:color .15s,text-decoration-color .15s}
.dateline .method:hover{color:var(--accent);text-decoration-color:var(--accent)}
.dateline .method .arrow{margin-left:3px;font-weight:400}
h2{font-size:1.18rem;font-weight:800;letter-spacing:.02em;margin:34px 0 14px;
  scroll-margin-top:84px}
#sources-wrap{scroll-margin-top:72px}
.sticky-bar{position:sticky;top:0;z-index:20;
  background:color-mix(in srgb,var(--bg) 92%,transparent);
  -webkit-backdrop-filter:blur(10px);backdrop-filter:blur(10px);
  border-bottom:1px solid var(--line);
  transition:background-color .25s ease,border-color .25s ease}
.sticky-inner{--bar-h:48px;--bar-font:.96rem;position:relative;width:var(--wrap);
  margin-inline:auto;display:flex;align-items:center;flex-wrap:wrap;
  gap:0 26px;padding:0}
.tools{display:flex;align-items:center;gap:20px;margin-left:auto;
  min-height:var(--bar-h);padding:0}
.search-wrap{display:flex;align-items:center;gap:7px;flex:0 1 250px;
  min-width:150px;min-height:var(--bar-h);margin-left:auto;padding:0;
  color:var(--muted)}
.search-wrap svg{width:16px;height:16px;flex:none}
.search{flex:1;min-width:0;height:36px;padding:4px 0;border:0;
  border-bottom:1px solid var(--line);border-radius:0;background:transparent;
  color:var(--text);font-size:.94rem;outline:none;transition:border-color .15s}
.search::placeholder{color:color-mix(in srgb,var(--muted) 78%,transparent)}
.search:focus{border-bottom-color:var(--accent)}
nav{flex:none;display:flex;align-items:center}
nav .tabs{display:flex;align-items:center;gap:26px}
/* 分類面板：編輯風清單。白/深底、髮絲線分隔列、小色點＋分類名
   ＋右側則數，選中列淡底粗體，不用整塊彩色底。 */
.cat-panel{position:absolute;left:0;top:calc(100% + 6px);z-index:40;
  width:min(320px,100%);max-width:calc(100vw - 28px);padding:6px 0;
  background:var(--card);border:1px solid var(--line);border-radius:14px;
  box-shadow:0 18px 44px rgba(0,0,0,.16);
  display:block;overflow:hidden;
  opacity:0;visibility:hidden;transform:translateY(-6px) scale(.98);
  transform-origin:top left;pointer-events:none;
  transition:opacity .18s ease,transform .18s ease,visibility .18s}
.cat-panel.open{opacity:1;visibility:visible;transform:none;pointer-events:auto}
.cat-panel button{width:100%;min-height:46px;cursor:pointer;text-align:left;
  padding:10px 18px;border:0;border-bottom:1px solid var(--line);
  border-radius:0;background:transparent;color:var(--text);
  font-size:.95rem;font-weight:550;line-height:1.3;letter-spacing:.02em;
  display:flex;align-items:center;gap:11px;
  transition:background-color .14s ease}
.cat-panel button:last-child{border-bottom:0}
.cat-panel button::before{content:"";width:7px;height:7px;border-radius:50%;
  background:var(--cat,var(--accent));flex:none}
.cat-panel .cat-name{flex:1;min-width:0}
.cat-panel .cat-count{flex:none;color:var(--muted);font-size:.8rem;
  font-weight:500;font-variant-numeric:tabular-nums}
.cat-panel .cat-arrow{flex:none;color:var(--muted);font-size:1rem;
  line-height:1}
@media(hover:hover) and (pointer:fine){
  .cat-panel button:hover{background:color-mix(in srgb,var(--text) 4%,var(--card))}
}
.cat-panel button:active{background:color-mix(in srgb,var(--text) 7%,var(--card))}
.cat-panel button.active{font-weight:800;
  background:color-mix(in srgb,var(--text) 5%,var(--card))}
.cat-panel button.active .cat-count{
  color:var(--text)}
#cat-btn .chev{margin-left:2px}
.sticky-inner .chev{align-self:center;margin-top:-3px}
.sticky-inner details[open]>summary .chev,
.sticky-inner #cat-btn[aria-expanded="true"] .chev{margin-top:3px}
#cat-btn[aria-expanded="true"] .chev{transform:rotate(225deg)}
#cat-btn{display:inline-flex;align-items:center;gap:6px}
.tabs>button{flex:none;position:relative;background:none;border:0;
  display:inline-flex;align-items:center;height:var(--bar-h);
  color:var(--muted);padding:0 1px;cursor:pointer;line-height:1;
  font:inherit;font-size:var(--bar-font);font-weight:600;letter-spacing:.02em;
  transition:color .15s}
.tabs>button::after{content:"";position:absolute;left:0;right:0;bottom:0;
  height:2.5px;background:var(--accent);transform:scaleX(0);
  transform-origin:left;transition:transform .22s ease}
.tabs>button:active{opacity:.6}
.tabs>button.active{color:var(--text);font-weight:800}
.tabs>button.active::after{transform:scaleX(1)}
#cat-btn.active{color:var(--text)}
#cat-btn.active::after{background:var(--accent)}
main{padding-bottom:56px}
.load-more{display:flex;flex-direction:column;align-items:center;gap:8px;
  margin:26px 0 6px;min-height:84px;justify-content:flex-start}
.load-more button{min-height:48px;border:1px solid var(--line);
  background:var(--card);color:var(--text);border-radius:999px;
  padding:12px 34px;cursor:pointer;font-size:.98rem;font-weight:700;
  box-shadow:var(--shadow);transition:border-color .15s,color .15s,transform .15s}
.load-more button:active{transform:scale(.97)}
.load-more button[hidden]{display:block;visibility:hidden}
.load-more .progress{color:var(--muted);font-size:.85rem}
#back-top{position:fixed;right:18px;bottom:calc(82px + env(safe-area-inset-bottom));
  z-index:30;width:52px;height:52px;border:1px solid var(--line);
  border-radius:50%;background:var(--text);color:var(--bg);cursor:pointer;
  display:flex;align-items:center;justify-content:center;padding:0;
  box-shadow:0 10px 28px rgba(0,0,0,.22);
  opacity:0;pointer-events:none;transform:translateY(10px) scale(.92);
  transition:opacity .18s,transform .18s,background-color .18s}
#back-top svg{width:22px;height:22px;transition:transform .18s ease}
#back-top.show{opacity:1;pointer-events:auto;transform:none}
#back-top:active{transform:scale(.92)}
#back-top:active svg{transform:translateY(-2px)}
/* 新聞小助手：右下品牌藍圓鈕（回到頂部已上移避讓），點開聊天面板；
   桌面右下卡片、手機全寬底部抽屜。只查站內已驗證新聞。 */
#asst-fab{position:fixed;right:18px;bottom:calc(18px + env(safe-area-inset-bottom));
  z-index:60;width:52px;height:52px;border:0;border-radius:50%;
  background:var(--accent);color:#fff;cursor:pointer;padding:0;
  display:flex;align-items:center;justify-content:center;
  box-shadow:0 10px 28px rgba(36,91,255,.35);
  transition:transform .18s ease,filter .18s ease}
#asst-fab svg{width:24px;height:24px;display:block}
#asst-fab:hover{filter:brightness(1.08);transform:translateY(-2px)}
#asst-fab:active{transform:scale(.92)}
#asst-fab:focus-visible{outline:2px solid var(--accent);outline-offset:3px}
@keyframes asst-in{from{opacity:0;transform:translateY(16px) scale(.98)}
  to{opacity:1;transform:none}}
#asst-panel{position:fixed;right:18px;bottom:calc(82px + env(safe-area-inset-bottom));
  z-index:60;width:min(384px,calc(100vw - 36px));
  height:min(560px,calc(100dvh - 112px));
  display:flex;flex-direction:column;background:var(--card);color:var(--text);
  border:1px solid var(--line);border-radius:20px;overflow:hidden;
  box-shadow:0 24px 64px rgba(0,0,0,.24)}
#asst-panel[hidden]{display:none!important}
#asst-panel:not([hidden]){animation:asst-in .22s cubic-bezier(.2,.8,.25,1) both}
.asst-head{display:flex;align-items:center;justify-content:space-between;
  gap:12px;padding:14px 16px;border-bottom:1px solid var(--line);flex:none}
.asst-head strong{font-size:.98rem;font-weight:820;display:block;line-height:1.3}
.asst-head span{color:var(--muted);font-size:.76rem;display:block;margin-top:1px}
#asst-close{width:36px;height:36px;flex:none;border:1px solid var(--line);
  border-radius:50%;background:transparent;color:var(--muted);cursor:pointer;
  display:flex;align-items:center;justify-content:center;padding:0;
  transition:color .15s,border-color .15s,transform .15s}
#asst-close svg{width:14px;height:14px;display:block}
#asst-close:hover{color:var(--text);border-color:var(--muted)}
#asst-close:active{transform:scale(.92)}
.asst-msgs{flex:1;overflow-y:auto;padding:14px;display:flex;
  flex-direction:column;gap:10px;overscroll-behavior:contain}
.asst-msg{max-width:90%;padding:10px 13px;border-radius:16px;
  font-size:.92rem;line-height:1.55;overflow-wrap:anywhere}
.asst-msg.bot{align-self:flex-start;background:var(--bg);
  border:1px solid var(--line);border-bottom-left-radius:6px}
.asst-msg.user{align-self:flex-end;background:var(--accent);color:#fff;
  border-bottom-right-radius:6px}
.asst-hit{margin-top:8px;background:var(--card);border:1px solid var(--line);
  border-radius:12px;overflow:hidden}
.asst-hit>button{display:block;width:100%;text-align:left;background:none;
  border:0;padding:9px 11px;cursor:pointer;font:inherit;color:inherit;
  transition:background-color .15s}
.asst-hit>button:hover{background:var(--accent-soft)}
.asst-hit-title{font-weight:720;font-size:.92rem;line-height:1.45}
.asst-hit-meta{color:var(--muted);font-size:.76rem;margin-top:3px;line-height:1.45}
.asst-tl{border-top:1px solid var(--line);padding:8px 11px 10px;
  font-size:.8rem;line-height:1.5}
.asst-tl-title{font-weight:750;font-size:.76rem;color:var(--accent);
  letter-spacing:.06em;margin-bottom:5px}
.asst-tl-node{position:relative;padding-left:14px;margin:5px 0;color:var(--muted)}
.asst-tl-node::before{content:"";position:absolute;left:2px;top:.52em;
  width:6px;height:6px;border-radius:50%;background:var(--accent)}
.asst-tl-node b{color:var(--text);font-weight:700;margin-right:6px}
.asst-quick{display:flex;flex-wrap:wrap;gap:6px;padding:2px 12px 0;flex:none}
.asst-quick button{border:1px solid var(--line);background:transparent;
  color:var(--muted);border-radius:999px;padding:6px 11px;cursor:pointer;
  font:inherit;font-size:.8rem;font-weight:650;
  transition:color .15s,border-color .15s,background-color .15s}
.asst-quick button:hover{color:var(--accent);
  border-color:color-mix(in srgb,var(--accent) 45%,var(--line));
  background:var(--accent-soft)}
.asst-quick button:active{transform:scale(.95)}
.asst-form{display:flex;gap:8px;padding:12px;flex:none;
  border-top:1px solid var(--line);margin-top:10px}
.asst-form input{flex:1;min-width:0;border:1px solid var(--line);
  border-radius:999px;padding:10px 15px;background:var(--bg);color:var(--text);
  font:inherit;font-size:.95rem;outline:none}
.asst-form input:focus{border-color:var(--accent);
  box-shadow:0 0 0 3px var(--accent-soft)}
.asst-form button[type="submit"]{width:44px;height:44px;flex:none;border:0;
  border-radius:50%;background:var(--accent);color:#fff;cursor:pointer;
  display:flex;align-items:center;justify-content:center;padding:0;
  transition:filter .15s,transform .15s}
.asst-form button[type="submit"] svg{width:19px;height:19px;display:block}
.asst-form button[type="submit"]:hover{filter:brightness(1.08)}
.asst-form button[type="submit"]:active{transform:scale(.92)}
#list,#pending{display:grid;grid-template-columns:1fr;gap:16px;align-items:start}
#breaking{display:grid;grid-template-columns:1fr;gap:16px;align-items:start}
#list,#pending,#breaking,#sources-wrap{transition:opacity .16s ease,transform .16s ease}
.list-switching{opacity:0!important;transform:translateY(6px)}
@keyframes card-in{from{opacity:0;transform:translateY(10px)}to{opacity:1;transform:none}}
@keyframes fade-in{from{opacity:0}to{opacity:1}}
.card{--cat:var(--accent);background:var(--card);border:1px solid var(--line);
  border-radius:var(--radius);
  padding:18px;display:flex;flex-direction:column;gap:8px;min-width:0;
  box-shadow:var(--shadow);
  animation:card-in .34s ease both;
  transition:transform .16s ease,border-color .16s ease,box-shadow .16s ease,
  background-color .25s ease}
@media(hover:hover) and (pointer:fine){
  .card:hover{transform:translateY(-2px);
    border-color:color-mix(in srgb,var(--text) 22%,var(--line))}
  .tabs>button:hover{color:var(--text)}
  .settings-wrap>summary:hover{color:var(--text)}
  .load-more button:hover{border-color:var(--accent);color:var(--accent);
    transform:translateY(-1px)}
            #back-top:hover{background:var(--accent);color:#fff}
            #back-top:hover svg{transform:translateY(-3px)}
}
.card:active{transform:scale(.995)}
.breaking{box-shadow:inset 0 3px 0 var(--accent),var(--shadow)}
.card-body{display:contents}
.badge{display:inline-flex;align-items:center;height:23px;box-sizing:border-box;
  font-size:.72rem;font-weight:700;letter-spacing:.04em;line-height:1;
  border-radius:999px;padding:0 9px;margin-right:8px;vertical-align:middle;
  border:1px solid transparent;background:var(--accent-soft);color:var(--accent)}
.b-multi{background:transparent;
  border-color:color-mix(in srgb,#4a7a64 45%,var(--line));
  color:color-mix(in srgb,#4a7a64 82%,var(--text))}
.b-syn,.b-auth{background:transparent;border-color:var(--line);color:var(--muted)}
.b-pend{background:transparent;border:1px solid var(--line);color:var(--muted)}
.cat-label{display:inline-flex;align-items:center;gap:5px;font-weight:650;
  height:23px;box-sizing:border-box;vertical-align:middle;
  padding:0;line-height:1;color:var(--muted)}
.cat-label::before{content:"";width:6px;height:6px;flex:none;
  border-radius:50%;background:var(--cat)}
.meta{color:var(--muted);font-size:.82rem;line-height:1.35}
.card-top,.detail-top{display:flex;align-items:center;flex-wrap:wrap;gap:2px 0}
.card-top .meta,.detail-top .meta{display:inline-flex;align-items:center;
  min-height:23px;line-height:1.2}
.title{font-size:1.08rem;font-weight:750;line-height:1.45;letter-spacing:.01em}
.title-btn{background:none;border:0;padding:4px 0;margin:0;font:inherit;color:inherit;
  text-align:left;cursor:pointer;min-height:calc(1.45em*2 + 8px);
  display:-webkit-box;-webkit-line-clamp:2;-webkit-box-orient:vertical;
  overflow:hidden;transition:color .15s ease}
.title a{display:-webkit-box;-webkit-line-clamp:2;-webkit-box-orient:vertical;
  overflow:hidden;min-height:calc(1.45em*2)}
.meta-src{white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
.title-btn:active{opacity:.65}
.title-btn:hover{color:var(--accent)}
.title-btn:focus-visible,.thumb-btn:focus-visible,button:focus-visible,
a:focus-visible{outline:2px solid var(--accent);outline-offset:2px}
.excerpt{color:var(--muted);font-size:.93rem;display:-webkit-box;
  -webkit-line-clamp:3;-webkit-box-orient:vertical;overflow:hidden}
.card-spacer{margin-top:auto;min-height:42px}
.thumb-btn{order:-1;position:relative;background:none;border:0;padding:0;
  cursor:pointer;width:100%;display:block;border-radius:12px;overflow:hidden;
  aspect-ratio:16/9;flex:none}
.thumb-btn:active{opacity:.85}
/* 無圖佔位：編輯風欄目封面。分類色雙色漸層＋柔和光暈、圓點紋理
   （向右上淡出）、同心圓環、分類線條圖示大圖壓右側、品牌字距與
   分類大字、底部英文小字＋細線。變化（ph-v0~3）依新聞 id 決定。 */
.thumb-ph{position:absolute;inset:0;overflow:hidden;color:#fff;
  box-shadow:inset 0 0 0 1px rgba(255,255,255,.14);
  background:
    radial-gradient(circle at 88% 8%,rgba(255,255,255,.16),transparent 46%),
    radial-gradient(circle at 4% 104%,rgba(0,0,0,.42),transparent 52%),
    linear-gradient(var(--ph-angle,135deg),
      color-mix(in srgb,var(--cat) 52%,#2a2d33 48%) 0%,
      color-mix(in srgb,var(--cat) 62%,#17191d 38%) 52%,
      color-mix(in srgb,var(--cat) 34%,#0e0f12 66%) 100%)}
.thumb-ph::before{content:"";position:absolute;inset:0;
  background-image:radial-gradient(rgba(255,255,255,.20) 1px,transparent 1.5px);
  background-size:14px 14px;background-position:var(--ph-tex,0) var(--ph-tex,0);
  -webkit-mask-image:linear-gradient(215deg,#000 0%,transparent 62%);
  mask-image:linear-gradient(215deg,#000 0%,transparent 62%)}
.thumb-ph-frame{position:absolute;inset:9px;border:1px solid rgba(255,255,255,.20);
  border-radius:7px;pointer-events:none}
.thumb-ph-ring{position:absolute;right:-13%;top:-42%;width:66%;aspect-ratio:1;
  border:1px solid rgba(255,255,255,.24);border-radius:50%}
.thumb-ph-ring::before{content:"";position:absolute;inset:15%;
  border:1px solid rgba(255,255,255,.15);border-radius:50%}
.thumb-ph-ring::after{content:"";position:absolute;inset:32%;
  border:1px dashed rgba(255,255,255,.13);border-radius:50%}
.thumb-ph-icon{position:absolute;width:60%;height:auto;aspect-ratio:1;
  color:rgba(255,255,255,.40);fill:rgba(255,255,255,.05);
  filter:drop-shadow(0 6px 14px rgba(0,0,0,.18));
  transition:transform .45s cubic-bezier(.2,.7,.2,1)}
.ph-v0 .thumb-ph-icon{right:-5%;bottom:-20%}
.ph-v1 .thumb-ph-icon{right:3%;top:-24%;width:56%;transform:rotate(-6deg)}
.ph-v1 .thumb-ph-ring{right:auto;left:-18%;top:auto;bottom:-52%}
.ph-v2 .thumb-ph-icon{right:-15%;top:4%;width:72%;transform:rotate(5deg)}
.ph-v3 .thumb-ph-icon{right:9%;bottom:-28%;width:64%}
.ph-v3 .thumb-ph-ring{right:-4%;top:auto;bottom:-58%}
@media(hover:hover) and (pointer:fine){
  .card:hover .ph-v0 .thumb-ph-icon{transform:translate(-4px,-4px) scale(1.03)}
  .card:hover .ph-v1 .thumb-ph-icon{transform:rotate(-6deg) translate(-3px,4px) scale(1.03)}
  .card:hover .ph-v2 .thumb-ph-icon{transform:rotate(5deg) translate(-5px,0) scale(1.03)}
  .card:hover .ph-v3 .thumb-ph-icon{transform:translate(-3px,-5px) scale(1.03)}
}
.thumb-ph-top{position:absolute;top:15px;left:19px;right:19px;
  display:flex;align-items:baseline;justify-content:space-between;gap:12px}
.thumb-ph-brand{font-size:.74rem;font-weight:850;letter-spacing:.52em;
  color:rgba(255,255,255,.95)}
.thumb-ph-issue{font-size:.56rem;font-weight:700;letter-spacing:.34em;
  color:rgba(255,255,255,.68);white-space:nowrap}
.thumb-ph-cat{position:absolute;left:19px;bottom:36px;
  font-size:1.95rem;font-weight:900;letter-spacing:.20em;line-height:1.1;
  color:rgba(255,255,255,.97);text-shadow:0 2px 14px rgba(0,0,0,.22)}
.ph-v2 .thumb-ph-cat{font-size:2.15rem}
.thumb-ph-foot{position:absolute;left:19px;right:19px;bottom:16px;
  display:flex;align-items:center;gap:12px}
.thumb-ph-en{font-size:.62rem;font-weight:750;letter-spacing:.36em;
  color:rgba(255,255,255,.86);white-space:nowrap}
.thumb-ph-line{flex:1;height:1px;
  background:linear-gradient(90deg,rgba(255,255,255,.70),rgba(255,255,255,0))}
.thumb{position:absolute;inset:0;width:100%;height:100%;aspect-ratio:16/9;
  object-fit:cover;border-radius:12px;display:block;background:var(--line);
  opacity:0;transition:opacity .35s ease}
.thumb.loaded,img.thumb:not([data-fade]){opacity:1}
details{margin-top:auto;padding-top:6px}
summary{cursor:pointer;color:var(--muted);font-size:.88rem;font-weight:600;
  min-height:44px;display:flex;align-items:center;gap:6px;list-style:none;
  transition:color .15s ease}
summary::-webkit-details-marker{display:none}
.chev{flex:none;width:8px;height:8px;margin-left:auto;
  border-right:2px solid currentColor;border-bottom:2px solid currentColor;
  transform:rotate(45deg);transition:transform .2s ease}
details[open]>summary .chev{transform:rotate(225deg)}
.settings-wrap>summary .chev{margin-left:2px}
/* 事件脈絡展開：簡約膠囊圖標按鈕（時間線 SVG＋節點數＋小箭頭），
   取代整行文字；完整說明保留在 aria-label/title。展開時箭頭旋轉、
   圖示翻轉、按鈕轉品牌藍。::after 擴大觸控區但不佔版面。 */
.card details>summary.tl-toggle{position:relative;display:inline-flex;
  align-items:center;gap:5px;width:fit-content;min-width:48px;min-height:36px;
  padding:4px 11px 4px 9px;border:1px solid var(--line);border-radius:999px;
  background:transparent;color:var(--muted);font-size:.78rem;font-weight:700;
  line-height:1;-webkit-tap-highlight-color:transparent;
  transition:color .15s ease,border-color .15s ease,background-color .15s ease,
  transform .15s ease}
.card details>summary.tl-toggle::after{content:"";position:absolute;
  inset:-6px -4px}
.tl-icon{width:15px;height:15px;flex:none;display:block;
  transition:transform .25s ease}
.tl-count{font-variant-numeric:tabular-nums;letter-spacing:.02em}
.card details>summary.tl-toggle .chev{width:6px;height:6px;margin-left:1px;
  border-right-width:1.6px;border-bottom-width:1.6px}
@media(hover:hover){
  .card details>summary.tl-toggle:hover{color:var(--accent);
    border-color:color-mix(in srgb,var(--accent) 45%,var(--line));
    background:var(--accent-soft)}
}
.card details>summary.tl-toggle:active{transform:scale(.94)}
.card details>summary.tl-toggle:focus-visible{outline:2px solid var(--accent);
  outline-offset:2px}
.card details[open]>summary.tl-toggle{color:var(--accent);
  border-color:color-mix(in srgb,var(--accent) 45%,var(--line));
  background:var(--accent-soft)}
.card details[open]>summary.tl-toggle .tl-icon{transform:rotate(180deg)}
details[open]>.timeline,details[open]>#pending{animation:fade-in .25s ease both}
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
.timeline>div.stage-node::before{background:var(--card);border:2px solid var(--accent);
  width:6px;height:6px;left:-25px;box-shadow:none}
.node-time{display:inline-block;font-weight:800;color:var(--accent);margin-right:8px;white-space:nowrap;line-height:1.35;vertical-align:baseline}
.node-time.stage{color:var(--muted);font-weight:700}
.timeline-note{color:var(--muted);font-size:.82rem;margin:8px 0 0}
.node-outlets{color:var(--muted);font-size:.85rem}
.node-para{margin:4px 0 0;line-height:1.65}
.b-new{background:transparent;border:1px solid var(--line);color:var(--muted)}
.card-actions{display:flex;gap:8px;align-items:center;margin-top:8px}
.mini-btn{display:inline-flex;align-items:center;justify-content:center;gap:6px;
  min-height:40px;min-width:104px;text-align:center;line-height:1.2;
  border:1px solid var(--line);background:var(--card);
  color:var(--text);border-radius:999px;padding:6px 14px;cursor:pointer;
  font-size:.88rem;font-weight:700;
  transition:transform .15s ease,border-color .15s ease,color .15s ease,
  background-color .15s ease}
.mini-btn:active{transform:scale(.95)}
/* 豬包小花園：專屬小頁面（頁首＋書籍搜尋＋社群入口）＋原文傳送按鈕。
   視覺與新聞區有區別（暖色花園調）但沿用全站字體與圓角，不違和。 */
body.garden-mode{background:linear-gradient(180deg,#f3efe4 0,var(--bg) 340px)}
@media (prefers-color-scheme:dark){
  :root:not([data-theme="light"]) body.garden-mode{
    background:linear-gradient(180deg,#23211a 0,var(--bg) 340px)}
}
:root[data-theme="dark"] body.garden-mode{
  background:linear-gradient(180deg,#23211a 0,var(--bg) 340px)}
.garden-page{margin:0 0 20px}
.garden-back{display:inline-flex;align-items:center;gap:6px;min-height:40px;
  margin:0 0 10px;padding:4px 14px 4px 10px;border:1px solid var(--line);
  border-radius:999px;background:var(--card);color:var(--text);
  font-size:.88rem;font-weight:700;cursor:pointer;
  transition:border-color .15s,color .15s,transform .15s}
.garden-back:hover{border-color:#8a7a5c;color:#8a7a5c}
.garden-back:active{transform:scale(.96)}
.garden-hero{position:relative;overflow:hidden;border:1px solid #ddd3ba;
  border-radius:calc(var(--radius) + 6px);padding:26px 22px 22px;
  background:linear-gradient(150deg,#f7f1de 0,#efe6cf 55%,#e6ddc4 100%);
  color:#3d3627}
.garden-hero-art{position:absolute;right:-8px;bottom:-14px;width:min(46%,260px);
  opacity:.9;pointer-events:none}
.garden-hero-en{font-size:.72rem;font-weight:800;letter-spacing:.34em;
  color:#8a7a5c}
.garden-hero h2{margin:6px 0 8px;font-size:2rem;line-height:1.15;
  font-weight:900;letter-spacing:.02em;color:#332c1e}
.garden-hero p{margin:0;max-width:34em;font-size:.95rem;line-height:1.7;
  color:#5c5340}
.garden-search{margin-top:16px;padding:16px;border:1px solid var(--line);
  border-radius:var(--radius);background:var(--card)}
.garden-search h3{margin:0 0 4px;font-size:1.02rem;font-weight:850}
.garden-search .hint{margin:0 0 12px;color:var(--muted);font-size:.86rem;
  line-height:1.6}
.garden-search-form{display:flex;gap:8px}
.garden-search-form input{flex:1;min-width:0;min-height:48px;
  border:1px solid var(--line);border-radius:999px;background:var(--bg);
  color:var(--text);padding:8px 18px;font-size:1rem;outline:none}
.garden-search-form input:focus{border-color:#8a7a5c;
  box-shadow:0 0 0 3px rgba(138,122,92,.18)}
.garden-search-form button{flex:none;min-height:48px;padding:8px 22px;
  border:0;border-radius:999px;background:#6f6248;color:#fff;
  font-size:.96rem;font-weight:800;cursor:pointer;
  transition:filter .15s,transform .15s}
.garden-search-form button:hover{filter:brightness(1.1)}
.garden-search-form button:active{transform:scale(.96)}
.garden-search-form button:disabled{opacity:.55;cursor:wait}
.garden-results{margin-top:14px}
.garden-results:empty{display:none}
.garden-results h4{margin:18px 0 8px;font-size:.92rem;font-weight:850;
  color:var(--text)}
.garden-results h4:first-child{margin-top:2px}
.garden-status{color:var(--muted);font-size:.92rem;line-height:1.65}
.book-card{display:flex;gap:14px;padding:14px;border:1px solid var(--line);
  border-radius:var(--radius);background:var(--bg);margin-bottom:10px}
.book-cover{flex:none;width:76px;height:108px;border-radius:8px;
  object-fit:cover;background:#e9e2cf;border:1px solid var(--line)}
.book-cover-ph{display:flex;align-items:center;justify-content:center;
  color:#8a7a5c;font-size:.72rem;font-weight:800;letter-spacing:.12em;
  text-align:center;padding:6px}
.book-main{min-width:0;flex:1}
.book-title{font-weight:850;font-size:1.02rem;line-height:1.45}
.book-sub{color:var(--muted);font-size:.86rem;margin-top:2px;line-height:1.5}
.book-meta{margin-top:7px;font-size:.88rem;line-height:1.75;color:var(--text)}
.book-meta .k{color:var(--muted);font-weight:700;margin-right:6px}
.book-future{display:inline-block;padding:1px 9px;border-radius:999px;
  background:#6f6248;color:#fff;font-size:.76rem;font-weight:800;
  vertical-align:1px;margin-left:6px}
.book-desc{margin-top:7px;color:var(--muted);font-size:.9rem;line-height:1.7}
.book-src{margin-top:8px;color:var(--muted);font-size:.78rem}
.book-src a{color:#6f6248;font-weight:700}
.garden-hit{display:block;padding:11px 14px;border:1px solid var(--line);
  border-radius:var(--radius);background:var(--bg);margin-bottom:8px;
  color:var(--text);text-decoration:none}
.garden-hit:hover{border-color:#8a7a5c}
.garden-hit .t{font-weight:750;line-height:1.5}
.garden-hit .m{color:var(--muted);font-size:.8rem;margin-top:3px}
.store-links{display:grid;grid-template-columns:repeat(auto-fill,minmax(150px,1fr));
  gap:8px}
.store-links a{display:flex;flex-direction:column;gap:2px;padding:11px 14px;
  border:1px solid var(--line);border-radius:var(--radius);
  background:var(--bg);color:var(--text);text-decoration:none;
  transition:border-color .15s,transform .15s}
.store-links a:hover{border-color:#8a7a5c}
.store-links a:active{transform:scale(.98)}
.store-links .s{font-weight:800;font-size:.94rem}
.store-links .d{color:var(--muted);font-size:.78rem}
.garden-social{margin-top:16px;padding:16px;border:1px solid var(--line);
  border-radius:var(--radius);background:var(--card);color:var(--muted);
  font-size:.9rem;line-height:1.65}
.garden-social h3{margin:0 0 4px;font-size:1.02rem;font-weight:850;
  color:var(--text)}
.garden-links{display:flex;flex-wrap:wrap;gap:8px;margin-top:10px}
.garden-links a{display:inline-flex;align-items:center;min-height:40px;
  padding:4px 14px;border:1px solid var(--line);border-radius:999px;
  color:var(--text);text-decoration:none;font-size:.88rem;font-weight:650;
  background:var(--bg);transition:border-color .15s,color .15s}
.garden-links a:hover{border-color:#8a7a5c;color:#8a7a5c}
@media (max-width:640px){
  .garden-hero{padding:22px 18px 20px}
  .garden-hero h2{font-size:1.7rem}
  .garden-hero-art{width:150px;opacity:.55}
  .garden-hero p{max-width:78%}
  .garden-search,.garden-social{padding:14px}
  .garden-search-form button{padding:8px 18px}
  .book-card{gap:11px;padding:12px}
  .book-cover{width:62px;height:88px}
  .store-links{grid-template-columns:1fr 1fr}
}
/* 蜂蜜森林可愛風（原創蜂蜜罐/蜜蜂/森林元素，暖黃＋紅色小點綴，
   不使用任何角色圖像或商標圖案）：圓潤字體感、蜂蜜滴邊、圓角卡片。 */
.garden-page,body.garden-mode #list,body.garden-mode #list-title{
  font-family:ui-rounded,"SF Pro Rounded","Baloo 2","jf-openhuninn",
  "Noto Sans TC","PingFang TC",system-ui,sans-serif}
body.garden-mode{
  background:
    radial-gradient(rgba(217,154,43,.14) 1.6px,transparent 2.2px) 0 0/22px 22px,
    linear-gradient(180deg,#fdf3d7 0,var(--bg) 380px)}
@media (prefers-color-scheme:dark){
  :root:not([data-theme="light"]) body.garden-mode{
    background:
      radial-gradient(rgba(242,182,60,.10) 1.6px,transparent 2.2px) 0 0/22px 22px,
      linear-gradient(180deg,#2b2415 0,var(--bg) 380px)}}
:root[data-theme="dark"] body.garden-mode{
  background:
    radial-gradient(rgba(242,182,60,.10) 1.6px,transparent 2.2px) 0 0/22px 22px,
    linear-gradient(180deg,#2b2415 0,var(--bg) 380px)}
.garden-hero{border:2px solid #f0cf8a;border-radius:28px;
  background:
    radial-gradient(circle at 88% 12%,rgba(255,255,255,.75),transparent 42%),
    linear-gradient(150deg,#fff6da 0,#ffe9ae 52%,#ffd97a 100%);
  box-shadow:0 10px 28px rgba(185,122,30,.16)}
.garden-hero::before{content:"";position:absolute;top:0;left:0;right:0;
  height:14px;pointer-events:none;
  background:
    radial-gradient(circle at 18px -4px,#f2b63c 13px,transparent 14px) 0 0/52px 18px repeat-x,
    linear-gradient(180deg,#f2b63c 6px,transparent 6px)}
.garden-hero-en{color:#c94f4f}
.garden-hero h2{color:#5a3d10}
.garden-hero p{color:#7a5a24}
.garden-back{border:2px solid #f0cf8a;background:#fff8e6;color:#7a5210}
.garden-back:hover{border-color:#c94f4f;color:#c94f4f}
.garden-search,.garden-social{border:2px solid #f0d9a0;border-radius:24px;
  background:color-mix(in srgb,var(--card) 88%,#ffedb8)}
.garden-search h3::before{content:"🍯 "}
.garden-social h3::before{content:"🐝 "}
.garden-search-form input{border:2px solid #f0cf8a;background:var(--card)}
.garden-search-form input:focus{border-color:#f2b63c;
  box-shadow:0 0 0 4px rgba(242,182,60,.25)}
.garden-search-form button{background:#f2b63c;color:#5a3d10;
  box-shadow:0 4px 0 #c98a1e}
.garden-search-form button:hover{background:#ffc44d;filter:none}
.garden-search-form button:active{transform:translateY(3px);
  box-shadow:0 1px 0 #c98a1e}
.book-card,.garden-hit,.store-links a{border:2px solid #f0d9a0;
  border-radius:20px;background:color-mix(in srgb,var(--card) 90%,#ffedb8)}
.book-cover{background:#ffedb8;border-color:#f0cf8a;border-radius:12px}
.book-cover-ph{color:#b97a1e}
.book-future{background:#c94f4f}
.book-src a{color:#b97a1e}
.store-links a:hover,.garden-hit:hover{border-color:#f2b63c;
  transform:translateY(-1px)}
.garden-links a{border:2px solid #f0d9a0;background:#fff8e6;color:#7a5210}
.garden-links a:hover{border-color:#c94f4f;color:#c94f4f}
body.garden-mode #list-title{color:#b97a1e}
body.garden-mode #list-title::before{content:"🌼 "}
body.garden-mode .card{border:2px solid #f0d9a0;border-radius:24px;
  background:color-mix(in srgb,var(--card) 90%,#ffedb8)}
body.garden-mode .thumb-ph{
  background:
    radial-gradient(circle at 88% 8%,rgba(255,255,255,.35),transparent 46%),
    radial-gradient(rgba(255,255,255,.35) 1.6px,transparent 2.2px) 0 0/18px 18px,
    linear-gradient(var(--ph-angle,135deg),#f7c65c 0%,#eda93a 55%,#d98f24 100%);
  color:#5a3d10}
body.garden-mode .thumb-ph-icon{color:rgba(90,61,16,.55);
  fill:rgba(255,248,230,.35)}
body.garden-mode .thumb-ph-brand,body.garden-mode .thumb-ph-cat{
  color:#5a3d10;text-shadow:none}
body.garden-mode .thumb-ph-issue,body.garden-mode .thumb-ph-en{
  color:rgba(90,61,16,.72)}
body.garden-mode .thumb-ph-frame{border-color:rgba(90,61,16,.25);
  border-radius:14px}
body.garden-mode .garden-go{border:2px solid #f0cf8a;background:#fff8e6;
  color:#7a5210;font-weight:800}
body.garden-mode .garden-go:hover{border-color:#c94f4f;color:#c94f4f}
@media (prefers-color-scheme:dark){
  :root:not([data-theme="light"]) .garden-search,
  :root:not([data-theme="light"]) .garden-social,
  :root:not([data-theme="light"]) body.garden-mode .card{
    border-color:#5a471f}}
:root[data-theme="dark"] .garden-search,
:root[data-theme="dark"] .garden-social,
:root[data-theme="dark"] body.garden-mode .card{border-color:#5a471f}
/* 全屏專屬畫面：進入小花園後隱藏新聞頁首/工具列/頁尾/小助手，
   只留花園自己的背景、頁首、搜尋、連結與書訊列表，像另一個小空間。 */
body.garden-mode header,body.garden-mode .sticky-bar,body.garden-mode footer,
body.garden-mode #asst-fab,body.garden-mode #asst-panel,
body.garden-mode #back-top,body.garden-mode .offline-banner,
body.garden-mode #breaking-wrap,body.garden-mode #pending-wrap{
  display:none!important}
body.garden-mode{min-height:100dvh;background-attachment:fixed}
body.garden-mode::before{content:"";position:fixed;left:0;right:0;bottom:0;
  height:190px;pointer-events:none;z-index:0;opacity:.55;
  background:
    radial-gradient(ellipse 340px 150px at 8% 115%,#a9bd93 62%,transparent 63%),
    radial-gradient(ellipse 420px 180px at 52% 122%,#93ad7d 62%,transparent 63%),
    radial-gradient(ellipse 360px 160px at 94% 115%,#b5c69e 62%,transparent 63%)}
body.garden-mode main{position:relative;z-index:1;display:flex;
  flex-direction:column;padding-top:22px;padding-bottom:72px;
  min-height:100dvh}
body.garden-mode .garden-page{order:1}
body.garden-mode #list-title{order:2;margin-top:26px}
body.garden-mode #list{order:3}
body.garden-mode #main-more{order:4}
body.garden-mode #sources-wrap{order:5}
@keyframes garden-in{from{opacity:0;transform:translateY(26px) scale(.985)}
  to{opacity:1;transform:none}}
@keyframes garden-list-in{from{opacity:0;transform:translateY(18px)}
  to{opacity:1;transform:none}}
body.garden-mode .garden-page{animation:garden-in .5s cubic-bezier(.2,.8,.25,1) both}
body.garden-mode #list-title,body.garden-mode #list{
  animation:garden-list-in .55s .12s cubic-bezier(.2,.8,.25,1) both}
body.garden-leaving .garden-page,body.garden-leaving #list-title,
body.garden-leaving #list,body.garden-leaving #main-more{
  opacity:0;transform:translateY(16px) scale(.99);
  transition:opacity .26s ease,transform .26s ease}
@media (prefers-reduced-motion:reduce){
  body.garden-mode .garden-page,body.garden-mode #list-title,
  body.garden-mode #list{animation:none}
  body.garden-leaving .garden-page,body.garden-leaving #list-title,
  body.garden-leaving #list,body.garden-leaving #main-more{transition:none}}
@media (max-width:640px){
  body.garden-mode main{padding-top:16px}
  body.garden-mode::before{height:130px}
}
.garden-go{display:inline-flex;align-items:center;gap:5px;margin-top:8px;
  min-height:34px;padding:3px 13px;border:1px solid var(--line);
  border-radius:999px;color:var(--text);text-decoration:none;
  font-size:.84rem;font-weight:700;background:var(--bg);
  transition:border-color .15s,color .15s,transform .15s}
.garden-go:hover{border-color:var(--accent);color:var(--accent)}
.garden-go:active{transform:scale(.96)}
.mini-btn:hover{border-color:var(--accent);color:var(--accent)}
/* 顯示設定與頁籤同一基線：覆寫通用 details 的 margin-top:auto 與
   padding-top:6px（那會把 summary 推低 6px），字級/字體/行高與頁籤
   完全一致，高度固定為工具列高度並垂直置中。 */
details.settings-wrap{flex:none;display:flex;align-items:center;
  margin:0;padding:0;height:var(--bar-h)}
.settings-wrap>summary{display:inline-flex;align-items:center;gap:6px;
  height:var(--bar-h);min-height:0;padding:0;margin:0;
  font:inherit;font-size:var(--bar-font);line-height:1;
  font-weight:600;letter-spacing:.02em;color:var(--muted);list-style:none;
  transition:color .15s}
.settings-wrap>summary .sum-label{display:inline-flex;align-items:center;
  line-height:1}
.settings-wrap[open]>summary{color:var(--text)}
.settings-wrap>summary::-webkit-details-marker{display:none}
.settings{position:absolute;right:0;left:auto;top:calc(100% + 6px);z-index:40;
  display:flex;gap:10px;align-items:center;flex-wrap:wrap;
  width:min(430px,100%);max-width:calc(100vw - 28px);padding:14px;
  background:var(--card);border:1px solid var(--line);border-radius:12px;
  box-shadow:0 18px 44px rgba(0,0,0,.18)}
.settings-wrap[open] .settings{animation:card-in .2s ease both}
.settings .group{display:inline-flex;gap:4px;align-items:center}
.settings .group>span{color:var(--muted);font-size:.82rem;font-weight:700}
.settings button{min-height:36px;border:1px solid var(--line);background:var(--card);
  color:var(--text);border-radius:999px;padding:5px 12px;cursor:pointer;
  font-size:.85rem;font-weight:600;transition:transform .15s ease,
  background-color .15s ease,color .15s ease,border-color .15s ease}
.settings button:active{transform:scale(.95)}
.settings button.active{background:var(--accent);color:#fff;border-color:var(--accent)}
.offline-banner{width:var(--wrap);margin:0 auto;padding:0 16px;max-height:0;
  overflow:hidden;opacity:0;border:1px solid transparent;border-radius:14px;
  background:var(--accent-soft);font-size:.9rem;font-weight:600;
  transition:max-height .3s ease,opacity .3s ease,margin .3s ease,padding .3s ease}
.offline-banner.show{max-height:90px;opacity:1;margin-top:14px;padding:10px 16px;
  border-color:var(--accent)}
.sources-table{width:100%;border-collapse:collapse;background:var(--card);
  border:1px solid var(--line);border-radius:var(--radius);overflow:hidden}
.sources-table th,.sources-table td{padding:10px 12px;text-align:right;
  border-bottom:1px solid var(--line);font-size:.92rem}
.sources-table th:first-child,.sources-table td:first-child{text-align:left;font-weight:750}
.sources-table th{color:var(--muted);font-size:.82rem}
.report-line{color:var(--muted);font-size:.82rem;margin-top:20px;
  border-top:1px solid var(--line);padding-top:12px}
dialog#detail{border:1px solid var(--line);border-radius:22px;background:var(--card);
  color:var(--text);width:min(760px,92vw);max-width:760px;max-height:92dvh;
  padding:0;overflow:auto;box-shadow:0 24px 70px rgba(0,0,0,.28);
  overscroll-behavior:contain}
@keyframes dialog-in{from{opacity:0;transform:translateY(14px) scale(.98)}
  to{opacity:1;transform:none}}
@keyframes dialog-out{from{opacity:1;transform:none}
  to{opacity:0;transform:translateY(10px) scale(.985)}}
dialog#detail[open]{animation:dialog-in .24s cubic-bezier(.2,.8,.25,1) both}
dialog#detail.closing{animation:dialog-out .18s ease both}
dialog#detail::backdrop{background:rgba(0,0,0,.55);backdrop-filter:blur(4px);
  animation:fade-in .24s ease both}
dialog#detail.closing::backdrop{animation:dialog-out .18s ease both}
dialog#detail.swipe-back{box-shadow:-18px 0 44px rgba(0,0,0,.30);will-change:transform}
.detail-inner{padding:24px 28px 30px}
/* 關閉鈕獨佔圖片上方一列（正常流排版、右對齊），不浮動壓在圖片上，
   也不會超出畫面；捲動時 sticky 停在頂部內側，隨時可按。 */
.detail-close{position:sticky;top:10px;display:flex;align-items:center;
  justify-content:center;margin:0 0 12px auto;padding:0;
  border:1px solid color-mix(in srgb,var(--text) 14%,transparent);
  background:color-mix(in srgb,var(--card) 72%,transparent);
  -webkit-backdrop-filter:blur(14px) saturate(1.5);backdrop-filter:blur(14px) saturate(1.5);
  color:var(--muted);border-radius:999px;width:44px;height:44px;
  flex:none;line-height:1;cursor:pointer;z-index:5;-webkit-tap-highlight-color:transparent;
  box-shadow:0 1px 2px rgba(0,0,0,.05),0 8px 24px rgba(0,0,0,.10),inset 0 1px 0 color-mix(in srgb,#fff 55%,transparent);
  transition:color .22s ease,border-color .22s ease,background .22s ease,
    box-shadow .22s ease,transform .22s cubic-bezier(.2,.8,.25,1)}
.detail-close svg{width:16px;height:16px;display:block;
  transition:transform .32s cubic-bezier(.2,.8,.25,1)}
@media (hover:hover){
  .detail-close:hover{color:var(--text);
    border-color:color-mix(in srgb,var(--text) 30%,transparent);
    background:color-mix(in srgb,var(--card) 88%,transparent);
    box-shadow:0 2px 4px rgba(0,0,0,.06),0 12px 30px rgba(0,0,0,.14),inset 0 1px 0 color-mix(in srgb,#fff 55%,transparent)}
  .detail-close:hover svg{transform:rotate(90deg)}
}
.detail-close:active{transform:scale(.92);color:var(--text);
  background:color-mix(in srgb,var(--text) 8%,var(--card))}
.detail-close:focus-visible{outline:2px solid var(--accent);outline-offset:2px}
@media (prefers-reduced-motion:reduce){
  .detail-close,.detail-close svg{transition:none}
  .detail-close:hover svg{transform:none}
  .detail-close:active{transform:none}
}
.detail-img-wrap{aspect-ratio:16/9;border-radius:14px;overflow:hidden;
  background:linear-gradient(135deg,var(--accent-soft),var(--line))}
.detail-img{width:100%;height:100%;aspect-ratio:16/9;object-fit:cover;border-radius:14px;
  display:block;background:var(--line);opacity:0;transition:opacity .35s ease}
.detail-img.loaded{opacity:1}
.img-caption{color:var(--muted);font-size:.8rem;margin-top:7px}
.detail-title{font-size:clamp(1.35rem,3.4vw,1.8rem);font-weight:820;line-height:1.35;margin:12px 0 8px}
.detail-excerpt{margin:12px 0;white-space:pre-wrap}
.original{color:var(--muted);font-size:.9rem;border-left:3px solid var(--line);
  padding-left:12px;margin:12px 0}
.read-btn{display:inline-flex;align-items:center;justify-content:center;gap:6px;line-height:1.2;min-height:50px;background:var(--accent);
  color:#fff;text-decoration:none;border-radius:999px;padding:12px 24px;
  font-weight:750;margin:18px 0 4px;transition:filter .15s,transform .15s}
.read-btn:hover{filter:brightness(1.08);transform:translateY(-1px)}
@media(max-width:980px){.search-wrap{flex-basis:180px}}
@media(min-width:700px){
  #list,#pending{grid-template-columns:repeat(2,minmax(0,1fr))}
  #breaking{grid-template-columns:repeat(2,minmax(0,1fr))}
}
@media(min-width:700px){
  .excerpt{min-height:calc(1.6em*3)}
}
@media(min-width:1120px){
  #list,#pending{grid-template-columns:repeat(3,minmax(0,1fr))}
  .card{padding:20px}
}
@media(max-width:640px){
header{padding:20px 0 0}
.brand{gap:10px}h1{font-size:1.9rem}
h1::after{margin-top:7px}
.tagline{font-size:.9rem}
.dateline{margin-top:12px;padding:7px 0;font-size:.8rem;gap:4px 8px}
h2{margin:18px 0 10px}
  :root{--wrap:calc(100% - 28px);--radius:14px}
  /* 手機緊湊清單卡：左 92px 方形縮圖、右標題 2 行＋徽章/來源各一行，
     摘要省略（詳情看完整），時間線展開縮成右下小字連結。
     目標一屏約 5-6 則，卡片觸控高度約 112px。 */
  #list,#pending,#breaking{gap:10px}
  /* 第三欄專門預留給事件脈絡圖標按鈕：來源行與按鈕各佔一格、
     正常流排版，來源過長時在自己格內省略，永不重疊。 */
  .card{display:grid;grid-template-columns:92px minmax(0,1fr) auto;
    grid-template-rows:auto auto 32px auto;column-gap:12px;row-gap:2px;
    align-items:start;padding:10px 12px 10px 10px;position:relative}
  .thumb-btn{grid-column:1;grid-row:1/span 3;width:92px;height:92px;
    aspect-ratio:auto;border-radius:10px;align-self:start}
  .thumb{aspect-ratio:auto;border-radius:10px}
  .card-top{grid-column:2/-1;grid-row:1;display:flex;align-items:center;
    flex-wrap:nowrap;overflow:hidden;white-space:nowrap;line-height:1.3}
  .card .badge{font-size:.66rem;height:20px;padding:0 7px;margin-right:6px;flex:none}
  .card .cat-label{height:20px;padding:0 6px;line-height:1}
  .card-top .meta{min-height:20px}
  .card .meta{font-size:.76rem;overflow:hidden;text-overflow:ellipsis}
  /* 標題固定 2 行高：列高總和恆大於 92px 縮圖，展開時間線時
     整列內容不會壓到縮圖下緣，卡片高度也整齊一致。 */
  .card .title{grid-column:2/-1;grid-row:2;font-size:1rem;min-width:0;
    min-height:calc(1.38em*2 + 2px)}
  .card .title-btn{min-height:0;padding:1px 0;line-height:1.38}
  .card .title a{min-height:0;line-height:1.38}
  .card .meta-src{grid-column:2;grid-row:3;line-height:1.35;min-width:0;
    align-self:center}
  .card:not(:has(details)) .meta-src{grid-column:2/-1}
  .card .excerpt{display:none}
  .card .card-spacer{display:none}
  /* details 展開前後固定佔同一位置：跨滿整列、橫跨第 3-4 列，
     summary 永遠靠右（與來源行同列右側），展開的時間線在按鈕
     下方整列顯示，按鈕不位移。第 3 列固定 32px，展開多出的
     高度全進第 4 列，來源行也不會被推走。details 本身不攔截
     點擊（透明區蓋住來源行），只有按鈕與展開內容可點。 */
  .card details{grid-column:1/-1;grid-row:3/span 2;align-self:start;
    display:flex;flex-direction:column;align-items:flex-end;
    margin:0;padding:0;min-width:0;pointer-events:none}
  .card details>summary.tl-toggle{pointer-events:auto}
  .card details>.timeline-note,.card details>.timeline{
    align-self:stretch;pointer-events:auto}
  .card details:not([open])>.timeline-note,
  .card details:not([open])>.timeline{display:none}
  .card details>summary.tl-toggle{min-height:32px;font-size:.74rem;
    gap:4px;padding:3px 9px 3px 7px;white-space:nowrap}
  .card details>summary.tl-toggle .chev{margin-left:0}
  /* 小縮圖內的佔位封面縮放：隱藏英文欄目列，分類大字縮小 */
  .thumb-ph-frame{inset:5px;border-radius:5px}
  .thumb-ph-top{top:8px;left:10px;right:10px}
  .thumb-ph-brand{font-size:.52rem;letter-spacing:.34em}
  .thumb-ph-issue{display:none}
  .thumb-ph-cat{left:10px;bottom:12px;font-size:1.02rem;letter-spacing:.14em}
  .ph-v2 .thumb-ph-cat{font-size:1.12rem}
  .thumb-ph-foot{display:none}
  .sticky-inner{--bar-h:44px;--bar-font:.92rem;gap:0 12px}
  nav .tabs{gap:16px}
  .tabs>button{padding:0 1px}
  .tools{gap:12px;padding:0}
    .search-wrap{order:3;flex:1 1 100%;margin-left:0;padding:0 0 6px;min-height:40px}
  .search{height:34px}
    #back-top{right:14px;width:50px;height:50px;
      bottom:calc(76px + env(safe-area-inset-bottom))}
    #asst-fab{right:14px;width:50px;height:50px;
      bottom:calc(14px + env(safe-area-inset-bottom))}
    #asst-panel{left:0;right:0;bottom:0;width:100%;
      height:min(80dvh,640px);border-radius:20px 20px 0 0;border-bottom:0}
    .asst-form{padding-bottom:calc(12px + env(safe-area-inset-bottom))}
  dialog#detail{width:100vw;max-width:100vw;height:100dvh;max-height:100dvh;
    margin:0;border:0;border-radius:0}
  @keyframes dialog-in{from{opacity:.4;transform:translateY(36px)}
    to{opacity:1;transform:none}}
  @keyframes dialog-out{from{opacity:1;transform:none}
    to{opacity:.4;transform:translateY(36px)}}
  .settings{left:0;right:0;width:100%}
  .cat-panel{left:0;right:0;width:100%}
  .detail-inner{padding:18px 18px calc(26px + env(safe-area-inset-bottom))}
  .read-btn{width:100%;justify-content:center}
}
@media(prefers-reduced-motion:reduce){
  *,*::before,*::after{transition:none!important;animation:none!important;
    scroll-behavior:auto!important}
  .thumb,.detail-img{opacity:1!important}
}
</style>
</head>
<body>
<header>
<div class="brand"><h1>NOIZ</h1><div class="tagline">沒有噪音，只有事實。</div></div>
<div class="dateline">
<span>__DATE_LABEL__</span><span class="sep" aria-hidden="true">·</span>
<span>新聞 <strong>__STORY_COUNT__</strong> 則</span><span class="sep" aria-hidden="true">·</span>
<span class="multi">多來源確認 <strong>__MULTI_COUNT__</strong> 則</span><span class="sep" aria-hidden="true">·</span>
<span>更新於 __UPDATED_TIME__</span>
<button type="button" class="method" id="goto-sources" aria-expanded="false">驗證方法<span class="arrow" aria-hidden="true">→</span></button>
</div>
</header>
<div class="sticky-bar"><div class="sticky-inner">
<nav aria-label="新聞分類"><div class="tabs" id="tabs">
<button type="button" data-c="每日精選">每日精選</button>
<button type="button" data-c="全部" class="active">全部</button>
<button type="button" id="cat-btn" aria-haspopup="true" aria-expanded="false"><span id="cat-btn-label">分類</span><span class="chev" aria-hidden="true"></span></button>
</div><div class="cat-panel" id="cat-panel" role="menu" aria-label="選擇分類"></div></nav>
<label class="search-wrap"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round" aria-hidden="true"><circle cx="11" cy="11" r="7"/><path d="m20 20-3.8-3.8"/></svg><input class="search" id="q" type="search" placeholder="搜尋關鍵字或來源" aria-label="搜尋新聞"></label>
<div class="tools">
<details class="settings-wrap"><summary aria-expanded="false"><span class="sum-label" data-closed="顯示設定" data-open="收回設定">顯示設定</span><span class="chev" aria-hidden="true"></span></summary>
<div class="settings" aria-label="顯示設定">
<span class="group"><span>字級</span>
<button type="button" data-font-set="small">小</button>
<button type="button" data-font-set="medium">中</button>
<button type="button" data-font-set="large">大</button></span>
<span class="group"><span>主題</span>
<button type="button" data-theme-set="system">跟隨系統</button>
<button type="button" data-theme-set="light">淺色</button>
<button type="button" data-theme-set="dark">深色</button></span>
</div></details>
</div>
</div></div>
<div class="offline-banner" id="offline-banner" role="status"></div>
<main>
<section id="breaking-wrap"><h2>重要新聞快報</h2><div id="breaking"></div></section>
<h2 id="list-title">最新新聞</h2>
<section class="garden-page" id="garden-page" hidden aria-label="豬包小花園">
<button type="button" class="garden-back" id="garden-back"><span aria-hidden="true">←</span>回新聞首頁</button>
<div class="garden-hero">
<svg class="garden-hero-art" viewBox="0 0 260 160" fill="none" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">
<g stroke="#8a6a3b" stroke-width="2.5"><path d="M28 150V86M16 108l12-18 12 18M20 92l8-12 8 12" fill="#a9bd93"/><path d="M232 150V78M218 102l14-20 14 20M222 86l10-14 10 14" fill="#93ad7d"/></g>
<path d="M6 152h248" stroke="#c98a1e" stroke-width="3"/>
<g><path d="M96 78h68l8 58a10 10 0 0 1-10 11h-64a10 10 0 0 1-10-11Z" fill="#f7c65c" stroke="#b97a1e" stroke-width="3"/>
<path d="M92 78c0-12 17-18 38-18s38 6 38 18c-10 8-20 2-30 8-8 5-14-2-24-2-8 0-14 2-22-6Z" fill="#ffdf8e" stroke="#b97a1e" stroke-width="3"/>
<path d="M118 84v16a7 7 0 0 0 14 0V88" fill="#ffdf8e" stroke="#b97a1e" stroke-width="2.5"/>
<rect x="108" y="108" width="44" height="26" rx="8" fill="#fff8e6" stroke="#c94f4f" stroke-width="2.5"/>
<text x="130" y="126" text-anchor="middle" font-size="15" font-weight="800" fill="#c94f4f" stroke="none">蜂蜜</text></g>
<g stroke="#5a3d10" stroke-width="2"><ellipse cx="66" cy="48" rx="13" ry="10" fill="#ffd94d"/><path d="M61 39v18M70 39v18"/><ellipse cx="58" cy="34" rx="10" ry="6" fill="#ffffff" opacity=".85" transform="rotate(-24 58 34)"/><ellipse cx="74" cy="34" rx="10" ry="6" fill="#ffffff" opacity=".85" transform="rotate(24 74 34)"/><circle cx="57" cy="46" r="1.8" fill="#5a3d10" stroke="none"/><path d="M52 52q4 3 8 0" fill="none"/></g>
<g stroke="#5a3d10" stroke-width="1.8"><ellipse cx="196" cy="40" rx="10" ry="8" fill="#ffd94d"/><path d="M192 33v14M199 33v14"/><ellipse cx="189" cy="28" rx="8" ry="5" fill="#ffffff" opacity=".85" transform="rotate(-24 189 28)"/><ellipse cx="203" cy="28" rx="8" ry="5" fill="#ffffff" opacity=".85" transform="rotate(24 203 28)"/></g>
<path d="M40 66q14-12 28-4M178 62q12-10 24-3" stroke="#c98a1e" stroke-width="2" stroke-dasharray="1 7"/>
<g><circle cx="52" cy="128" r="6" fill="#e58aa0"/><circle cx="42" cy="136" r="6" fill="#f2b8c6"/><circle cx="62" cy="136" r="6" fill="#f2b8c6"/><circle cx="52" cy="135" r="4" fill="#ffe08a"/><path d="M52 142v10" stroke="#7d9b63" stroke-width="2.5"/></g>
<g><circle cx="208" cy="126" r="6" fill="#c94f4f"/><circle cx="198" cy="134" r="6" fill="#e58a8a"/><circle cx="218" cy="134" r="6" fill="#e58a8a"/><circle cx="208" cy="133" r="4" fill="#ffe08a"/><path d="M208 140v12" stroke="#7d9b63" stroke-width="2.5"/></g>
<circle cx="130" cy="26" r="15" fill="#fff0b8"/>
</svg>
<div class="garden-hero-en">HONEY FOREST GARDEN</div>
<h2>豬包小花園</h2>
<p>這是豬包自己的蜂蜜小花園：恐怖小說的新書上架、書評和社群分享都種在這裡，慢慢逛，看到喜歡的書就查查看哪裡買得到。🍯</p>
</div>
<div class="garden-search">
<h3>查一本書</h3>
<p class="hint">輸入書名，幫你整理作者、出版社、出版日期與簡介，並附上各書店的查詢入口。資料來自 Google Books、Open Library 與站內花園貼文。</p>
<form class="garden-search-form" id="garden-search-form">
<input id="garden-book-q" type="search" placeholder="輸入書名，例如：殘穢" aria-label="輸入書名查詢" autocomplete="off" enterkeyhint="search">
<button type="submit" id="garden-book-btn">查詢</button>
</form>
<div class="garden-results" id="garden-results" aria-live="polite"></div>
</div>
<div class="garden-social">
<h3>社群入口</h3>
書訊與書評來自 PTT marvel 恐怖板、Book 書籍板與獨步文化「恠」書系的公開來源，每 30 分鐘自動更新，標示為社群分享／出版社資訊，不做新聞交叉確認。IG／FB 貼文無法在靜態網站合法自動抓取，想看出版社社群最新消息，點下面入口過去：
<div class="garden-links">
<a href="https://www.facebook.com/ffoundation" target="_blank" rel="noopener">奇幻基地 FB</a>
<a href="https://www.instagram.com/ffoundation_book/" target="_blank" rel="noopener">奇幻基地 IG</a>
<a href="https://www.facebook.com/APEXPRESS" target="_blank" rel="noopener">獨步文化 FB</a>
<a href="https://www.ptt.cc/bbs/marvel/index.html" target="_blank" rel="noopener">PTT marvel 恐怖板</a>
<a href="https://www.books.com.tw/web/books_bmidm_0110/" target="_blank" rel="noopener">博客來恐怖／驚悚小說</a>
</div></div>
</section>
<div id="list">__INITIAL_CARDS__</div>
<div class="load-more" id="main-more">
  <button type="button" id="main-more-btn">載入更多</button>
  <span class="progress" id="main-progress" aria-live="polite"></span>
</div>
<details id="pending-wrap"><summary aria-expanded="false"><span class="sum-label" data-closed="展開待交叉確認（單一來源，尚未有其他媒體報導同一事件）" data-open="收合待交叉確認">展開待交叉確認（單一來源，尚未有其他媒體報導同一事件）</span><span class="chev" aria-hidden="true"></span></summary>
<div id="pending"></div>
<div class="load-more" id="pending-more">
  <button type="button" id="pending-more-btn">載入更多</button>
  <span class="progress" id="pending-progress" aria-live="polite"></span>
</div>
</details>
<section id="sources-wrap" hidden>
<h2>來源透明度</h2>
<p class="meta">本輪每個來源的報導量與驗證參與情形。驗證方式：同一事件被兩個以上獨立媒體以不同報導刊出為「多來源確認」；標題完全相同（多為轉載同一通訊稿）為「多家刊載」，不算獨立交叉確認；僅中央社或 BBC 報導為「單一權威來源」；其他單一來源列入「待交叉確認」，不混入主列表。中國官方媒體（新華社、人民日報、央視/CGTN、環球時報、中國新聞網等）標示為「中國官方媒體」，一般中國媒體標示為「中國媒體」；同一官方媒體體系的多家視為同一個獨立來源，不單獨構成多來源確認，須與其他獨立媒體交叉報導才算；單一中國官方來源比照一般單一來源列入待交叉確認。「新進展」標記表示該多來源事件在最近 3 小時內有新報導加入。「每日精選」取最近 24 小時最重要的 10 則：以驗證等級評分（多來源確認最高，其次多家刊載、單一權威來源），快報級事件、影響公共利益（政策、災害、戰爭外交、重大經濟、公共衛生、交通中斷）與時效性加權；同一分類最多 3 則，台灣與國際新聞都有代表。彩券開獎、星座運勢、例行天氣預報、例行股市收盤數字、廣告式內容與發票開獎等例行資訊不列入精選；娛樂新聞原則上不列入，僅多來源確認且具重要性者（重大頒獎結果、票房紀錄、知名人物逝世、國際級成就）可入選且最多 1 則，八卦與宣傳排除。標題只描述最重要的事實：移除欄目標籤、來源式前綴、情緒詞與詮釋性副題，過長標題截取主句；原文標題保留在詳情頁可查。「豬包小花園」為專屬分類，收錄 PTT marvel 恐怖板、Book 書籍板（恐怖相關）與獨步文化「恠」書系公開 RSS 的恐怖小說上架資訊、書評與社群分享，標示來源性質（社群分享／出版社資訊），不做新聞交叉確認、不進每日精選與快報；IG／FB 貼文因需登入與 API 權限無法自動抓取，分類頁提供出版社專頁連結入口。</p>
<div id="sources-table"></div>
</section>
</main>
<button type="button" id="back-top" aria-label="回到頂部" title="回到頂部"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.4" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M12 19V5M5 12l7-7 7 7"/></svg></button>
<button type="button" id="asst-fab" aria-label="開啟新聞小助手" aria-expanded="false" aria-controls="asst-panel" title="新聞小助手"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M21 11.5a8.38 8.38 0 0 1-.9 3.8 8.5 8.5 0 0 1-7.6 4.7 8.38 8.38 0 0 1-3.8-.9L3 21l1.9-5.7a8.38 8.38 0 0 1-.9-3.8 8.5 8.5 0 0 1 4.7-7.6 8.38 8.38 0 0 1 3.8-.9h.5a8.48 8.48 0 0 1 8 8v.5z"/><circle cx="8.2" cy="11.5" r=".6" fill="currentColor" stroke="none"/><circle cx="12" cy="11.5" r=".6" fill="currentColor" stroke="none"/><circle cx="15.8" cy="11.5" r=".6" fill="currentColor" stroke="none"/></svg></button>
<section id="asst-panel" hidden aria-label="新聞小助手">
<div class="asst-head"><div><strong>新聞小助手</strong><span>只查站內已驗證新聞，附來源</span></div>
<button type="button" id="asst-close" aria-label="關閉小助手"><svg viewBox="0 0 16 16" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" aria-hidden="true"><path d="M3.5 3.5l9 9M12.5 3.5l-9 9"/></svg></button></div>
<div class="asst-msgs" id="asst-msgs" aria-live="polite"></div>
<div class="asst-quick">
<button type="button" data-asst-q="今天有什麼重要新聞">今天有什麼重要新聞</button>
<button type="button" data-asst-q="最新快報">最新快報</button>
<button type="button" data-asst-q="台灣新聞">台灣新聞</button>
<button type="button" data-asst-q="國際新聞">國際新聞</button>
</div>
<form class="asst-form" id="asst-form">
<input id="asst-input" type="text" placeholder="輸入關鍵字或問題…" aria-label="向小助手提問" autocomplete="off" enterkeyhint="send">
<button type="submit" aria-label="送出"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.4" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M12 19V5M5 12l7-7 7 7"/></svg></button>
</form>
</section>
<footer>
<p>本站每 30 分鐘自動更新。驗證方式：同一事件被兩個以上獨立媒體以不同報導刊出，標示為「多來源確認」；多家媒體標題完全相同（通常轉載同一通訊稿）標示為「多家刊載」，不算獨立交叉確認；僅中央社或 BBC 報導者標示為「單一權威來源」；其他單一來源收在「待交叉確認」，不混入主列表。快報只放 6 小時內、多來源確認的重要新聞。</p>
<p>簡體來源以 OpenCC 轉為繁體；英文來源為機器翻譯，譯文僅供參考，內容以原文為準，詳情頁會附原文標題。圖片由各來源 RSS 提供，版權屬原始媒體所有。</p>
<p>詳情頁的「完整事實摘要」由系統從原文抽取少量關鍵事實句整理而成並標示出處，不重製新聞全文；「事件發展脈絡」依事件發生時間排序（相對時間以報導發布日換算為絕對日期），不是各家媒體的發布時間。實心點是確定時間，空心點是依順序詞判斷的背景／發展／後續階段，不假裝知道確切時間；有時間的節點不足時改以「背景與後續」呈現或不顯示。內容版權屬各原始媒體所有，完整報導請點連結至原文閱讀。</p>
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
function applySettings(){
  const font = localStorage.getItem("noiz-font") || "medium";
  const theme = localStorage.getItem("noiz-theme") || "system";
  document.documentElement.dataset.font = font;
  if(theme === "system") delete document.documentElement.dataset.theme;
  else document.documentElement.dataset.theme = theme;
  document.querySelectorAll("[data-font-set]").forEach(b=>
    b.classList.toggle("active", b.dataset.fontSet === font));
  document.querySelectorAll("[data-theme-set]").forEach(b=>
    b.classList.toggle("active", b.dataset.themeSet === theme));
}
try{ applySettings(); }catch(e){}
document.querySelectorAll("[data-font-set]").forEach(b=>
  b.addEventListener("click",()=>{
    const max = document.documentElement.scrollHeight - window.innerHeight;
    const ratio = max > 0 ? window.scrollY / max : 0;
    try{ localStorage.setItem("noiz-font", b.dataset.fontSet); }catch(e){}
    applySettings();
    requestAnimationFrame(()=>{
      const max2 = document.documentElement.scrollHeight - window.innerHeight;
      if(max2 > 0) window.scrollTo(0, ratio * max2);
    });
  }));
document.querySelectorAll("[data-theme-set]").forEach(b=>
  b.addEventListener("click",()=>{
    try{ localStorage.setItem("noiz-theme", b.dataset.themeSet); }catch(e){}
    applySettings();
  }));
function updateOffline(){
  const banner = $("offline-banner");
  if(navigator.onLine){ banner.classList.remove("show"); return; }
  banner.textContent = "目前離線，顯示最後一次載入的新聞（資料時間 "
    + fmt(DATA.generated_at) + "，台北時間）。";
  banner.classList.add("show");
}
window.addEventListener("online", updateOffline);
window.addEventListener("offline", updateOffline);
updateOffline();
function fmt(iso){ if(!iso) return ""; const d=new Date(iso);
  return d.toLocaleString("zh-TW",{timeZone:"Asia/Taipei",month:"numeric",day:"numeric",hour:"2-digit",minute:"2-digit",hour12:false}); }
const CAT_COLORS = {"台灣":"#4a7a64","國際":"#4a6396","兩岸":"#6a5f8a",
  "政治":"#96605c","經濟":"#8a7440","社會":"#96704e","科技":"#4e7d86",
  "健康":"#96687c","天氣災害":"#55688c","體育":"#5d7d52","文化":"#7d5f86",
  "娛樂":"#8f6274","豬包小花園":"#d99a2b","來源透明度":"#6f7278"};
function catColor(s){ return CAT_COLORS[s.category] || CAT_COLORS[s.region] || "#245bff"; }
function catLabel(s){ return s.category || s.region || "新聞"; }
const CAT_ART = __CAT_ART_JSON__;
const PH_ANGLES = [128,150,110,164];
function placeholderHtml(s){
  const label = catLabel(s);
  const icon = CAT_ART.icons[label] || CAT_ART.icons["新聞"];
  const en = CAT_ART.en[label] || "NEWS";
  let seed = 0; const id = String(s.id||"");
  for(let i=0;i<id.length;i++) seed += (i+1)*id.charCodeAt(i);
  const v = seed % 4, tex = (seed*7) % 14;
  return `<span class="thumb-ph ph-v${v}" aria-hidden="true"
    style="--ph-angle:${PH_ANGLES[v]}deg;--ph-tex:${tex}px">
    <span class="thumb-ph-frame"></span><span class="thumb-ph-ring"></span>
    <svg class="thumb-ph-icon" viewBox="0 0 64 64" fill="none" stroke="currentColor"
      stroke-width="1.6" stroke-linecap="round" stroke-linejoin="round">${icon}</svg>
    <span class="thumb-ph-top"><span class="thumb-ph-brand">NOIZ</span>
    <span class="thumb-ph-issue">FACTS ONLY</span></span>
    <span class="thumb-ph-cat">${esc(label)}</span>
    <span class="thumb-ph-foot"><span class="thumb-ph-en">${en}</span>
    <span class="thumb-ph-line"></span></span></span>`;
}
function badge(level){ const cls = level==="多來源確認"?"b-multi"
  : level==="多家刊載" ? "b-syn"
  : level==="待交叉確認" ? "b-pend" : "b-auth";
  return `<span class="badge ${cls}">${level}</span>`; }
function esc(s){ return (s||"").replace(/[&<>"']/g,c=>({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c])); }
function metaLine(s){
  const parts = [...new Set([s.region, s.category].filter(Boolean))];
  const label = catLabel(s);
  return parts.map(x=>x===label
      ? `<span class="cat-label">${esc(x)}</span>` : esc(x)).join("・")
    + "・" + fmt(s.latest);
}
function timelineTitle(s){
  return s.timeline_mode==="timeline" ? "事件發展脈絡"
       : s.timeline_mode==="background" ? "背景與後續" : "";
}
function nodesHtml(s){
  const nodes = s.timeline_nodes || [];
  if(!nodes.length || !timelineTitle(s)) return "";
  const note = s.timeline_mode==="timeline"
    ? "依事件發生時間排序；實心點為確定時間，空心點為背景／發展／後續階段。"
    : "依敘事階段整理；實心點為確定時間，空心點為背景／發展／後續階段。";
  return `<p class="timeline-note">${note}</p>`
    + nodes.map(n=>{
      const paras = n.paragraphs && n.paragraphs.length ? n.paragraphs
        : [{text:n.text, outlets:n.outlets}];
      const body = paras.length===1
        ? `${esc(paras[0].text)} <span class="node-outlets">（${paras[0].outlets.map(esc).join("、")}）</span>`
        : paras.map(p=>`<p class="node-para">${esc(p.text)} <span class="node-outlets">（${p.outlets.map(esc).join("、")}）</span></p>`).join("");
      return `<div class="${n.has_time?"":"stage-node"}"><span class="node-time${n.has_time?"":" stage"}">${esc(n.time_label)}</span>${body}</div>`;
    }).join("")
    + (s.timeline_note?`<p class="meta">${esc(s.timeline_note)}</p>`:"");
}
function reportLine(s){
  const parts = [...new Set(s.timeline.map(t=>`${esc(t.outlet)} ${fmt(t.time)}`))];
  return `<div class="report-line">報導來源：${parts.join("、")}</div>`;
}
function card(s, breaking, batchIndex){
  const delay = Math.min(batchIndex||0, 8) * 35;
  const idx = shown.push(s) - 1;
  const lead = s.timeline[s.timeline.length-1];
  const placeholder = placeholderHtml(s);
  const thumb = `<button class="thumb-btn" data-open="${idx}" aria-label="查看詳情：${esc(s.title)}">
    ${placeholder}${s.image ? `<img class="thumb" data-fade width="1600" height="900" src="${esc(s.image)}" alt="" loading="lazy" referrerpolicy="no-referrer"
      onload="this.classList.add('loaded')" onerror="this.remove()">` : ""}</button>`;
  return `<article class="card${breaking?" breaking":""}" data-card-id="${esc(s.id)}" style="--cat:${catColor(s)};animation-delay:${delay}ms">
    <div class="card-body">
    <div class="card-top"><span class="meta">${metaLine(s)}</span></div>
    <div class="title"><button class="title-btn" data-open="${idx}">${esc(s.title)}</button></div>
    <div class="meta meta-src">來源：${(s.outlet_labels||s.outlets).map(esc).join("、")}${s.translation_note?"・"+esc(s.translation_note):""}</div>
    <div class="excerpt">${esc(lead.excerpt||"")}</div>
    ${s.garden?`<a class="garden-go" href="${esc(s.lead_link)}" target="_blank" rel="noopener">原文傳送（${esc(s.lead_outlet)}）<span aria-hidden="true">↗</span></a>`:""}
    ${timelineTitle(s)&&(s.timeline_nodes||[]).length?`<details><summary class="tl-toggle" aria-expanded="false" aria-label="展開${timelineTitle(s)}（${s.timeline_nodes.length} 個節點）" title="展開${timelineTitle(s)}（${s.timeline_nodes.length} 個節點）" data-aria-closed="展開${timelineTitle(s)}（${s.timeline_nodes.length} 個節點）" data-aria-open="收合${timelineTitle(s)}"><svg class="tl-icon" viewBox="0 0 16 16" fill="none" stroke="currentColor" stroke-width="1.5" stroke-linecap="round" aria-hidden="true"><path d="M4.5 2v12"/><circle cx="4.5" cy="3.2" r="1.7" fill="currentColor" stroke="none"/><circle cx="4.5" cy="8" r="1.45"/><circle cx="4.5" cy="12.8" r="1.7" fill="currentColor" stroke="none"/><path d="M8.5 3.2h5M8.5 8h3.6M8.5 12.8h5"/></svg><span class="tl-count" aria-hidden="true">${s.timeline_nodes.length}</span><span class="chev" aria-hidden="true"></span></summary><div class="timeline">${nodesHtml(s)}</div></details>`:`<div class="card-spacer" aria-hidden="true"></div>`}
    </div>${thumb}
  </article>`;
}
function openDetail(s){
  try{ history.replaceState(null, "", "#story-" + s.id); }catch(e){}
  const facts = s.fact_summary || [];
  const excerpts = [...new Set(s.timeline.map(t=>t.excerpt).filter(Boolean))].slice(0,2);
  const summaryHtml = facts.length ? `
    <section class="fact-summary"><h2>完整事實摘要</h2>
      <ul>${facts.map(f=>`<li>${esc(f.text)}<span class="node-outlets">（${esc(f.outlet)}）</span></li>`).join("")}</ul>
      <div class="fact-note">事實摘要由系統整理自下列來源，完整報導請見原文。</div>
    </section>` : `
    <section class="fact-summary"><h2>${s.garden?"內容摘要":"新聞摘要"}</h2>
      ${excerpts.map(e=>`<p class="detail-excerpt">${esc(e)}</p>`).join("")}
      <div class="fact-note">目前僅能取得來源提供的摘要，完整報導請見原文。</div>
    </section>`;
  $("detail-body").innerHTML = `
    <button class="detail-close" id="detail-close" aria-label="關閉詳情"><svg viewBox="0 0 16 16" fill="none" stroke="currentColor" stroke-width="1.6" stroke-linecap="round" aria-hidden="true"><path d="M3.5 3.5l9 9M12.5 3.5l-9 9"/></svg></button>
    ${s.image?`<div class="detail-img-wrap"><img class="detail-img" width="1600" height="900" src="${esc(s.image)}" alt="" referrerpolicy="no-referrer"
      onload="this.classList.add('loaded')" onerror="this.remove()"></div>
      <div class="img-caption">圖片來源：${esc(s.image_outlet||s.lead_outlet)}</div>`:""}
    <div class="detail-top" style="margin-top:12px;--cat:${catColor(s)}">${badge(s.level)}<span class="meta">${metaLine(s)}</span></div>
    <h3 class="detail-title">${esc(s.title)}</h3>
    ${s.translation_note?`<div class="meta">${esc(s.translation_note)}${s.translation_note.includes("機器翻譯")?"，譯文僅供參考，以原文為準":""}</div>`:""}
    ${s.original_title?`<div class="original">原文標題：${esc(s.original_title)}</div>`:""}
    ${summaryHtml}
    <div class="meta">來源：${(s.outlet_labels||s.outlets).map(esc).join("、")}</div>
    <div class="meta verify-note">${s.garden?"來源性質":"驗證"}：${esc(s.level)}${s.has_new_progress?"・新進展（最近 3 小時內有新報導加入）":""} — ${esc({"多來源確認":"兩個以上獨立媒體以不同報導刊出同一事件","多家刊載":"多家媒體標題相同，多為轉載同一通訊稿，不算獨立交叉確認","單一權威來源":"僅中央社或 BBC 報導","待交叉確認":"目前僅單一來源，尚未有其他媒體報導同一事件","社群分享":"PTT 社群貼文，未經新聞交叉確認，內容以原文為準","出版社資訊":"出版社官方新書資訊，未經新聞交叉確認，內容以原文為準"}[s.level]||"")}</div>
    ${timelineTitle(s)&&(s.timeline_nodes||[]).length?`<h2>${timelineTitle(s)}</h2>
    <div class="timeline">${nodesHtml(s)}</div>`:""}
    <div class="card-actions">
      <button type="button" class="mini-btn" id="copy-link">複製連結</button>
    </div>
    <a class="read-btn" href="${esc(s.lead_link)}" target="_blank" rel="noopener">${s.garden?"原文傳送":"閱讀原文"}（${esc(s.lead_outlet)}）</a>
    ${reportLine(s)}`;
  const dlg = $("detail");
  if(!dlg.open){
    const sw = window.innerWidth - document.documentElement.clientWidth;
    document.documentElement.style.setProperty("--scrollbar-w", sw + "px");
    document.body.classList.add("dialog-open");
    dlg.classList.remove("closing");
    dlg.showModal();
    dlg.scrollTop = 0;
  }
  $("detail-close").addEventListener("click",closeDetail);
  $("copy-link").addEventListener("click",async e=>{
    const url = location.origin + location.pathname + "#story-" + s.id;
    try{ await navigator.clipboard.writeText(url);
         e.target.textContent = "已複製連結"; }
    catch(err){
      const ta = document.createElement("textarea");
      ta.value = url; document.body.appendChild(ta);
      ta.select(); document.execCommand("copy"); ta.remove();
      e.target.textContent = "已複製連結";
    }
    setTimeout(()=>{ e.target.textContent = "複製連結"; }, 2000);
  });
  $("detail-close").focus();
}
let closingDetail = false;
function closeDetail(instant){
  const dlg = $("detail");
  if(!dlg.open || closingDetail) return;
  const reduce = window.matchMedia("(prefers-reduced-motion: reduce)").matches;
  const finish = ()=>{
    closingDetail = false;
    dlg.classList.remove("closing","swipe-back");
    dlg.style.transform = ""; dlg.style.opacity = "";
    dlg.style.transition = ""; dlg.style.animation = "";
    if(dlg.open) dlg.close();
    document.body.classList.remove("dialog-open");
    try{ history.replaceState(null, "", location.pathname + location.search); }catch(e){}
  };
  if(reduce || instant){ finish(); return; }
  closingDetail = true;
  dlg.classList.add("closing");
  setTimeout(finish, 185);
}
$("detail").addEventListener("cancel",e=>{ e.preventDefault(); closeDetail(); });
/* 左緣右滑返回（iOS 邊緣手勢）：僅手機全屏詳情、觸控起始於左緣
   24px 內、向右滑動。頁面跟隨手指右移＋淡出；水平分量須明顯大於
   垂直分量才接管，避免與上下捲動衝突；放手未達門檻彈回，達門檻
   滑出關閉。不做往左滑關閉，避免誤觸。桌面滑鼠不受影響。 */
(function(){
  const dlg = $("detail");
  const EDGE = 24, THRESHOLD = 90;
  let startX = 0, startY = 0, dx = 0, tracking = false, dragging = false;
  const reduce = ()=>window.matchMedia("(prefers-reduced-motion: reduce)").matches;
  dlg.addEventListener("touchstart",e=>{
    if(!dlg.open || closingDetail || window.innerWidth > 760) return;
    const t = e.touches[0];
    if(t.clientX > EDGE) return;
    startX = t.clientX; startY = t.clientY; dx = 0;
    tracking = true; dragging = false;
  },{passive:true});
  dlg.addEventListener("touchmove",e=>{
    if(!tracking) return;
    const t = e.touches[0];
    dx = t.clientX - startX;
    const dy = t.clientY - startY;
    if(!dragging){
      if(Math.abs(dy) > 12 && Math.abs(dy) >= Math.abs(dx)){ tracking = false; return; }
      if(dx > 10 && dx > Math.abs(dy) * 1.5){
        dragging = true;
        dlg.style.animation = "none"; /* 避免開啟動畫 fill 覆蓋位移 */
        dlg.classList.add("swipe-back");
      }else return;
    }
    e.preventDefault();
    if(reduce()) return;
    const move = Math.max(0, dx);
    dlg.style.transition = "none";
    dlg.style.transform = `translateX(${move}px)`;
    dlg.style.opacity = String(1 - Math.min(move / window.innerWidth, 1) * 0.35);
  },{passive:false});
  const end = ()=>{
    if(!tracking) return;
    tracking = false;
    if(!dragging) return;
    dragging = false;
    const pass = dx > THRESHOLD || dx > window.innerWidth * 0.28;
    if(reduce()){ if(pass) closeDetail(true); else dlg.classList.remove("swipe-back"); return; }
    dlg.style.transition = "transform .24s cubic-bezier(.2,.8,.25,1),opacity .24s ease";
    if(pass){
      dlg.style.transform = "translateX(100%)";
      dlg.style.opacity = "0.4";
      setTimeout(()=>closeDetail(true), 240);
    }else{
      dlg.style.transform = ""; dlg.style.opacity = "";
      setTimeout(()=>{ dlg.classList.remove("swipe-back"); dlg.style.transition = ""; }, 250);
    }
  };
  dlg.addEventListener("touchend",end);
  dlg.addEventListener("touchcancel",end);
})();
function findStory(id){
  return shown.find(x=>x.id===id)
    || DATA.stories.find(x=>x.id===id)
    || (DATA.daily_top||[]).find(x=>x.id===id)
    || null;
}
document.addEventListener("click",e=>{
  const btn = e.target.closest("[data-open]");
  if(btn){ openDetail(shown[Number(btn.dataset.open)]); return; }
  const dlg = $("detail");
  if(e.target === dlg) closeDetail();
});
function updateMore(prefix, shownCount, total){
  const btn = $(prefix+"-more-btn"), prog = $(prefix+"-progress");
  if(!total){ btn.hidden = true; prog.textContent = "\u00a0"; return; }
  if(shownCount >= total){
    btn.hidden = true;
    prog.textContent = `已顯示全部 ${total} 則・已到底`;
  }else{
    btn.hidden = false;
    prog.textContent = `已顯示 ${shownCount} / 共 ${total} 則`;
  }
}
function render(){
  shown = [];
  mainCount = PAGE_SIZE;
  pendingCount = PAGE_SIZE;
  const q = $("q").value.trim();
  const matchSearch = s => (!q || s.title.includes(q)
      || s.outlets.some(o=>o.includes(q))
      || (s.outlet_labels||[]).some(o=>o.includes(q))
      || (s.fact_summary||[]).some(f=>f.text.includes(q)||f.outlet.includes(q))
      || (s.timeline_nodes||[]).some(n=>n.text.includes(q)||n.outlets.some(o=>o.includes(q)))
      || s.timeline.some(t=>t.title.includes(q)||t.excerpt.includes(q)||t.outlet.includes(q)));
  const isGarden = category === "豬包小花園";
  const match = s =>
    (isGarden ? !!s.garden
      : !s.garden && (category==="全部"||s.category===category||s.region===category))
    && matchSearch(s);
  $("garden-page").hidden = !isGarden;
  document.body.classList.toggle("garden-mode", isGarden);
  const isSources = category === "來源透明度";
  $("sources-wrap").hidden = !isSources;
  $("list-title").style.display = isSources ? "none" : "";
  $("list").style.display = isSources ? "none" : "";
  $("main-more").style.display = isSources ? "none" : "";
  if(isSources){
    $("garden-page").hidden = true;
    document.body.classList.remove("garden-mode");
    $("breaking-wrap").style.display = "none";
    $("pending-wrap").style.display = "none";
    renderSources();
    return;
  }
  $("list-title").textContent =
    category==="每日精選" ? "每日精選（近 24 小時）"
    : category==="全部" ? "最新新聞"
    : isGarden ? "書訊與書評" : category;
  const br = DATA.breaking.filter(match);
  const showBreaking = br.length && category==="全部" && !q;
  $("breaking-wrap").style.display = showBreaking ? "" : "none";
  $("breaking").innerHTML = showBreaking ? br.map((s,i)=>card(s,true,i)).join("") : "";
  if(category === "每日精選"){
    filteredMain = (DATA.daily_top||[]).filter(matchSearch);
    filteredPending = [];
  }else if(isGarden){
    filteredMain = DATA.stories.filter(match);
    filteredPending = [];
  }else{
    filteredMain = DATA.stories.filter(s=>s.level!=="待交叉確認" && match(s));
    filteredPending = DATA.stories.filter(s=>s.level==="待交叉確認" && match(s));
  }
  $("pending-wrap").style.display =
    (category==="每日精選" || isGarden) ? "none" : "";
  $("list").innerHTML = filteredMain.length
    ? filteredMain.slice(0, mainCount).map((s,i)=>card(s,false,i)).join("")
    : "<p class='meta'>" + (
        category==="每日精選" ? "今日尚無精選新聞，請稍後再來看看。"
        : isGarden ? "小花園目前沒有新內容，稍後再來看看，或點上方入口逛逛出版社專頁。"
        : "這個分類目前沒有符合條件的新聞。") + "</p>";
  $("pending").innerHTML = filteredPending.length
    ? filteredPending.slice(0, pendingCount).map((s,i)=>card(s,false,i)).join("")
    : "<p class='meta'>目前沒有待交叉確認的新聞。</p>";
  updateMore("main", Math.min(mainCount, filteredMain.length), filteredMain.length);
  updateMore("pending", Math.min(pendingCount, filteredPending.length), filteredPending.length);
}
function markLoadedImages(root){
  (root||document).querySelectorAll("img[data-fade]").forEach(img=>{
    if(img.complete && img.naturalWidth) img.classList.add("loaded");
  });
}
// 摺疊/展開統一處理：文字切換＋aria-expanded（箭頭由 CSS 旋轉）。
// 必須在頂層只綁一次；之前誤放在 renderAnimated 裡，
// 沒切換過分類就點顯示設定時監聽器還不存在，文字不會變。
document.addEventListener("toggle",e=>{
  const d = e.target;
  if(!(d instanceof HTMLDetailsElement)) return;
  const sum = d.querySelector(":scope > summary");
  if(!sum) return;
  sum.setAttribute("aria-expanded", d.open ? "true" : "false");
  const label = sum.querySelector(".sum-label");
  if(label) label.textContent = d.open ? label.dataset.open : label.dataset.closed;
  if(sum.dataset.ariaClosed){
    const aria = d.open ? sum.dataset.ariaOpen : sum.dataset.ariaClosed;
    sum.setAttribute("aria-label", aria);
    sum.title = aria;
  }
}, true);
let switchTimer = null;
function renderAnimated(scrollToList){
  const reduce = window.matchMedia("(prefers-reduced-motion: reduce)").matches;
  const zones = [$("list"), $("pending"), $("breaking"), $("sources-wrap")];
  const doRender = ()=>{
    try{ render(); markLoadedImages(); }
    finally{ zones.forEach(z=>z.classList.remove("list-switching")); }
    if(scrollToList && category === "豬包小花園"){
      window.scrollTo({top:0, behavior: reduce ? "auto" : "smooth"});
    }else if(scrollToList){
      const bar = document.querySelector(".sticky-bar");
      const target = $("list-title").getBoundingClientRect().top
        + window.scrollY - (bar ? bar.offsetHeight + 14 : 90);
      if(window.scrollY > target + 40)
        window.scrollTo({top: Math.max(0, target),
          behavior: reduce ? "auto" : "smooth"});
    }
  };
  if(reduce){ doRender(); return; }
  zones.forEach(z=>z.classList.add("list-switching"));
  clearTimeout(switchTimer);
  switchTimer = setTimeout(doRender, 150);
}
function loadMore(which){
  if(which === "main"){
    const next = filteredMain.slice(mainCount, mainCount + PAGE_SIZE);
    if(next.length) $("list").insertAdjacentHTML("beforeend",
      next.map((s,i)=>card(s,false,i)).join(""));
    mainCount += next.length;
    updateMore("main", Math.min(mainCount, filteredMain.length), filteredMain.length);
  }else{
    const next = filteredPending.slice(pendingCount, pendingCount + PAGE_SIZE);
    if(next.length) $("pending").insertAdjacentHTML("beforeend",
      next.map((s,i)=>card(s,false,i)).join(""));
    pendingCount += next.length;
    updateMore("pending", Math.min(pendingCount, filteredPending.length), filteredPending.length);
  }
  markLoadedImages();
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
// == asst-search-start ==
// 新聞小助手搜尋（純邏輯、無 DOM 依賴，可獨立測試）：
// 只查站內已驗證新聞（排除待交叉確認），不編造。
function asstCore(q){
  let core = (q||"").trim().toLowerCase();
  const filler = ["請問一下","幫我查一下","幫我找一下","我想知道","查一下",
    "幫我查","幫我找","告訴我","有沒有","是什麼","怎麼樣","如何","有關",
    "關於","最新消息","新聞","消息","請問","什麼","嗎","呢","？","?"];
  for(const f of filler) core = core.split(f).join(" ");
  return core.replace(/\s+/g," ").trim();
}
function asstTerms(core){
  const parts = core.split(/[\s,，。、；：:;\/|()（）「」『』【】]+/)
    .filter(x=>x.length>=2);
  const terms = new Set(parts);
  for(const p of parts){
    if(/^[a-z0-9]+$/.test(p)) continue;
    for(let i=0;i+2<=p.length;i++){
      const bg = p.slice(i,i+2);
      // 含虛詞或數字的 bigram 噪音大（「在的」「12」到處都命中），不計分；
      // 完整詞組仍由 phrase 比對處理。
      if(/[的了是在有和與或也都就而被把這那個們之為以於對從到0-9]/.test(bg))
        continue;
      terms.add(bg);
    }
  }
  return [...terms];
}
function asstScore(s, core, terms){
  const title = (s.title||"").toLowerCase();
  const orig = (s.original_title||"").toLowerCase();
  const facts = (s.fact_summary||[]).map(f=>f.text).join(" ").toLowerCase();
  const nodes = (s.timeline_nodes||[]).map(n=>n.text).join(" ").toLowerCase();
  const excerpts = (s.timeline||[])
    .map(t=>(t.title||"")+" "+(t.excerpt||"")).join(" ").toLowerCase();
  const meta = [s.region,s.category,...(s.outlets||[]),
    ...(s.outlet_labels||[])].filter(Boolean).join(" ").toLowerCase();
  let score = 0;
  const phrase = core.replace(/\s+/g,"");
  if(phrase.length>=2){
    if(title.replace(/\s+/g,"").includes(phrase)) score += 50;
    else if(orig.replace(/\s+/g,"").includes(phrase)) score += 40;
    if(facts.replace(/\s+/g,"").includes(phrase)) score += 25;
    if(nodes.replace(/\s+/g,"").includes(phrase)) score += 18;
    if(excerpts.replace(/\s+/g,"").includes(phrase)) score += 12;
    if(meta.replace(/\s+/g,"").includes(phrase)) score += 20;
  }
  for(const t of terms){
    if(title.includes(t) || orig.includes(t)) score += 6;
    if(facts.includes(t)) score += 3;
    if(nodes.includes(t)) score += 2;
    if(excerpts.includes(t)) score += 1.5;
    if(meta.includes(t)) score += 4;
  }
  if(score <= 0) return 0;
  score += {"多來源確認":6,"多家刊載":3,"單一權威來源":2}[s.level] || 0;
  const ageH = s.latest ? (Date.now()-new Date(s.latest))/36e5 : 999;
  if(ageH < 6) score += 1;
  return score;
}
function asstCoverage(s, terms){
  if(!terms.length) return 0;
  const all = [s.title, s.original_title,
    ...(s.fact_summary||[]).map(f=>f.text),
    ...(s.timeline_nodes||[]).map(n=>n.text),
    ...(s.timeline||[]).map(t=>(t.title||"")+" "+(t.excerpt||"")),
    s.region, s.category, ...(s.outlets||[]), ...(s.outlet_labels||[])]
    .filter(Boolean).join(" ").toLowerCase();
  return terms.filter(t=>all.includes(t)).length / terms.length;
}
function asstAnswer(q){
  const raw = (q||"").trim();
  const main = DATA.stories.filter(s=>s.level!=="待交叉確認" && !s.garden);
  const byLatest = [...main].sort((a,b)=>
    String(b.latest||"").localeCompare(String(a.latest||"")));
  if(/重要新聞|每日精選|頭條|今天.*(大事|重要)/.test(raw))
    return {type:"daily", hits:(DATA.daily_top||[]).slice(0,5)};
  if(/^(最新)?快報$/.test(raw) || raw==="最新新聞" || raw==="最新")
    return {type:"breaking", hits:(DATA.breaking||[]).slice(0,5),
            fallback:byLatest.slice(0,3)};
  const core = asstCore(raw);
  if(core==="台灣" || core==="臺灣")
    return {type:"region", region:"台灣",
            hits:byLatest.filter(s=>s.region==="台灣").slice(0,5)};
  if(core==="國際")
    return {type:"region", region:"國際",
            hits:byLatest.filter(s=>s.region==="國際").slice(0,5)};
  if(!core) return {type:"none", hits:[]};
  const terms = asstTerms(core);
  const scored = main
    .map(s=>({s, score:asstScore(s, core, terms),
              cov:asstCoverage(s, terms),
              titleHit:terms.some(t=>
                ((s.title||"")+" "+(s.original_title||""))
                  .toLowerCase().includes(t))}))
    // 標題沒命中時要求更高覆蓋率，避免摘要/節點偶然提及就混入結果
    .filter(x=>x.score>=8
      && x.cov>=(terms.length<=2 ? 0.5 : x.titleHit ? 0.34 : 0.51))
    .sort((a,b)=>b.score-a.score
      || String(b.s.latest||"").localeCompare(String(a.s.latest||"")));
  if(!scored.length) return {type:"none", hits:[]};
  const top = scored[0].score;
  return {type:"search",
          hits:scored.filter(x=>x.score>=top*0.3).slice(0,5).map(x=>x.s)};
}
// == asst-search-end ==
function asstHitHtml(s, withTimeline){
  const meta = [s.region, s.category].filter(Boolean).join("・")
    + (s.latest ? "・"+fmt(s.latest) : "");
  const src = (s.outlet_labels||s.outlets||[]).join("、");
  let tl = "";
  const nodes = s.timeline_nodes||[];
  if(withTimeline && nodes.length){
    tl = `<div class="asst-tl"><div class="asst-tl-title">事件脈絡</div>`
      + nodes.slice(0,4).map(n=>`<div class="asst-tl-node">`
        + `<b>${esc(n.time_label||"")}</b>`
        + `${esc(n.text.length>72 ? n.text.slice(0,72)+"…" : n.text)}</div>`)
        .join("")
      + `</div>`;
  }
  return `<div class="asst-hit"><button type="button" data-asst-open="${esc(s.id)}">`
    + `<div class="asst-hit-title">${esc(s.title)}</div>`
    + `<div class="asst-hit-meta">${esc(meta)}<br>來源：${esc(src)}・${esc(s.level)}</div>`
    + `</button>${tl}</div>`;
}
function asstAdd(html, who){
  const box = $("asst-msgs");
  const div = document.createElement("div");
  div.className = "asst-msg " + who;
  div.innerHTML = html;
  box.appendChild(div);
  box.scrollTop = box.scrollHeight;
  return div;
}
function asstAsk(q){
  const question = (q||"").trim();
  if(!question) return;
  asstAdd(esc(question), "user");
  const ans = asstAnswer(question);
  let intro = "";
  if(ans.type==="daily")
    intro = ans.hits.length
      ? "這是近 24 小時每日精選中最重要的幾則，點標題看詳情："
      : "目前尚無每日精選，請稍後再來看看。";
  else if(ans.type==="breaking")
    intro = ans.hits.length
      ? "這是最新的重要快報（6 小時內、多來源確認）："
      : "目前沒有符合快報條件（6 小時內、多來源確認）的新聞。"
        + "站內最新幾則是：";
  else if(ans.type==="region")
    intro = `這是最新幾則${ans.region}新聞：`;
  else if(ans.type==="search")
    intro = `找到 ${ans.hits.length} 則相關的已驗證新聞，最相關的在前面，點標題看詳情：`;
  else
    intro = `站內目前沒有找到與「${esc(question)}」相關的已驗證新聞。`
      + "我只查 NOIZ 已收錄並驗證的報導，不會編造答案。"
      + "可以換個關鍵字試試，例如人名、地名或事件名稱。";
  const hits = ans.hits.length ? ans.hits : (ans.fallback||[]);
  asstAdd(intro + hits.map((s,i)=>asstHitHtml(s, i===0)).join(""), "bot");
}
let asstGreeted = false;
function asstToggle(open){
  const panel = $("asst-panel"), fab = $("asst-fab");
  panel.hidden = !open;
  fab.setAttribute("aria-expanded", open ? "true" : "false");
  fab.setAttribute("aria-label", open ? "關閉新聞小助手" : "開啟新聞小助手");
  if(open && !asstGreeted){
    asstGreeted = true;
    asstAdd("你好，我是 NOIZ 新聞小助手。我只會查站內已驗證的新聞"
      + "並附上來源，不會編造。輸入關鍵字或問題，"
      + "或點下面的快捷問題。", "bot");
  }
  if(open && window.matchMedia("(hover:hover) and (pointer:fine)").matches)
    $("asst-input").focus({preventScroll:true});
}
$("asst-fab").addEventListener("click",()=>asstToggle($("asst-panel").hidden));
$("asst-close").addEventListener("click",()=>asstToggle(false));
document.addEventListener("click",e=>{
  const panel = $("asst-panel");
  if(panel.hidden) return;
  if(panel.contains(e.target) || $("asst-fab").contains(e.target)) return;
  asstToggle(false);
});
document.addEventListener("keydown",e=>{
  if(e.key==="Escape" && !$("asst-panel").hidden) asstToggle(false);
});
$("asst-form").addEventListener("submit",e=>{
  e.preventDefault();
  const input = $("asst-input");
  asstAsk(input.value);
  input.value = "";
});
document.querySelectorAll("[data-asst-q]").forEach(b=>
  b.addEventListener("click",()=>asstAsk(b.dataset.asstQ)));
$("asst-msgs").addEventListener("click",e=>{
  const btn = e.target.closest("[data-asst-open]");
  if(!btn) return;
  const story = findStory(btn.dataset.asstOpen);
  if(story) openDetail(story);
});
function renderSources(){
  const rows = (DATA.source_stats||[]).map(x=>`<tr>
    <td>${esc(x.outlet)}${x.origin?` <span class="meta">（${esc(x.origin)}）</span>`:""}</td><td>${x.reports}</td><td>${x.multi_confirm}</td>
    <td>${x.syndicated}</td><td>${x.authoritative_single}</td>
    <td>${x.pending}</td></tr>`).join("");
  $("sources-table").innerHTML = `<table class="sources-table">
    <thead><tr><th>來源</th><th>本輪報導</th><th>參與多來源確認</th>
    <th>多家刊載</th><th>單一權威</th><th>待交叉確認</th></tr></thead>
    <tbody>${rows}</tbody></table>`;
}
const DROP_CATS = [...DATA.categories.filter(c=>c!=="全部"), "來源透明度"];
$("cat-panel").innerHTML = DROP_CATS.map(c=>{
  const tail = c === "來源透明度"
    ? `<span class="cat-arrow" aria-hidden="true">›</span>`
    : `<span class="cat-count">${DATA.stories.filter(
        s=>s.level!=="待交叉確認" && (c==="豬包小花園" ? !!s.garden : !s.garden && (s.category===c || s.region===c))
      ).length} 則</span>`;
  return `<button type="button" role="menuitem" data-c="${esc(c)}"
    style="--cat:${CAT_COLORS[c]||"#245bff"}"><span class="cat-name">${esc(c)}</span>${tail}</button>`;
}).join("");
function syncTabs(){
  document.querySelectorAll("#tabs button[data-c]").forEach(x=>
    x.classList.toggle("active", x.dataset.c===category));
  document.querySelectorAll("#cat-panel button").forEach(x=>
    x.classList.toggle("active", x.dataset.c===category));
  const inDrop = DROP_CATS.includes(category);
  $("cat-btn").classList.toggle("active", inDrop);
  $("cat-btn").style.setProperty("--cat", CAT_COLORS[category] || "#245bff");
  $("cat-btn-label").textContent = inDrop ? "分類：" + category : "分類";
  const gs = $("goto-sources");
  gs.textContent = category === "來源透明度" ? "收回驗證方法" : "驗證方法";
  gs.setAttribute("aria-expanded", category === "來源透明度" ? "true" : "false");
}
let gardenLeaving = false;
function setCategory(c){
  if(c === category || gardenLeaving){ closeCatPanel(); return; }
  const apply = ()=>{
    category = c;
    syncTabs();
    closeCatPanel();
    renderAnimated(true);
  };
  // 離開小花園：先淡出花園畫面再切回新聞（進花園由 garden-in 動畫進場）
  const reduce = window.matchMedia("(prefers-reduced-motion: reduce)").matches;
  if(category === "豬包小花園" && c !== "豬包小花園" && !reduce){
    gardenLeaving = true;
    document.body.classList.add("garden-leaving");
    setTimeout(()=>{
      document.body.classList.remove("garden-leaving");
      gardenLeaving = false;
      apply();
      window.scrollTo({top:0, behavior:"auto"});
    }, 270);
    return;
  }
  apply();
}
function closeCatPanel(){
  $("cat-panel").classList.remove("open");
  $("cat-btn").setAttribute("aria-expanded", "false");
}
$("cat-btn").addEventListener("click",e=>{
  e.stopPropagation();
  const open = $("cat-panel").classList.toggle("open");
  $("cat-btn").setAttribute("aria-expanded", open ? "true" : "false");
});
$("cat-panel").addEventListener("click",e=>{
  const b = e.target.closest("button[data-c]"); if(!b) return;
  setCategory(b.dataset.c);
});
$("tabs").addEventListener("click",e=>{
  const b = e.target.closest("button[data-c]"); if(!b) return;
  setCategory(b.dataset.c);
});
document.addEventListener("click",e=>{
  if(!$("cat-panel").contains(e.target) && e.target !== $("cat-btn"))
    closeCatPanel();
});
document.addEventListener("keydown",e=>{
  if(e.key === "Escape") closeCatPanel();
});
syncTabs();
$("goto-sources").addEventListener("click",e=>{
  const opening = category !== "來源透明度";
  category = opening ? "來源透明度" : "全部";
  syncTabs();
  renderAnimated(false);
  if(opening){
    const reduce = window.matchMedia("(prefers-reduced-motion: reduce)").matches;
    setTimeout(()=>$("sources-wrap").scrollIntoView(
      {behavior: reduce ? "auto" : "smooth"}), reduce ? 0 : 170);
  }
});
let searchTimer = null;
$("q").addEventListener("input",()=>{
  clearTimeout(searchTimer);
  searchTimer = setTimeout(()=>renderAnimated(false), 180);
});
// == garden-book-search-start ==
// 豬包小花園書籍搜尋（瀏覽器端、免費公開 API、免金鑰）：
// Google Books + Open Library 整理書目資訊，站內花園貼文同步比對，
// 並附各書店/PTT 搜尋入口查售價與庫存。查不到就誠實顯示。
function bookStoreLinks(q){
  const e = encodeURIComponent(q);
  return [
    ["博客來", "查詢售價與庫存",
     "https://search.books.com.tw/search/query/key/" + e + "/cat/all"],
    ["誠品線上", "查詢售價與庫存",
     "https://www.eslite.com/Search?keyword=" + e],
    ["momo 購物", "查詢售價與庫存",
     "https://m.momoshop.com.tw/search.momo?searchKeyword=" + e + "&searchType=1"],
    ["讀冊生活", "新書與二手書",
     "https://www.taaze.tw/rwd_searchResult.html?keyType%5B%5D=0&keyword%5B%5D=" + e],
    ["PTT marvel 恐怖板", "搜尋書評與討論",
     "https://www.ptt.cc/bbs/marvel/search?q=" + e],
    ["PTT Book 書籍板", "搜尋書評與討論",
     "https://www.ptt.cc/bbs/Book/search?q=" + e],
  ];
}
function bookDateInfo(raw){
  if(!raw) return null;
  const m = String(raw).match(/^(\d{4})(?:-(\d{1,2}))?(?:-(\d{1,2}))?/);
  if(!m) return {label:String(raw), future:false};
  const y = Number(m[1]), mo = m[2] ? Number(m[2]) : null,
        d = m[3] ? Number(m[3]) : null;
  const label = y + " 年" + (mo ? " " + mo + " 月" : "") + (d ? " " + d + " 日" : "");
  const when = new Date(y, (mo||12)-1, d||28);
  return {label, future: when > new Date()};
}
function normBookKey(s){
  return (s||"").toLowerCase().replace(/[\s　:：,，.。!！?？\-—_()（）【】「」『』]/g,"");
}
async function fetchJsonTimeout(url, ms){
  const ctl = new AbortController();
  const timer = setTimeout(()=>ctl.abort(), ms || 9000);
  try{
    const r = await fetch(url, {signal:ctl.signal});
    if(!r.ok) throw new Error("HTTP " + r.status);
    return await r.json();
  }finally{ clearTimeout(timer); }
}
async function searchGoogleBooks(q){
  const url = "https://www.googleapis.com/books/v1/volumes?q="
    + encodeURIComponent("intitle:" + q)
    + "&maxResults=8&printType=books&orderBy=relevance";
  const data = await fetchJsonTimeout(url);
  return (data.items||[]).map(it=>{
    const v = it.volumeInfo || {};
    const isbn = (v.industryIdentifiers||[])
      .map(x=>x.identifier).filter(Boolean)[0] || "";
    const price = it.saleInfo && it.saleInfo.listPrice
      ? it.saleInfo.listPrice.amount + " " + (it.saleInfo.listPrice.currencyCode||"")
      : "";
    return {title:v.title||"", subtitle:v.subtitle||"",
      authors:v.authors||[], publisher:v.publisher||"",
      date:v.publishedDate||"", desc:v.description||"",
      cover:((v.imageLinks||{}).thumbnail||"").replace(/^http:/,"https:"),
      isbn, price, link:v.infoLink||"", source:"Google Books"};
  }).filter(b=>b.title);
}
async function searchOpenLibrary(q){
  const url = "https://openlibrary.org/search.json?title="
    + encodeURIComponent(q)
    + "&limit=8&fields=title,subtitle,author_name,publisher,"
    + "first_publish_year,publish_date,cover_i,isbn,key";
  const data = await fetchJsonTimeout(url);
  return (data.docs||[]).map(d=>({
    title:d.title||"", subtitle:d.subtitle||"",
    authors:d.author_name||[],
    publisher:(d.publisher||[])[0]||"",
    date:d.first_publish_year ? String(d.first_publish_year)
      : ((d.publish_date||[])[0]||""),
    desc:"", cover:d.cover_i
      ? "https://covers.openlibrary.org/b/id/" + d.cover_i + "-M.jpg" : "",
    isbn:(d.isbn||[])[0]||"", price:"",
    link:d.key ? "https://openlibrary.org" + d.key : "",
    source:"Open Library",
  })).filter(b=>b.title);
}
function bookScore(b, q){
  const t = normBookKey(b.title), k = normBookKey(q);
  if(!k) return 0;
  if(t === k) return 100;
  if(t.startsWith(k)) return 80;
  if(t.includes(k)) return 60;
  if(k.includes(t) && t.length >= 2) return 40;
  return 0;
}
function mergeBooks(lists, q){
  const seen = new Map();
  for(const b of lists.flat()){
    if(bookScore(b,q) === 0) continue;
    const key = normBookKey(b.title) + "|"
      + normBookKey((b.authors||[])[0]||"");
    const prev = seen.get(key);
    if(!prev){ seen.set(key, b); continue; }
    // 同一本書合併兩邊資料：缺的欄位互補，來源都標示
    for(const f of ["subtitle","publisher","date","desc","cover","isbn","price","link"])
      if(!prev[f] && b[f]) prev[f] = b[f];
    if(!prev.authors.length && b.authors.length) prev.authors = b.authors;
    if(!prev.source.includes(b.source)) prev.source += "、" + b.source;
  }
  return [...seen.values()]
    .sort((a,b)=>bookScore(b,q)-bookScore(a,q)
      || (b.desc?1:0)-(a.desc?1:0))
    .slice(0,6);
}
function gardenSiteHits(q){
  const k = q.toLowerCase();
  return DATA.stories.filter(s=>s.garden && (
    s.title.toLowerCase().includes(k)
    || (s.timeline||[]).some(t=>(t.excerpt||"").toLowerCase().includes(k))
  )).slice(0,6);
}
function bookCardHtml(b){
  const di = bookDateInfo(b.date);
  const desc = b.desc.length > 240 ? b.desc.slice(0,240) + "…" : b.desc;
  const rows = [];
  if(b.authors.length)
    rows.push(`<div><span class="k">作者</span>${esc(b.authors.join("、"))}</div>`);
  if(b.publisher)
    rows.push(`<div><span class="k">出版社</span>${esc(b.publisher)}</div>`);
  if(di)
    rows.push(`<div><span class="k">${di.future?"預期出版日期":"出版日期"}</span>${esc(di.label)}${di.future?`<span class="book-future">尚未出版</span>`:""}</div>`);
  if(b.isbn)
    rows.push(`<div><span class="k">ISBN</span>${esc(b.isbn)}</div>`);
  if(b.price)
    rows.push(`<div><span class="k">定價</span>${esc(b.price)}</div>`);
  return `<article class="book-card">
    ${b.cover
      ? `<img class="book-cover" src="${esc(b.cover)}" alt="" loading="lazy" referrerpolicy="no-referrer" onerror="this.outerHTML='<div class=\\'book-cover book-cover-ph\\'>NO COVER</div>'">`
      : `<div class="book-cover book-cover-ph">NO COVER</div>`}
    <div class="book-main">
      <div class="book-title">${esc(b.title)}</div>
      ${b.subtitle?`<div class="book-sub">${esc(b.subtitle)}</div>`:""}
      <div class="book-meta">${rows.join("")}</div>
      ${desc?`<p class="book-desc">${esc(desc)}</p>`:""}
      <div class="book-src">資料來源：${esc(b.source)}${b.link?`・<a href="${esc(b.link)}" target="_blank" rel="noopener">查看書目頁 ↗</a>`:""}</div>
    </div></article>`;
}
function gardenSearchHtml(q, books, hits, failed){
  let html = "";
  if(books.length){
    html += `<h4>書目資訊（${books.length} 筆）</h4>`
      + books.map(bookCardHtml).join("");
  }else{
    html += `<p class="garden-status">公開書目資料庫（Google Books、Open Library）目前查不到「${esc(q)}」的書目資訊${failed?"（查詢服務暫時無法連線）":""}。可能是新書尚未建檔，或書名用字不同；可以換個書名再查，或直接點下面各書店入口查詢。</p>`;
  }
  if(hits.length){
    html += `<h4>小花園裡的相關貼文（${hits.length} 則）</h4>`
      + hits.map(s=>`<a class="garden-hit" href="${esc(s.lead_link)}" target="_blank" rel="noopener"><div class="t">${esc(s.title)}</div><div class="m">${esc(s.lead_outlet)}・${esc(s.level)}・${fmt(s.latest)}・原文傳送 ↗</div></a>`).join("");
  }
  html += `<h4>到各網站查詢「${esc(q)}」</h4><div class="store-links">`
    + bookStoreLinks(q).map(([name,note,url])=>
      `<a href="${esc(url)}" target="_blank" rel="noopener"><span class="s">${esc(name)} ↗</span><span class="d">${esc(note)}</span></a>`).join("")
    + `</div>`;
  return html;
}
let gardenSearchSeq = 0;
async function gardenBookSearch(q){
  const query = (q||"").trim();
  const box = $("garden-results"), btn = $("garden-book-btn");
  if(!query){ box.innerHTML = ""; return; }
  const seq = ++gardenSearchSeq;
  btn.disabled = true; btn.textContent = "查詢中…";
  box.innerHTML = `<p class="garden-status">正在幫豬包查「${esc(query)}」…</p>`;
  const hits = gardenSiteHits(query);
  const settled = await Promise.allSettled(
    [searchGoogleBooks(query), searchOpenLibrary(query)]);
  if(seq !== gardenSearchSeq) return;
  const lists = settled.filter(r=>r.status==="fulfilled").map(r=>r.value);
  const failed = settled.every(r=>r.status==="rejected");
  box.innerHTML = gardenSearchHtml(query, mergeBooks(lists, query), hits, failed);
  btn.disabled = false; btn.textContent = "查詢";
}
$("garden-search-form").addEventListener("submit",e=>{
  e.preventDefault();
  gardenBookSearch($("garden-book-q").value);
});
$("garden-back").addEventListener("click",()=>setCategory("全部"));
// == garden-book-search-end ==
render(); markLoadedImages();
// 分享連結：#story-<id> 自動打開該則詳情
(function(){
  const m = location.hash.match(/^#story-([0-9a-f]+)$/);
  if(!m) return;
  const story = findStory(m[1]);
  if(story) openDetail(story);
})();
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
