# NOIZ｜沒有噪音，只有事實

台灣＋國際新聞網站：只放經過交叉確認的事實，標題據實描述、不帶主觀色彩，
附分類、重要新聞快報與每則事件的時間線。點新聞標題或圖片可開啟詳情頁，
看大圖、完整摘要、來源清單、時間線與「閱讀原文」按鈕；卡片會顯示來源
RSS 提供的插圖（沒有圖片的來源就不顯示）。

網站放在 GitHub Pages（免費），由 GitHub Actions 每 30 分鐘自動抓取新聞、
重新產生網站並發布。不需要伺服器、不需要任何付費服務、不需要 API 金鑰。

## 它如何判斷「驗證」

新聞來源是白名單 RSS：中央社、自由時報、BBC中文（繁體）、BBC 英文、
DW中文（簡體）、央廣 Rti、公視新聞。所有內容都會呈現為繁體中文：
DW 的簡體內容以 OpenCC 轉為繁體；BBC 英文內容以機器翻譯
（Google 翻譯；被限流時自動改用 Argos 英中模型離線翻譯，首次執行自動下載模型）譯為繁體，
詳情頁會標示「譯自英文原文（機器翻譯）」並附原文標題。
機器翻譯僅供參考，內容以原文為準；翻譯服務失敗時會顯示原文並標示。
系統把不同媒體對同一事件的報導自動歸為一則，並標示驗證等級：

- **多來源確認**：兩個以上獨立媒體以不同報導刊出同一事件。
- **多家刊載**：多家媒體標題完全相同，通常是轉載同一通訊稿，不算獨立交叉確認。
- **單一權威來源**：僅中央社或 BBC 報導。
- **待交叉確認**：其他單一來源，收在頁面下方摺疊區，不混入主列表。

重要新聞快報只放 6 小時內、多來源確認的重要新聞。每則新聞點開
「時間線」可以看到各媒體報導的時間順序與原文連結。

本站只顯示 RSS 提供的標題、短摘要、來源、時間、圖片網址與原文連結，
不重製新聞全文。圖片直接引用來源 feed 提供的網址（熱連結），
版權屬原始媒體所有，詳情頁會註明圖片來源。

## 上架步驟（第一次設定，約 10 分鐘）

### 1. 建立 GitHub 儲存庫（repository）

1. 登入 GitHub，右上角「+」→「New repository」。
2. Repository name 填 `noiz`。
3. 選 **Public**（免費帳號的 GitHub Pages 需要公開儲存庫）。
4. 不要勾選「Add a README file」，直接按「Create repository」。

### 2. 上傳這個專案的檔案

最簡單的方式是用 GitHub 網頁上傳：

1. 在剛建立的儲存庫頁面，點「uploading an existing file」連結
   （或「Add file」→「Upload files」）。
2. 把這個資料夾裡的檔案拖進去上傳，包含：
   - `build.py`
   - `README.md`
   - `.gitignore`
   - `.github/workflows/update.yml`（注意：`.github` 資料夾也要一起上傳；
     如果拖放時隱藏資料夾沒被選到，可以在儲存庫裡按「Add file」→
     「Create new file」，檔名輸入 `.github/workflows/update.yml`，
     再把該檔案內容貼上。）
3. 下方按「Commit changes」。

`dist/` 資料夾不用上傳，它是每次自動產生的網站成品。

### 3. 開啟 GitHub Pages

1. 在儲存庫上方點「Settings」。
2. 左側選單點「Pages」。
3. 「Build and deployment」→「Source」選 **GitHub Actions**。
4. 不需要按其他儲存按鈕，選了就生效。

### 4. 第一次手動更新（不用等排程）

1. 回到儲存庫上方點「Actions」分頁。
2. 如果看到提示要啟用 workflows，按「I understand my workflows, enable them」。
3. 左側點「更新新聞並發布網站」，右側「Run workflow」→ 再按綠色「Run workflow」。
4. 等 1–2 分鐘，出現綠色勾勾代表發布成功。

### 5. 找到你的網站網址

網站網址會是：

```
https://<你的 GitHub 帳號>.github.io/<儲存庫名字>/
```

你的帳號是 `DrunkMay`、儲存庫叫 `noiz`，網址就是
`https://drunkmay.github.io/noiz/`。
也可以在 Settings → Pages 頁面上方看到正式網址。

之後每 30 分鐘會自動更新一次，你不需要做任何事。

## 免費方案的限制（先知道比較好）

- **排程時間是大約值**：GitHub Actions 的 cron 在尖峰時可能延遲幾分鐘，
  甚至偶爾跳過一次；這是「大約每 30 分鐘」，不是秒級即時。
- **儲存庫閒置會暫停排程**：公開儲存庫如果 60 天完全沒有任何活動，
  GitHub 會自動停用排程任務；到 Actions 分頁按一下重新啟用即可。
- **免費額度**：公開儲存庫的 Actions 分鐘數與 Pages 流量在合理使用下免費；
  這個專案每次執行約 1 分鐘，每天 48 次，遠低於一般使用量。
- **網址**：免費版是 `github.io` 子網址；想要自己的網域名稱需要另外購買，
  非必要。

## 版權與授權提醒

- 本站只呈現標題、短摘要與原文連結，這是 RSS 的常見使用方式，
  但各媒體對 RSS 內容的使用條款不同。例如中央社的 RSS 服務條款
  限個人、非營利組織之非商業用途，且僅提供標題、前言與連結。
- 如果之後要公開營運、放廣告或商業化，請先向各來源取得授權，
  或改接正式授權的新聞 API，不要直接沿用現在的抓取方式。
- 摘要與標題的版權屬各原始媒體所有；頁面下方已註明並附原文連結。

## 在自己電腦上測試（可選）

需要 Python 3。翻譯套件為選用，沒裝也能跑（簡體／英文會以原文顯示）：

```bash
pip install "opencc-python-reimplemented>=0.1.7" "deep-translator>=1.11" "ctranslate2>=4" "sentencepiece>=0.2"
python build.py
```

GitHub Actions 會自動安裝這些套件，不需要任何金鑰或設定。

會抓取即時新聞並產生 `dist/index.html`，用瀏覽器打開即可預覽。

## 想調整時改哪裡

- **新聞來源**：`build.py` 上方的 `FEEDS` 清單，增刪 RSS 網址即可。
- **更新頻率**：`.github/workflows/update.yml` 裡的 cron，
  例如 `*/15 * * * *` 是每 15 分鐘（太頻繁可能被來源限流，建議至少 15 分鐘）。
- **分類關鍵字**：`build.py` 的 `KEYWORD_CATEGORIES`。
- **快報門檻**：`build.py` 的 `IMPORTANT_KEYWORDS` 與 `main()` 裡的快報條件。
