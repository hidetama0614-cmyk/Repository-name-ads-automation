"""
web_ad_news_digest.py — 直近24時間のWEB広告関連ニュースを要約してSlack通知するスクリプト

処理の流れ:
    1. Googleニュース検索（RSS）から、WEB広告関連のキーワードで直近24時間の記事を収集
    2. Groq社のAI（llama-3.3-70b-versatile）に、重要度の高い5件を選ばせて日本語で要約
    3. Slackに通知（タイトル・要約・情報元URL付き）
"""

import os
import json
import re
import time
from datetime import date
from urllib.parse import quote

import feedparser
import requests
from groq import Groq
from dotenv import load_dotenv

load_dotenv()

GROQ_API_KEY      = os.getenv("GROQ_API_KEY")
SLACK_WEBHOOK_URL = os.getenv("SLACK_WEBHOOK_NEWS_URL")
MODEL             = "llama-3.3-70b-versatile"
PICK_COUNT        = 5

# WEB広告全般を広めにカバーするための検索キーワード
SEARCH_QUERIES = [
    "Google広告",
    "Meta広告",
    "Yahoo広告",
    "TikTok広告",
    "リスティング広告",
    "デジタル広告",
    "広告 AI",
    "広告 規制",
]

# 1クエリあたりの取得件数の上限（多すぎるとAIへの入力が肥大化するため）
MAX_PER_QUERY = 4

# AIに渡す候補記事の総数の上限（Groq無料枠のトークン上限に収めるため）
MAX_TOTAL_CANDIDATES = 20


# ---------------------------------------------------------------------------
# 1. Googleニュース検索（RSS）から候補記事を収集
# ---------------------------------------------------------------------------

# Googleニュース側にブラウザからのアクセスだと認識してもらうためのヘッダー
# （付けないとGitHub Actionsのようなサーバー環境からのアクセスが弾かれることがある）
REQUEST_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                  "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
}


def _fetch_query_entries(query):
    """1つのキーワードでGoogleニュースRSSを取得し、記事リストを返す。"""
    # when:1d を付けると、Googleニュース側で「直近24時間」に絞り込んでくれる
    search_term = f"{query} when:1d"
    url = f"https://news.google.com/rss/search?q={quote(search_term)}&hl=ja&gl=JP&ceid=JP:ja"

    try:
        response = requests.get(url, headers=REQUEST_HEADERS, timeout=15)
        response.raise_for_status()
        feed = feedparser.parse(response.content)
    except Exception as e:
        print(f"  [!] 取得失敗（{query}）: {e}")
        return []

    if feed.bozo and not feed.entries:
        print(f"  [!] フィード解析エラー（{query}）: {feed.get('bozo_exception')}")
        return []

    entries = []
    for entry in feed.entries[:MAX_PER_QUERY]:
        link = entry.get("link", "")
        title = entry.get("title", "").strip()
        if not link or not title:
            continue
        source = entry.get("source", {}).get("title", "") if isinstance(entry.get("source"), dict) else ""
        entries.append({"title": title[:100], "url": link, "source": source})

    return entries


def fetch_news_candidates():
    """検索キーワードごとにGoogleニュースRSSを取得し、直近24時間の記事候補をまとめる。

    トークン上限対策として、特定のキーワードに偏らないよう各キーワードから
    順番に1件ずつ拾う（ラウンドロビン）方式で、上限件数まで集める。
    """
    per_query_entries = [_fetch_query_entries(query) for query in SEARCH_QUERIES]

    candidates = []
    seen_links = set()
    index = 0
    while len(candidates) < MAX_TOTAL_CANDIDATES and any(index < len(e) for e in per_query_entries):
        for entries in per_query_entries:
            if index >= len(entries):
                continue
            entry = entries[index]
            if entry["url"] in seen_links:
                continue
            seen_links.add(entry["url"])
            candidates.append(entry)
            if len(candidates) >= MAX_TOTAL_CANDIDATES:
                break
        index += 1

    return candidates


# ---------------------------------------------------------------------------
# 2. AIに重要な5件の選定・要約を依頼
# ---------------------------------------------------------------------------

PICK_SYSTEM_PROMPT = """あなたはWEB広告業界に詳しいニュース編集者です。
渡された「直近24時間のWEB広告関連ニュース候補一覧」から、WEB広告の運用担当者にとって重要度の高い記事を最大5件選び、それぞれ日本語で2〜3文の要約を作成してください。

対象は、Google広告・Meta広告（Facebook/Instagram）・Yahoo広告・TikTok広告などの主要プラットフォームのアップデート、新機能、AI関連の動き、規制・ガイドライン変更など、WEB広告全般に関する話題です。

必ず以下のJSON形式のみで回答してください（他の文章は不要）：
{
  "picks": [
    {
      "title": "記事タイトル（そのまま、または分かりやすく整形）",
      "summary": "日本語で2〜3文の要約",
      "url": "候補一覧にある該当記事のURLをそのまま使う",
      "source": "候補一覧にある該当記事のsource（分からなければ空文字）"
    }
  ]
}

重要度が高い順に並べてください。urlは候補一覧に実在するものだけを使い、自分で作らないでください。"""


def select_and_summarize(candidates):
    """候補記事一覧をAIに渡し、重要度の高い記事を選ばせて要約させる。最大3回まで再試行する。"""
    if not candidates:
        return []

    client = Groq(api_key=GROQ_API_KEY)
    user_message = (
        f"以下は直近24時間のWEB広告関連ニュース候補（{len(candidates)}件）です。\n\n"
        + json.dumps(candidates, ensure_ascii=False, indent=2)
    )

    for attempt in range(3):
        try:
            response = client.chat.completions.create(
                model=MODEL,
                max_tokens=2048,
                messages=[
                    {"role": "system", "content": PICK_SYSTEM_PROMPT},
                    {"role": "user", "content": user_message},
                ],
            )
            text = response.choices[0].message.content
            match = re.search(r'\{[\s\S]*\}', text)
            if match:
                data = json.loads(match.group())
                return data.get("picks", [])[:PICK_COUNT]
            print(f"  [!] JSON未検出 (試行 {attempt + 1}/3)")

        except json.JSONDecodeError as e:
            print(f"  [!] JSON解析失敗 (試行 {attempt + 1}/3): {e}")
        except Exception as e:
            print(f"  [!] API エラー (試行 {attempt + 1}/3): {e}")

        if attempt < 2:
            time.sleep(5)

    print("  [X] AIによる要約に失敗しました。")
    return []


# ---------------------------------------------------------------------------
# 3. Slack通知
# ---------------------------------------------------------------------------

def send_slack(picks):
    """要約結果をSlackに通知する。"""
    today = date.today().strftime("%Y/%m/%d")

    if not picks:
        text = f"📰 *WEB広告関連ニュース サマリー* — {today}\n直近24時間で該当するニュースは見つかりませんでした。"
        requests.post(SLACK_WEBHOOK_URL, json={"text": text})
        return

    lines = [
        f"📰 *WEB広告関連ニュース サマリー* — {today}",
        "直近24時間の主要ニュース TOP5",
        "",
    ]
    for i, pick in enumerate(picks, 1):
        source = f"（{pick['source']}）" if pick.get("source") else ""
        lines.append(f"{i}. *{pick.get('title', '')}*")
        lines.append(pick.get("summary", ""))
        lines.append(f"🔗 {pick.get('url', '')}{source}")
        lines.append("")

    requests.post(SLACK_WEBHOOK_URL, json={"text": "\n".join(lines)})


# ---------------------------------------------------------------------------
# メイン処理
# ---------------------------------------------------------------------------

def main():
    print("WEB広告関連ニュースの収集を開始...")

    candidates = fetch_news_candidates()
    print(f"  候補記事数：{len(candidates)}")

    print("AIによる重要記事の選定・要約中...")
    picks = select_and_summarize(candidates)
    print(f"  選定件数：{len(picks)}")

    send_slack(picks)
    print("Slackに通知しました")

    print("完了")


if __name__ == "__main__":
    main()
