"""
ai_tool_news_digest.py — 直近24時間の「仕事・業務活用向けAIツール」ニュースを要約してSlack通知するスクリプト

広告運用向けのAI活用ニュースは別の通知（web_ad_news_digest.py）でカバーしているため、
このスクリプトではそれ以外の、業務効率化に使えるAIツール全般のニュースを対象にする。

処理の流れ:
    1. Googleニュース検索（RSS）から、業務活用向けAIツールのキーワードで直近24時間の記事を収集
    2. Groq社のAI（openai/gpt-oss-20b）に、重要度の高い5件を選ばせて日本語で要約
    3. Slackに通知（タイトル・要約・情報元URL付き）
"""

import os
import json
import re
import time
from datetime import datetime, timedelta, timezone
from urllib.parse import quote

import feedparser
import requests
from groq import Groq
from dotenv import load_dotenv

load_dotenv()

JST = timezone(timedelta(hours=9))

GROQ_API_KEY      = os.getenv("GROQ_API_KEY")
SLACK_WEBHOOK_URL = os.getenv("SLACK_WEBHOOK_AI_URL")
MODEL             = "openai/gpt-oss-20b"
PICK_COUNT        = 5

# 「仕事・業務活用向けのAIツール」に絞った検索キーワード
# （広告運用向けのAI活用は web_ad_news_digest.py 側でカバーするため、
#   「広告」を含むキーワードはここでは使わない）
SEARCH_QUERIES = [
    "ChatGPT 新機能",
    "Claude AI 新機能",
    "Gemini AI 新機能",
    "Copilot 新機能",
    "生成AI 業務効率化",
    "AI エージェント 業務",
    "AI ツール ビジネス活用",
]

# 1クエリあたりの取得件数の上限（多すぎるとAIへの入力が肥大化するため）
MAX_PER_QUERY = 6

# AIに渡す候補記事の総数の上限（Groq無料枠のトークン上限に収めるため）
MAX_TOTAL_CANDIDATES = 20

# 同じ出来事を報じた記事同士とみなすタイトルの類似度のしきい値（0〜1）
# 媒体ごとに見出しの言い回し・語順が異なるため、語順に影響されない
# 文字bi-gram（2文字の組）の重なり具合（Jaccard類似度）で判定する
DUPLICATE_TITLE_THRESHOLD = 0.35


# ---------------------------------------------------------------------------
# 1. Googleニュース検索（RSS）から候補記事を収集
# ---------------------------------------------------------------------------

# Googleニュース側にブラウザからのアクセスだと認識してもらうためのヘッダー
# （付けないとGitHub Actionsのようなサーバー環境からのアクセスが弾かれることがある）
REQUEST_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                  "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
}


def _clean_title(raw_title):
    """Googleニュースのタイトル末尾に付く「 - 媒体名」を取り除く。"""
    if " - " in raw_title:
        raw_title = raw_title.rsplit(" - ", 1)[0]
    return raw_title.strip()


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
        title = _clean_title(entry.get("title", ""))
        if not link or not title:
            continue
        source = entry.get("source", {}).get("title", "") if isinstance(entry.get("source"), dict) else ""
        entries.append({"title": title[:100], "url": link, "source": source})

    return entries


def _title_bigrams(title):
    """タイトルを2文字ずつの組（bi-gram）の集合にする。語順に依存しない比較のため。"""
    return {title[i:i + 2] for i in range(len(title) - 1)}


def _is_duplicate_title(title, existing_bigram_sets):
    """同じ出来事を別の媒体が報じた記事（見出しの言い回しが違うだけ）かどうかを判定する。"""
    bigrams = _title_bigrams(title)
    if not bigrams:
        return False
    for existing in existing_bigram_sets:
        union = bigrams | existing
        if not union:
            continue
        similarity = len(bigrams & existing) / len(union)
        if similarity >= DUPLICATE_TITLE_THRESHOLD:
            return True
    return False


def fetch_news_candidates():
    """検索キーワードごとにGoogleニュースRSSを取得し、直近24時間の記事候補をまとめる。

    トークン上限対策として、特定のキーワードに偏らないよう各キーワードから
    順番に1件ずつ拾う（ラウンドロビン）方式で、上限件数まで集める。
    同じ出来事を複数媒体が報じている場合は見出しのbi-gram類似度で判定し、
    最初に見つかった1件だけを残す（別媒体・別URLでも重複扱いにする）。
    """
    per_query_entries = [_fetch_query_entries(query) for query in SEARCH_QUERIES]

    candidates = []
    seen_links = set()
    seen_title_bigrams = []
    index = 0
    while len(candidates) < MAX_TOTAL_CANDIDATES and any(index < len(e) for e in per_query_entries):
        for entries in per_query_entries:
            if index >= len(entries):
                continue
            entry = entries[index]
            if entry["url"] in seen_links or _is_duplicate_title(entry["title"], seen_title_bigrams):
                continue
            seen_links.add(entry["url"])
            seen_title_bigrams.append(_title_bigrams(entry["title"]))
            candidates.append(entry)
            if len(candidates) >= MAX_TOTAL_CANDIDATES:
                break
        index += 1

    return candidates


# ---------------------------------------------------------------------------
# 2. AIに重要な5件の選定・要約を依頼
# ---------------------------------------------------------------------------

PICK_SYSTEM_PROMPT = """あなたは仕事での活用に詳しいAIツールのニュース編集者です。
読者は、日々の業務効率化にAIツールを取り入れたい実務者です。

渡された「直近24時間のニュース候補一覧」から、仕事・業務活用に役立つAIツールの記事だけを最大5件選び、それぞれ日本語で2〜3文の要約を作成してください。

【選ぶべき対象（仕事・業務活用向けのAIツール）】
・ChatGPT・Claude・Gemini・Copilotなど主要AIツールの新機能・アップデート
・業務効率化・生産性向上に使える生成AIツール・AIエージェントの新サービス
・文書作成・データ分析・自動化などのビジネス活用に役立つAI機能の動き

【除外すべき対象】
・広告運用・マーケティングに特化したAI活用ニュース（別の通知でカバーしているため、ここでは扱わない）
・AIが絡まない一般的な企業ニュース・株価・人事異動
・専門的すぎるAI研究・学術論文の話題（実務にすぐ活かせないもの）
・具体的な業務活用に繋がらない、単なる話題性・炎上ニュース

「同じ出来事」とは、同一の発表・同一企業の同一の取り組みを複数媒体が報じているケースのみを指します。話題のジャンルが似ているだけで、発表元や具体的な内容が異なる記事（例：A社のAIエージェント新サービスと、B社の生成AI業務効率化ツールは別の出来事です）は、重複とみなさず別々に扱ってください。
上の「選ぶべき対象」に当てはまる記事が候補一覧に複数ある場合は、無理に減らさず該当する分だけ選んでください。本当に対象外の記事しかない場合にのみ件数を減らしてください（0件でも構いません）。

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
        f"以下は直近24時間のAIツール関連ニュース候補（{len(candidates)}件）です。\n\n"
        + json.dumps(candidates, ensure_ascii=False, indent=2)
    )

    for attempt in range(3):
        try:
            response = client.chat.completions.create(
                model=MODEL,
                max_tokens=2048,
                response_format={"type": "json_object"},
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
            print(f"  [!] JSON未検出 (試行 {attempt + 1}/3): {text[:300]!r}")

        except json.JSONDecodeError as e:
            print(f"  [!] JSON解析失敗 (試行 {attempt + 1}/3): {e} / 応答内容: {text[:300]!r}")
        except Exception as e:
            print(f"  [!] API エラー (試行 {attempt + 1}/3): {e}")

        if attempt < 2:
            time.sleep(5)

    print("  [X] AIによる要約に失敗しました。")
    return None


# ---------------------------------------------------------------------------
# 3. Slack通知
# ---------------------------------------------------------------------------

def send_slack(picks):
    """要約結果をSlackに通知する。

    picks が None の場合は「AIによる要約処理が失敗した」ことを示す
    （ニュース自体は見つかっていたが、処理エラーで通知できなかったケース）。
    picks が空リストの場合は「該当するニュースが本当になかった」ことを示す。
    """
    today = datetime.now(JST).strftime("%Y/%m/%d")

    if picks is None:
        text = (
            f"🤖 *仕事に使えるAIツール ニュース サマリー* — {today}\n"
            "⚠️ ニュース記事は見つかりましたが、AIによる要約処理でエラーが発生したため通知できませんでした。"
            "実行ログを確認してください。"
        )
        requests.post(SLACK_WEBHOOK_URL, json={"text": text})
        return

    if not picks:
        text = f"🤖 *仕事に使えるAIツール ニュース サマリー* — {today}\n直近24時間で該当するニュースは見つかりませんでした。"
        requests.post(SLACK_WEBHOOK_URL, json={"text": text})
        return

    lines = [
        f"🤖 *仕事に使えるAIツール ニュース サマリー* — {today}",
        f"直近24時間の主要ニュース TOP{len(picks)}",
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
    print("仕事に使えるAIツールニュースの収集を開始...")

    candidates = fetch_news_candidates()
    print(f"  候補記事数：{len(candidates)}")

    print("AIによる重要記事の選定・要約中...")
    picks = select_and_summarize(candidates)
    print(f"  選定件数：{'エラー' if picks is None else len(picks)}")

    send_slack(picks)
    print("Slackに通知しました")

    print("完了")


if __name__ == "__main__":
    main()
