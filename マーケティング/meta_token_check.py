"""
meta_token_check.py — Meta APIトークンの有効期限を確認してSlack通知するスクリプト

処理の流れ:
    1. Meta Graph API でトークンの有効期限を確認
    2. 残り10日以内ならSlackに更新リマインダーを送信
"""

import os
import requests
from datetime import datetime, timezone
from dotenv import load_dotenv

load_dotenv()

META_ACCESS_TOKEN = os.getenv("META_ACCESS_TOKEN")
SLACK_WEBHOOK_URL = os.getenv("SLACK_WEBHOOK_URL")
WARNING_DAYS = 10


def check_token_expiry():
    """トークンの有効期限を確認する。残り日数を返す（期限なしの場合はNone）。"""
    url = "https://graph.facebook.com/debug_token"
    params = {
        "input_token": META_ACCESS_TOKEN,
        "access_token": META_ACCESS_TOKEN,
    }
    response = requests.get(url, params=params)
    result = response.json()

    if "error" in result:
        raise Exception(f"Meta API エラー: {result['error']}")

    data = result.get("data", {})
    expires_at = data.get("expires_at", 0)

    if expires_at == 0:
        return None, None

    expiry_date = datetime.fromtimestamp(expires_at, tz=timezone.utc)
    now = datetime.now(tz=timezone.utc)
    days_remaining = (expiry_date - now).days

    return expiry_date, days_remaining


def send_slack_warning(expiry_date, days_remaining):
    """Slackに有効期限切れ警告を送信する。"""
    expiry_str = expiry_date.strftime("%Y/%m/%d")
    message = (
        f"⚠️ *【Meta広告】アクセストークンの期限切れが近づいています*\n"
        f"有効期限：*{expiry_str}*（残り *{days_remaining}日*）\n\n"
        f"以下の手順でトークンを更新してください：\n"
        f"1. Meta Business Manager → システムユーザー → スプシ\n"
        f"2. 「新しいトークンを生成」をクリック（有効期限：60日）\n"
        f"3. GitHub リポジトリ → Settings → Secrets and variables → Actions\n"
        f"4. `META_ACCESS_TOKEN` を編集して新しいトークンを貼り付けて保存"
    )
    requests.post(SLACK_WEBHOOK_URL, json={"text": message})


def main():
    print("Meta APIトークンの有効期限を確認中...")

    expiry_date, days_remaining = check_token_expiry()

    if days_remaining is None:
        print("✅ トークンは期限なしです")
        return

    print(f"  有効期限：{expiry_date.strftime('%Y/%m/%d')}（残り{days_remaining}日）")

    if days_remaining <= WARNING_DAYS:
        send_slack_warning(expiry_date, days_remaining)
        print(f"  ⚠️ 残り{days_remaining}日 → Slackに警告を送信しました")
    else:
        print(f"  ✅ まだ{days_remaining}日あります（{WARNING_DAYS}日以内になると通知）")


if __name__ == "__main__":
    main()
