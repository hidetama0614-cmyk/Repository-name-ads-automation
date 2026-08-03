"""
Salesforce「Google広告連携」レポート → スプレッドシート「元データ」 毎日差分反映スクリプト
・対象: Salesforceの「Google広告連携」レポート（全会員データ、WEB広告オーディエンス用）
・書き込み先: 「Google広告連携」スプレッドシート「元データ」タブ
・実行タイミング: 毎日 朝6時（日本時間）
・書き込み方法: 前回までにシートへ記録済みのメールアドレスと突き合わせ、
              まだ記録されていない（＝新しく増えた）会員だけをシート末尾に追記する
              （既存の行は一切変更しない）

【前提となる仕組み】
Salesforceのレポート取得APIは1回のリクエストで最大2,000行までしか返せない仕様のため、
このスクリプトは「作成日が新しい順」にレポートを2,000件だけ取得し、
その中からシートにまだ無いものだけを追記する、という設計にしている。
1日に増える会員数は100件未満のため、2,000件の枠に収まりきらないことは通常想定していない。
もし取得した2,000件が全て「新規」と判定された場合は、
本来もっと古くから未反映の会員がいる可能性があるため、警告を表示して手動確認を促す。

必須の環境変数（.env）:
  SALESFORCE_CLIENT_ID     : 接続アプリケーションのコンシューマー鍵
  SALESFORCE_CLIENT_SECRET : 接続アプリケーションのコンシューマーの秘密
  SALESFORCE_LOGIN_URL     : SalesforceのマイドメインURL（例: https://hacogym.my.salesforce.com）

実行方法:
  通常は必ずドライラン（確認のみ・書き込みなし）で試してから、
  問題なければ --write を付けて本番実行してください。
    python salesforce_member_sync.py            → 確認のみ（シートは変更されません）
    python salesforce_member_sync.py --write     → 実際にスプレッドシートへ書き込みます
"""

import os
import sys
import json
import requests

if sys.stdout.encoding != "utf-8":
    sys.stdout.reconfigure(encoding="utf-8")
    sys.stderr.reconfigure(encoding="utf-8")
import gspread
from dotenv import load_dotenv
from google.oauth2.service_account import Credentials

load_dotenv()

# ─── 設定 ─────────────────────────────────────────────────────
SALESFORCE_CLIENT_ID = os.getenv("SALESFORCE_CLIENT_ID")
SALESFORCE_CLIENT_SECRET = os.getenv("SALESFORCE_CLIENT_SECRET")
SALESFORCE_LOGIN_URL = os.getenv("SALESFORCE_LOGIN_URL")
SALESFORCE_API_VERSION = "v60.0"

SERVICE_ACCOUNT_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "service_account.json")
SPREADSHEET_ID = "1i4p-MNxyrNVpMs0fD5YS6KIA2e1T2CftIrZMTpjDFUI"
SHEET_NAME = "元データ"

REPORT_NAME = "Google広告連携"
CREATED_DATE_COLUMN = "CREATED_DATE"   # レポートの「作成日」列（並び替え・件数チェック専用。シートには書き込まない）
MAX_ROWS_PER_REQUEST = 2000            # SalesforceレポートAPIの1回あたりの取得上限


# ─── 必須環境変数チェック ─────────────────────────────────────
def check_env():
    required = {
        "SALESFORCE_CLIENT_ID": SALESFORCE_CLIENT_ID,
        "SALESFORCE_CLIENT_SECRET": SALESFORCE_CLIENT_SECRET,
        "SALESFORCE_LOGIN_URL": SALESFORCE_LOGIN_URL,
    }
    missing = [k for k, v in required.items() if not v]
    if missing:
        print("[エラー] 以下の環境変数が.envに設定されていません：")
        for k in missing:
            print(f"  - {k}")
        sys.exit(1)


# ─── Salesforce接続（クライアント認証情報フロー） ──────────────
def get_salesforce_session():
    res = requests.post(f"{SALESFORCE_LOGIN_URL}/services/oauth2/token", data={
        "grant_type": "client_credentials",
        "client_id": SALESFORCE_CLIENT_ID,
        "client_secret": SALESFORCE_CLIENT_SECRET,
    })
    if not res.ok:
        print(f"[エラー] Salesforce認証に失敗しました: {res.status_code} {res.text}")
        sys.exit(1)
    data = res.json()
    headers = {"Authorization": f"Bearer {data['access_token']}"}
    return headers, data["instance_url"]


def get_report_id(headers, instance_url, report_name):
    q = f"SELECT Id FROM Report WHERE Name = '{report_name}'"
    res = requests.get(
        f"{instance_url}/services/data/{SALESFORCE_API_VERSION}/query",
        headers=headers, params={"q": q},
    )
    if not res.ok:
        print(f"[エラー] レポート検索に失敗しました（{report_name}）: {res.text}")
        sys.exit(1)
    records = res.json().get("records", [])
    if not records:
        print(f"[エラー] レポートが見つかりません: {report_name}")
        sys.exit(1)
    return records[0]["Id"]


def fetch_recent_members(headers, instance_url, report_id):
    """
    レポートを「作成日が新しい順」に最大2,000件取得する。
    戻り値: (行データのリスト[{"email":.., "phone":.., "zip":.., "last_name":.., "first_name":.., "country":.., "created_date":..}, ...],
             総会員数)
    """
    res = requests.get(
        f"{instance_url}/services/data/{SALESFORCE_API_VERSION}/analytics/reports/{report_id}/describe",
        headers=headers,
    )
    if not res.ok:
        print(f"[エラー] レポート定義の取得に失敗しました: {res.text}")
        sys.exit(1)
    report_metadata = res.json()["reportMetadata"]

    original_columns = list(report_metadata["detailColumns"])
    report_metadata["detailColumns"] = original_columns + [CREATED_DATE_COLUMN]
    report_metadata["sortBy"] = [{"sortColumn": CREATED_DATE_COLUMN, "sortOrder": "Desc"}]

    res = requests.post(
        f"{instance_url}/services/data/{SALESFORCE_API_VERSION}/analytics/reports/{report_id}?includeDetails=true",
        headers={**headers, "Content-Type": "application/json"},
        json={"reportMetadata": report_metadata},
    )
    if not res.ok:
        print(f"[エラー] レポート実行に失敗しました: {res.text}")
        sys.exit(1)
    report = res.json()
    fact = report["factMap"]["T!T"]
    total_members = fact["aggregates"][0]["value"]

    members = []
    for row in fact["rows"]:
        values = [clean_value(cell.get("label")) for cell in row["dataCells"]]
        # values = [メール, 電話, 郵便番号, 姓, 名, 国, 作成日]（元のdetailColumns + CREATED_DATEの並び）
        email, phone, zip_code, last_name, first_name, country, created_date = values
        members.append({
            "email": email,
            "phone": normalize_phone(phone),
            "zip": zip_code,
            "last_name": last_name,
            "first_name": first_name,
            "country": country,
            "created_date": created_date,
        })
    return members, total_members


def clean_value(label):
    """Salesforceは空欄を'-'という文字列で返してくるため、空文字に変換する"""
    if label is None or label == "-":
        return ""
    return label


def normalize_phone(phone):
    """『元データ』シートの既存データは先頭の0を除いた形式で保存されているため、それに合わせる"""
    if phone.startswith("0"):
        return phone[1:]
    return phone


def dedup_key(member):
    """新規判定に使うキー。メールがあればメール、無ければ他の項目の組み合わせを使う"""
    if member["email"]:
        return member["email"].strip().lower()
    return "NOEMAIL|" + "|".join([member["phone"], member["zip"], member["last_name"], member["first_name"]])


# ─── メイン処理 ──────────────────────────────────────────────
def main():
    dry_run = "--write" not in sys.argv

    check_env()
    print(f"モード: {'ドライラン（書き込みなし）' if dry_run else '本番書き込み'}")
    print()

    # ① Salesforceから最新2,000件（作成日が新しい順）を取得
    print("① Salesforceに接続中...")
    headers, instance_url = get_salesforce_session()
    print("  接続成功")

    print(f"  レポート取得中: {REPORT_NAME}")
    report_id = get_report_id(headers, instance_url, REPORT_NAME)
    members, total_members = fetch_recent_members(headers, instance_url, report_id)
    print(f"  取得件数: {len(members)}件（Salesforce上の全会員数: {total_members}件）")
    print()

    # ② スプレッドシートに接続し、既存データを確認
    print("② スプレッドシートの既存データを確認中...")
    scopes = ["https://www.googleapis.com/auth/spreadsheets"]
    creds = Credentials.from_service_account_file(SERVICE_ACCOUNT_PATH, scopes=scopes)
    gc = gspread.authorize(creds)
    sh = gc.open_by_key(SPREADSHEET_ID)
    ws = sh.worksheet(SHEET_NAME)

    existing_rows = ws.get_all_values()[1:]  # ヘッダー除く
    existing_keys = set()
    for row in existing_rows:
        row = row + [""] * (6 - len(row))  # 列が足りない行を空文字で補完
        existing_member = {
            "email": row[0], "phone": row[1], "zip": row[2],
            "last_name": row[3], "first_name": row[4],
        }
        existing_keys.add(dedup_key(existing_member))
    print(f"  既存データ: {len(existing_rows)}行")
    print()

    # ③ 新規会員を判定（作成日が古い順に並べ替えてから判定＝追記順を自然にするため）
    print("③ 新規会員を判定中...")
    new_members = []
    for member in reversed(members):  # 新しい順→古い順に反転
        key = dedup_key(member)
        if key not in existing_keys:
            new_members.append(member)
            existing_keys.add(key)  # 取得結果内での重複防止

    print(f"  新規会員: {len(new_members)}件")
    for m in new_members[:20]:
        print(f"    {m['email'] or '(メールなし)'} / {m['last_name']}{m['first_name']} / 作成日: {m['created_date']}")
    if len(new_members) > 20:
        print(f"    ...ほか{len(new_members) - 20}件")
    print()

    if len(members) == MAX_ROWS_PER_REQUEST and len(new_members) == MAX_ROWS_PER_REQUEST:
        print(f"[警告] 取得した{MAX_ROWS_PER_REQUEST}件が全て新規と判定されました。")
        print("  未反映の会員がさらに古くから溜まっている可能性があるため、内容を確認してください。")
        print()

    if dry_run:
        print("ドライランのため、スプレッドシートへの書き込みは行いません。")
        print("内容を確認し、問題なければ --write を付けて再実行してください。")
        return

    if not new_members:
        print("新規会員がいないため、書き込みは行いません。")
        return

    # ④ 新規会員をシート末尾に追記
    print("④ シートに追記中...")
    values = [
        [m["email"], m["phone"], m["zip"], m["last_name"], m["first_name"], m["country"]]
        for m in new_members
    ]
    ws.append_rows(values, value_input_option="USER_ENTERED")

    print()
    print(f"完了しました！{len(new_members)}件の新規会員を「{SHEET_NAME}」シートに追記しました。")


if __name__ == "__main__":
    main()
