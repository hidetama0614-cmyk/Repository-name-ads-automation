"""
Salesforceジム申込者レポート → 広告費按分計算シート 自動反映スクリプト
・対象: 福岡・広島・大阪エリアの月次ジム申込者数（Salesforceの「集客按分計算用」レポート）
・期間: 前月1か月分（Salesforceレポート側の「LAST_MONTH」フィルターで自動的に絞り込まれる）
・書き込み先: 「マーケ施策管理」スプレッドシート「広告費按分計算Ver.2」タブ
・実行タイミング: 毎月1日
・書き込み方法: シート先頭に前月ブロックをコピーして新しい行を作り、
              実施年・実施月・獲得数（Salesforce）だけを新しい値に上書きする
              （H列〜AB列の計算式はコピーにより自動的に複製される）

必須の環境変数（.env）:
  SALESFORCE_CLIENT_ID     : 接続アプリケーションのコンシューマー鍵
  SALESFORCE_CLIENT_SECRET : 接続アプリケーションのコンシューマーの秘密
  SALESFORCE_LOGIN_URL     : SalesforceのマイドメインURL（例: https://hacogym.my.salesforce.com）

実行方法:
  通常は必ずドライラン（確認のみ・書き込みなし）で試してから、
  問題なければ --write を付けて本番実行してください。
    python salesforce_gym_report.py            → 確認のみ（シートは変更されません）
    python salesforce_gym_report.py --write     → 実際にスプレッドシートへ書き込みます
"""

import os
import sys
import json
import requests

if sys.stdout.encoding != "utf-8":
    sys.stdout.reconfigure(encoding="utf-8")
    sys.stderr.reconfigure(encoding="utf-8")
import gspread
from collections import Counter
from datetime import date
from dotenv import load_dotenv
from google.oauth2.service_account import Credentials

load_dotenv()

# ─── 設定 ─────────────────────────────────────────────────────
SALESFORCE_CLIENT_ID = os.getenv("SALESFORCE_CLIENT_ID")
SALESFORCE_CLIENT_SECRET = os.getenv("SALESFORCE_CLIENT_SECRET")
SALESFORCE_LOGIN_URL = os.getenv("SALESFORCE_LOGIN_URL")
SALESFORCE_API_VERSION = "v60.0"

SERVICE_ACCOUNT_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "service_account.json")
SPREADSHEET_ID = "1xAF3qPgWRqnr6vL4NpteEwrDrSLXHHDj3aOxgq8uFx8"
SHEET_GID = 1310633425

# エリア名（スプレッドシートのD列表記）→ Salesforceレポート名
REPORT_NAME_BY_AREA = {
    "福岡エリア全": "集客按分計算用_一覧_福岡店舗",
    "広島エリア全": "集客按分計算用_一覧_広島店舗",
    "大阪エリア全": "集客按分計算用_一覧_大阪店舗",
}

TOTAL_ROW_LABEL = "エリア合計"
FIRST_DATA_ROW = 4          # ヘッダーは3行目、データは4行目から
LAST_COLUMN_TO_COPY = 28    # A〜AB列（AB列に「数式計算用としてAB列までコピー」と明記されているため）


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


# ─── 対象年月（前月）の計算 ────────────────────────────────────
def get_target_year_month(today):
    if today.month == 1:
        return today.year - 1, 12
    return today.year, today.month - 1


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


def fetch_store_counts(headers, instance_url, report_id):
    """レポートを取得し、店舗別の申込件数（Counter）を返す"""
    res = requests.get(
        f"{instance_url}/services/data/{SALESFORCE_API_VERSION}/analytics/reports/{report_id}",
        headers=headers,
    )
    if not res.ok:
        print(f"[エラー] レポート取得に失敗しました: {res.text}")
        sys.exit(1)
    report = res.json()
    rows = report["factMap"]["T!T"]["rows"]
    counts = Counter(row["dataCells"][-1]["label"] for row in rows)
    return counts, len(rows)


# ─── スプレッドシート：現在の先頭ブロック（前月分）の構造を検出 ─
def detect_current_block(ws):
    """
    行4から、実施年・実施月が変わる直前までを「現在の先頭ブロック」として検出する。
    戻り値: (開始行, 終了行, エリアごとの行情報のリスト)
      エリアごとの行情報 = {"area": エリア名, "store_rows": [(行番号, 店舗名), ...], "total_row": 行番号}
    """
    values = ws.get(f"A{FIRST_DATA_ROW}:E200", value_render_option="UNFORMATTED_VALUE")

    base_year, base_month = values[0][0], values[0][1]
    block_rows = []
    for i, row in enumerate(values):
        year = row[0] if len(row) > 0 else None
        month = row[1] if len(row) > 1 else None
        if year != base_year or month != base_month:
            break
        block_rows.append((FIRST_DATA_ROW + i, row))

    end_row = block_rows[-1][0]

    areas = []
    current_area = None
    for row_num, row in block_rows:
        area = row[3] if len(row) > 3 else ""
        store = row[4] if len(row) > 4 else ""
        if current_area is None or current_area["area"] != area:
            current_area = {"area": area, "store_rows": [], "total_row": None}
            areas.append(current_area)
        if store == TOTAL_ROW_LABEL:
            current_area["total_row"] = row_num
        else:
            current_area["store_rows"].append((row_num, store))

    return FIRST_DATA_ROW, end_row, areas, base_year, base_month


# ─── スプレッドシート：前月ブロックを複製して新しいブロックを作る ─
def duplicate_block_at_top(sh, start_row, end_row):
    block_size = end_row - start_row + 1
    start_index = start_row - 1  # 0-based
    requests_body = {
        "requests": [
            {
                "insertDimension": {
                    "range": {
                        "sheetId": SHEET_GID,
                        "dimension": "ROWS",
                        "startIndex": start_index,
                        "endIndex": start_index + block_size,
                    },
                    "inheritFromBefore": False,
                }
            },
            {
                "copyPaste": {
                    "source": {
                        "sheetId": SHEET_GID,
                        "startRowIndex": start_index + block_size,
                        "endRowIndex": start_index + block_size * 2,
                        "startColumnIndex": 0,
                        "endColumnIndex": LAST_COLUMN_TO_COPY,
                    },
                    "destination": {
                        "sheetId": SHEET_GID,
                        "startRowIndex": start_index,
                        "endRowIndex": start_index + block_size,
                        "startColumnIndex": 0,
                        "endColumnIndex": LAST_COLUMN_TO_COPY,
                    },
                    "pasteType": "PASTE_NORMAL",
                }
            },
        ]
    }
    sh.batch_update(requests_body)


# ─── メイン処理 ──────────────────────────────────────────────
def main():
    dry_run = "--write" not in sys.argv

    check_env()
    today = date.today()
    target_year, target_month = get_target_year_month(today)
    year_label = f"{target_year}年"
    month_label = f"{target_month}月"

    print(f"対象年月: {year_label}{month_label}")
    print(f"モード: {'ドライラン（書き込みなし）' if dry_run else '本番書き込み'}")
    print()

    # ① Salesforceからエリア別・店舗別の獲得数を取得
    print("① Salesforceに接続中...")
    headers, instance_url = get_salesforce_session()
    print("  接続成功")

    counts_by_area = {}
    for area, report_name in REPORT_NAME_BY_AREA.items():
        print(f"  レポート取得中: {report_name}")
        report_id = get_report_id(headers, instance_url, report_name)
        counts, total_rows = fetch_store_counts(headers, instance_url, report_id)
        counts_by_area[area] = counts
        print(f"    {dict(counts)}（合計{total_rows}件）")
    print()

    # ② スプレッドシートの現在の先頭ブロック構造を検出
    print("② スプレッドシートの構造を確認中...")
    scopes = ["https://www.googleapis.com/auth/spreadsheets"]
    creds = Credentials.from_service_account_file(SERVICE_ACCOUNT_PATH, scopes=scopes)
    gc = gspread.authorize(creds)
    sh = gc.open_by_key(SPREADSHEET_ID)
    ws = next(w for w in sh.worksheets() if w.id == SHEET_GID)

    start_row, end_row, areas, cur_year, cur_month = detect_current_block(ws)
    print(f"  現在の先頭ブロック: {start_row}〜{end_row}行目（{cur_year}{cur_month}分）")
    for area_info in areas:
        stores = [s for _, s in area_info["store_rows"]]
        print(f"    {area_info['area']}: {stores}")
    print()

    # 二重実行防止：先頭ブロックが既に対象年月なら、重複作成を避けて処理を中止する
    if cur_year == year_label and cur_month == month_label:
        print(f"[中止] 先頭ブロックが既に{year_label}{month_label}分になっています。"
              f"同じ月に2回実行すると行が重複するため、処理を中止します。")
        sys.exit(0)

    # ③ 突き合わせと新しい値の計算（安全チェック含む）
    print("③ Salesforceデータとスプレッドシートの店舗を突き合わせ中...")
    plan = []  # (行番号, 店舗名 or 合計, 新しいG値)
    errors = []
    for area_info in areas:
        area = area_info["area"]
        sf_counts = counts_by_area.get(area)
        if sf_counts is None:
            errors.append(f"エリア「{area}」に対応するSalesforceレポートが設定されていません")
            continue

        matched_total = 0
        for row_num, store in area_info["store_rows"]:
            count = sf_counts.get(store, 0)
            plan.append((row_num, store, count))
            matched_total += count

        sf_total = sum(sf_counts.values())
        if matched_total != sf_total:
            unmatched = set(sf_counts.keys()) - {s for _, s in area_info["store_rows"]}
            errors.append(
                f"エリア「{area}」: Salesforce側の件数合計({sf_total})とスプレッドシートで一致した件数合計({matched_total})が"
                f"一致しません。スプレッドシートに存在しない店舗名の可能性があります: {unmatched}"
            )
            continue

        if area_info["total_row"]:
            plan.append((area_info["total_row"], TOTAL_ROW_LABEL, matched_total))

    if errors:
        print("[エラー] 安全チェックに失敗したため、処理を中止します。")
        for e in errors:
            print(f"  - {e}")
        sys.exit(1)

    print("  突き合わせ結果:")
    for row_num, store, count in plan:
        print(f"    {row_num}行目 {store}: {count}")
    print()

    if dry_run:
        print("ドライランのため、スプレッドシートへの書き込みは行いません。")
        print("内容を確認し、問題なければ --write を付けて再実行してください。")
        return

    # ④ 前月ブロックを複製して新しいブロックを作成
    print("④ 前月ブロックを複製して新しい行を挿入中...")
    duplicate_block_at_top(sh, start_row, end_row)
    print(f"  {start_row}〜{end_row}行目に新しいブロックを作成しました")

    # ⑤ 実施年・実施月・獲得数（Salesforce）を新しい値で上書き
    print("⑤ 実施年・実施月・獲得数を書き込み中...")
    num_rows = end_row - start_row + 1
    ws.update(range_name=f"A{start_row}:B{end_row}", values=[[year_label, month_label]] * num_rows, value_input_option="USER_ENTERED")

    g_updates = [{"range": f"G{row_num}", "values": [[count]]} for row_num, _, count in plan]
    ws.batch_update(g_updates, value_input_option="USER_ENTERED")

    print()
    print(f"完了しました！{year_label}{month_label}分のデータを{start_row}〜{end_row}行目に反映しました。")


if __name__ == "__main__":
    main()
