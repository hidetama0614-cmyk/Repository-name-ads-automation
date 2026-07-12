"""
GA4 MCP Server
Claudeのチャットから Google Analytics 4 の実績を問い合わせるための MCP サーバー
"""

import json
import os
from google.analytics.data_v1beta import BetaAnalyticsDataClient
from google.analytics.data_v1beta.types import (
    DateRange,
    Dimension,
    Metric,
    RunReportRequest,
    RunRealtimeReportRequest,
)
from google.oauth2 import service_account
from mcp.server.fastmcp import FastMCP

# ---- 設定 ----
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
SERVICE_ACCOUNT_FILE = os.path.join(BASE_DIR, "service_account.json")
CONFIG_FILE = os.path.join(BASE_DIR, "config.json")

with open(CONFIG_FILE, encoding="utf-8") as f:
    _config = json.load(f)

GA4_PROPERTY_ID = _config.get("ga4_property_id", "")

SCOPES = ["https://www.googleapis.com/auth/analytics.readonly"]


def get_client() -> BetaAnalyticsDataClient:
    credentials = service_account.Credentials.from_service_account_file(
        SERVICE_ACCOUNT_FILE, scopes=SCOPES
    )
    return BetaAnalyticsDataClient(credentials=credentials)


mcp = FastMCP("GA4 Analytics")


# ----------------------------------------------------------------
# ツール定義
# ----------------------------------------------------------------


@mcp.tool()
def run_ga4_report(
    metrics: list[str],
    dimensions: list[str],
    start_date: str = "30daysAgo",
    end_date: str = "today",
    limit: int = 20,
    property_id: str = "",
) -> str:
    """
    GA4 の汎用レポートを取得します。

    Args:
        metrics: 取得するメトリクス例 ["sessions", "activeUsers", "conversions", "totalRevenue"]
        dimensions: 取得するディメンション例 ["date", "sessionDefaultChannelGroup", "pagePath", "country"]
        start_date: 開始日 (例: "2024-01-01", "30daysAgo", "yesterday")
        end_date:   終了日 (例: "2024-01-31", "today")
        limit: 返す行数 (最大 10000)
        property_id: GA4プロパティID（省略時はconfig.jsonの値を使用）
    """
    pid = property_id or GA4_PROPERTY_ID
    if not pid:
        return "エラー: GA4プロパティIDが設定されていません。config.json の ga4_property_id を設定してください。"

    client = get_client()
    request = RunReportRequest(
        property=f"properties/{pid}",
        dimensions=[Dimension(name=d) for d in dimensions],
        metrics=[Metric(name=m) for m in metrics],
        date_ranges=[DateRange(start_date=start_date, end_date=end_date)],
        limit=limit,
    )
    response = client.run_report(request)

    # ヘッダー
    dim_headers = [h.name for h in response.dimension_headers]
    met_headers = [h.name for h in response.metric_headers]
    headers = dim_headers + met_headers

    rows = []
    for row in response.rows:
        dim_vals = [v.value for v in row.dimension_values]
        met_vals = [v.value for v in row.metric_values]
        rows.append(dict(zip(headers, dim_vals + met_vals)))

    result = {
        "period": f"{start_date} 〜 {end_date}",
        "row_count": len(rows),
        "data": rows,
    }
    return json.dumps(result, ensure_ascii=False, indent=2)


@mcp.tool()
def get_sessions_summary(
    start_date: str = "28daysAgo",
    end_date: str = "today",
    property_id: str = "",
) -> str:
    """
    セッション・ユーザー数・CV・直帰率などのサマリーを取得します。

    Args:
        start_date: 開始日（デフォルト: 28daysAgo）
        end_date: 終了日（デフォルト: today）
        property_id: GA4プロパティID（省略時はconfig.jsonの値を使用）
    """
    pid = property_id or GA4_PROPERTY_ID
    if not pid:
        return "エラー: GA4プロパティIDが設定されていません。"

    client = get_client()
    request = RunReportRequest(
        property=f"properties/{pid}",
        metrics=[
            Metric(name="sessions"),
            Metric(name="activeUsers"),
            Metric(name="newUsers"),
            Metric(name="conversions"),
            Metric(name="bounceRate"),
            Metric(name="averageSessionDuration"),
            Metric(name="screenPageViews"),
        ],
        date_ranges=[DateRange(start_date=start_date, end_date=end_date)],
    )
    response = client.run_report(request)

    met_headers = [h.name for h in response.metric_headers]
    if not response.rows:
        return "データなし"

    vals = [v.value for v in response.rows[0].metric_values]
    summary = dict(zip(met_headers, vals))

    # 読みやすく整形
    lines = [
        f"期間: {start_date} 〜 {end_date}",
        f"セッション数: {int(float(summary.get('sessions', 0))):,}",
        f"アクティブユーザー: {int(float(summary.get('activeUsers', 0))):,}",
        f"新規ユーザー: {int(float(summary.get('newUsers', 0))):,}",
        f"CV数: {int(float(summary.get('conversions', 0))):,}",
        f"直帰率: {float(summary.get('bounceRate', 0)):.1%}",
        f"平均セッション時間: {float(summary.get('averageSessionDuration', 0)):.0f}秒",
        f"PV数: {int(float(summary.get('screenPageViews', 0))):,}",
    ]
    return "\n".join(lines)


@mcp.tool()
def get_channel_report(
    start_date: str = "28daysAgo",
    end_date: str = "today",
    limit: int = 10,
    property_id: str = "",
) -> str:
    """
    流入チャネル（Organic, Paid Search, Direct 等）ごとのセッション・CV数を取得します。

    Args:
        start_date: 開始日
        end_date: 終了日
        limit: 表示件数
        property_id: GA4プロパティID（省略時はconfig.jsonの値を使用）
    """
    pid = property_id or GA4_PROPERTY_ID
    if not pid:
        return "エラー: GA4プロパティIDが設定されていません。"

    client = get_client()
    request = RunReportRequest(
        property=f"properties/{pid}",
        dimensions=[Dimension(name="sessionDefaultChannelGroup")],
        metrics=[
            Metric(name="sessions"),
            Metric(name="activeUsers"),
            Metric(name="conversions"),
            Metric(name="bounceRate"),
        ],
        date_ranges=[DateRange(start_date=start_date, end_date=end_date)],
        limit=limit,
    )
    response = client.run_report(request)

    rows = []
    for row in response.rows:
        channel = row.dimension_values[0].value
        sessions = int(float(row.metric_values[0].value))
        users = int(float(row.metric_values[1].value))
        cvs = int(float(row.metric_values[2].value))
        bounce = float(row.metric_values[3].value)
        rows.append(
            f"{channel}: セッション{sessions:,} / ユーザー{users:,} / CV{cvs:,} / 直帰率{bounce:.1%}"
        )

    return f"【チャネル別実績 {start_date}〜{end_date}】\n" + "\n".join(rows)


@mcp.tool()
def get_page_report(
    start_date: str = "28daysAgo",
    end_date: str = "today",
    limit: int = 10,
    property_id: str = "",
) -> str:
    """
    ページ別のPV数・平均エンゲージメント時間を取得します。

    Args:
        start_date: 開始日
        end_date: 終了日
        limit: 表示件数（上位N件）
        property_id: GA4プロパティID（省略時はconfig.jsonの値を使用）
    """
    pid = property_id or GA4_PROPERTY_ID
    if not pid:
        return "エラー: GA4プロパティIDが設定されていません。"

    client = get_client()
    request = RunReportRequest(
        property=f"properties/{pid}",
        dimensions=[Dimension(name="pagePath"), Dimension(name="pageTitle")],
        metrics=[
            Metric(name="screenPageViews"),
            Metric(name="averageSessionDuration"),
            Metric(name="bounceRate"),
        ],
        date_ranges=[DateRange(start_date=start_date, end_date=end_date)],
        limit=limit,
    )
    response = client.run_report(request)

    rows = []
    for row in response.rows:
        path = row.dimension_values[0].value
        title = row.dimension_values[1].value
        pv = int(float(row.metric_values[0].value))
        dur = float(row.metric_values[1].value)
        bounce = float(row.metric_values[2].value)
        rows.append(f"{path} ({title}): PV{pv:,} / 滞在{dur:.0f}秒 / 直帰率{bounce:.1%}")

    return f"【ページ別実績 上位{limit}件 {start_date}〜{end_date}】\n" + "\n".join(rows)


@mcp.tool()
def get_realtime_report(property_id: str = "") -> str:
    """
    現在アクティブなユーザー数とページ別のリアルタイムデータを取得します。

    Args:
        property_id: GA4プロパティID（省略時はconfig.jsonの値を使用）
    """
    pid = property_id or GA4_PROPERTY_ID
    if not pid:
        return "エラー: GA4プロパティIDが設定されていません。"

    client = get_client()
    request = RunRealtimeReportRequest(
        property=f"properties/{pid}",
        dimensions=[Dimension(name="unifiedScreenName")],
        metrics=[Metric(name="activeUsers")],
        limit=10,
    )
    response = client.run_realtime_report(request)

    total = sum(int(r.metric_values[0].value) for r in response.rows)
    lines = [f"リアルタイムアクティブユーザー: {total}人"]
    for row in response.rows:
        page = row.dimension_values[0].value
        users = int(row.metric_values[0].value)
        lines.append(f"  {page}: {users}人")

    return "\n".join(lines)


@mcp.tool()
def get_landing_page_report(
    start_date: str = "28daysAgo",
    end_date: str = "today",
    limit: int = 10,
    property_id: str = "",
) -> str:
    """
    ランディングページ別のセッション・CV・直帰率を取得します（広告流入分析に便利）。

    Args:
        start_date: 開始日
        end_date: 終了日
        limit: 表示件数
        property_id: GA4プロパティID（省略時はconfig.jsonの値を使用）
    """
    pid = property_id or GA4_PROPERTY_ID
    if not pid:
        return "エラー: GA4プロパティIDが設定されていません。"

    client = get_client()
    request = RunReportRequest(
        property=f"properties/{pid}",
        dimensions=[Dimension(name="landingPage")],
        metrics=[
            Metric(name="sessions"),
            Metric(name="conversions"),
            Metric(name="bounceRate"),
            Metric(name="averageSessionDuration"),
        ],
        date_ranges=[DateRange(start_date=start_date, end_date=end_date)],
        limit=limit,
    )
    response = client.run_report(request)

    rows = []
    for row in response.rows:
        page = row.dimension_values[0].value
        sessions = int(float(row.metric_values[0].value))
        cvs = int(float(row.metric_values[1].value))
        bounce = float(row.metric_values[2].value)
        dur = float(row.metric_values[3].value)
        rows.append(
            f"{page}: セッション{sessions:,} / CV{cvs:,} / 直帰率{bounce:.1%} / 滞在{dur:.0f}秒"
        )

    return f"【ランディングページ別 上位{limit}件 {start_date}〜{end_date}】\n" + "\n".join(rows)


if __name__ == "__main__":
    mcp.run(transport="stdio")
