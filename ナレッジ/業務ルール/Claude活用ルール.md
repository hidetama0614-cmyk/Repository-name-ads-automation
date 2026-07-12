# Claude活用ルール

最終更新：2026-04-04

---

## 1. Slack通知のフォーマット

### ルール
通知タイトルの冒頭に **【種別】** を角括弧で明示する。

### 例
```
【クリエイティブ分析】今週のレポート
【P-MAX】アセット改善提案
【予算】キャンペーン配分の見直し
【週次サマリー】〇〇〜〇〇 実績報告
```

### 理由
Slackで通知が増えたとき、種別が一目でわかるようにするため。

---

## 2. ClaudeへのJSON出力依頼

Claude APIにJSON形式での出力を依頼する場合、レスポンスが不完全・非JSON形式になることがある。
以下の**3段階フォールバック**で実装すること。

### 実装パターン
```python
import re, time

def extract_json(response_text):
    # ステップ1：そのままパース試みる
    try:
        return json.loads(response_text)
    except json.JSONDecodeError:
        pass

    # ステップ2：{ 〜 } の範囲を抽出してパース
    match = re.search(r'\{.*\}', response_text, re.DOTALL)
    if match:
        try:
            return json.loads(match.group())
        except json.JSONDecodeError:
            pass

    # ステップ3：65秒待機してClaude APIに再リクエスト
    time.sleep(65)
    # → 再度APIを呼び出す
    return None
```

### ポイント
- `{ }` の範囲抽出（ステップ2）が最も効果的で、解析成功率が大幅に向上する
- 65秒待機はレートリミット回避のため
- プロンプト側でも「必ず `{` で始まり `}` で終わること」と明示する

---

## 3. API・パフォーマンス設定

### Claude API
- `max_tokens`: **8192** を基本とする（不足すると出力が途中で切れる）
- 分析対象データが多い場合は**費用上位150件**に絞ってからClaude APIに渡す

### Google Ads API（P-MAX）
- メトリクス取得用とラベル取得用の**2クエリに分割**して実行する
  - 1つのクエリにまとめるとAPIエラーになる場合がある
- 権限エラーが出る場合は`service_account.json`の権限スコープを確認する
