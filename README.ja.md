# pi-web-dispatch

**外部オーケストレーターから、[PI WEB](https://github.com/Gang-of-Beads/pi-web)
経由で固定の [Pi](https://pi.dev) セッションへ作業を送出し、構造化報告を
機械回収する道具です。**

[English](README.md) | 日本語

> **非公式ツールです。** pi-web-dispatch は PI WEB、Pi、その他いかなる
> オーケストレーター製品とも提携していません。自分で運用する PI WEB
> インスタンスへ話しかける第三者クライアントです。

送出者は任意の外部オーケストレーターで構いません。例えば Muse、Codex、
Claude Code、Grok Build、あるいは単なるスクリプトやスケジューラでも使え
ます。特定の製品への依存はなく、いずれとも提携していません。生メッセージ
送信との差は次の点です。

- **宛先の固定。** 作業はプロジェクトキーで宛て、registry が各プロジェクトを
  固定の Pi セッションと作業ディレクトリに対応付けます。記憶頼みの
  セッションID直指定はありません。
- **送出前確認（preflight）。** セッションの存在、idle 状態、想定モデル
  （任意）、プロジェクトの `max_active` 上限に加え、registry の cwd で
  メッセージを取得できることを確認してから送ります（statuses にある
  セッションで 404 なら `cwd-mismatch` として送出前に終了コード 3）。
  宛先が稼働中なら割り込まずキューに入れます。
- **冪等性。** 同一内容（プロジェクト＋base＋本文）は、前回の dispatch が
  未終了の間は二度送りません。台帳とセッション既存メッセージの両方で
  確認します。台帳の重複確認が主で、セッションの hash 検索はフォール
  バックとして末尾だけ（`limit=400`）を読むため、末尾より古いマーカーは
  見逃すことがあります。
- **台帳。** すべての dispatch は追記専用 JSONL のイベント列
  （`queued → sent → replied / blocked / unknown …`）です。状態はイベント
  から導出し、上書き式の状態ファイルは持ちません。
- **ページング収集。** `collect`（と `watch`）はセッションのメッセージ
  末尾（`limit=400`）から読み始め、dispatch id が全体トークンとして
  見つかるまで `before=start` で遡り、見つからない場合は蓄積した全履歴を
  返すため、長い固定セッションでも収集が遅くなりません。ページングには
  上限（最大1000ページ）と非進行ページの拒否があります。`collect` は
  sent/unknown の全対象を並行（8ワーカー）で先読みし、セッション単位で
  グループ化して各ページを1回だけ取得します。台帳遷移は直列のまま、
  1セッションの先読み失敗はその dispatch に隔離されます。
- **報告契約。** 各パッケージの末尾に構造化ブロック
  （`status / commits / tests / decisions / unresolved`）を必須とし、
  簡潔な雛形を `collect` が機械解析します。各フィールドは別行でも、マーカー後の同じ
  1行にすべて並んでも解析されます（次のマーカーまでをフィールド名で
  分割し、`status`/`commits`/`tests`/`decisions`/`unresolved` の正規順
  のみを採用するため、自由文値中の前のフィールド名は分割されません）。
  薄い報告（`commits`/`decisions`/`unresolved` が none、`tests` が
  not-run/空）にはブロック前の本文冒頭600字を `body_excerpt` として
  添えます（超過時は省略記号）。旧報告ブロック・テンプレートエコーや
  単独の `(hash:...)` 行は除外し、verbatim の `<...>` プレースホルダは
  空欄扱い、欄値中の hash マーカーは薄さ判定前に除去します。
  ブロックの無い返信では猶予期間中は状態が進まず、猶予経過後に
  `abandoned`（no-report）へ終端化されます。
- **`/goal` モード。** 長い仕様実装向けに、ヘッダなしの `/goal <パス>`
  メッセージを送って pi-goal 拡張を実際に発火させます。ファイル同一性
  （sha256）の照合と、`goal_complete` からの報告回収を含みます。
  `--save-first` は goal-package を対象マシンへ保存し、完了確認後に
  `/goal` を送ります。
- **abandoned 終端化。** セッションが途中で止められた、報告なしでターンが
  終わった、送信が届いていなかった、キューのファイルが失われた、といった
  dispatch は放置すると `max_active` の枠を永久占有します。`collect`
  （および idle なのに詰まった `flush`／`send`）が、証拠が揃ったものを
  終端状態 `abandoned` へ遷移させます。abort は即時、報告なし・dispatch
  メッセージ消失・未達は30分の猶予後、キュー・ファイル消失
  （`queue-lost`）は即時で、理由と根拠は台帳に残ります。
- **steer 訂正。** `send --steer` は稼働中セッションへの訂正・停止指示を
  キューを迂回して即時割り込ませます。止めたかった作業の完了後に届く
  ことがありません。報告契約はなく、`max_active` 枠も占有しません
  （終端状態 `steered`）。セッション不存在・`expected_model` 不一致の
  検査は引き続き適用されます（セッションが statuses に無く
  `expected_model` を確認できない場合も steer は止まります）。registry
  cwd 不一致（messages 404）は終了コード 3 で steer を止め、preflight
  失敗（PI WEB 到達不可・予期しない取得エラー・不正なレスポンス）は
  終了コード 7 で止まります。
- **fail-closed なガード。** 秘密情報らしきパターンを含む本文は拒否します。
  結果を確認できない送信は `unknown` として記録し、自動再送しません
  （`collect` がセッション内の dispatch id で確定させます）。未完了の
  `/goal` があるセッションへ新しい `/goal` は重ねません。

## 信頼境界（最初に読んでください）

PI WEB 自体が、信頼できる利用者が私的ネットワークで使う前提です。
ユーザーアカウントはなく、到達できる者はエージェント起動・ターミナル・
ファイル読み書きをそのユーザーとして行えます。pi-web-dispatch の境界も
まったく同じです。**あなたの PI WEB に対して本ツールを実行できる者は
Pi セッションに作業をさせられますし、`--save-first` は加えてエージェント
経由で対象マシンへファイルを書き込みます。** PI WEB は localhost、
tailnet／VPN、SSH トンネル、認証付きリバースプロキシのいずれかの内側に
置き、公開インターネットへ直接出さないでください。二層目として PI WEB の
access token（下記 `PI_WEB_ACCESS_TOKEN`）の併用も検討してください。

## 互換性：内部プロトコル依存、確認済みは1バージョンのみ

ここで使う HTTP 経路
（`/api/machines/local/sessions/.../operations/apply`、`/sessions/statuses`、
`/sessions/:id/messages`、`/api/pi-web/status`）は PI WEB の内部クライアント
プロトコルです。**文書化された公開APIではなく、安定性保証はありません。**
PI WEB の更新で変わる可能性があります。

実働確認済みは PI WEB **2.202611.10** のみです。他のバージョンでも動く
かもしれませんが未確認です。`pi-web-dispatch doctor` が接続先のバージョンを
表示し、確認済みでなければ警告します。新しい PI WEB バージョンに頼る前に、
使い捨てセッションで send / collect / goal を試してください。

## インストール

Python 3.11 以上。実行時依存はありません（標準ライブラリのみ）。

```sh
git clone <this-repo> && cd pi-web-dispatch
pip install .
```

インストールせずに `PYTHONPATH=src python3 -m pi_web_dispatch.cli …` でも
動きます（モジュール直接実行も可）。

## 設定

設定は環境変数で行い、コマンドラインの `--base-url` / `--data-dir` が
優先されます。

| 変数 | 意味 | 既定 |
|---|---|---|
| `PI_WEB_BASE_URL` | PI WEB のベースURL | `http://127.0.0.1:8504` |
| `PI_WEB_ACCESS_TOKEN` | PI WEB の access token。`Authorization: Bearer …` で送り、台帳・ログには出しません | 未設定 |
| `PI_WEB_DISPATCH_HOME` | データディレクトリ | `$XDG_DATA_HOME/pi-web-dispatch` または `~/.local/share/pi-web-dispatch` |
| `PI_WEB_DISPATCH_DEVICE_ID` | 生成済み device id の上書き（移行用） | 初回生成してデータディレクトリに保存 |

標準のプロキシ変数（`HTTPS_PROXY` 等）は urllib が尊重します。

データディレクトリには `registry.json`、`ledger.jsonl`、`queue/`、
`packages/`、`locks/`、`state/`（seq 番号と device id）が入ります。
[examples/registry.example.json](examples/registry.example.json) から
始めてください。

- `cwd` は **PI WEB マシン側**の作業ディレクトリ（Pi から見たパス）です。
- `session: null` のプロジェクトは `register-session` で固定セッションを
  一度だけ作成して記録します。`send` 中にセッションを自動作成することは
  なく、セッションが無ければ作り直さず停止します。
- `allowed_types` はプロジェクトが受け付ける dispatch 種別を制限します。
- `max_active` は送信済み・未返信の上限です（既定1＝厳密に直列）。
- `expected_model`（任意、`"provider/model-id"`）は、セッションの実モデルが
  違う場合に送出を止めます。本ツールはモデルを切り替えません。モデルは
  セッション側の設定に従います。

## クイックスタート：オーケストレーターに貼る

Muse、Codex、Claude Code、Grok Build など、シェルコマンドを実行できるオーケストレーターを使っている場合は、プレースホルダを埋めて次のプロンプトをそのまま貼ってください。

```text
pi-web-dispatch を導入して、PI WEB 経由で私の Pi セッションへ作業を送出できるようにしてください。

1. https://github.com/wai55555/pi-web-dispatch を clone し、その中で `pip install .` を実行する。
2. 私の PI WEB は <PI_WEB_BASE_URL> にあります（例: http://127.0.0.1:8504、または tailnet/VPN の URL）。access token が必要な場合は私に聞き、PI_WEB_ACCESS_TOKEN として渡すこと。トークンを表示しないこと。
3. PI_WEB_BASE_URL を設定して `pi-web-dispatch doctor` を実行し、結果を見せる。
4. examples/registry.example.json を基にデータディレクトリへ registry を作る。プロジェクトは1件で、キー <PROJECT_KEY>、cwd は <PI_WEB側マシンでのワークスペースパス>。続けて `pi-web-dispatch register-session --project <PROJECT_KEY>` を実行する。
5. 最初のテストとして type `question` の送出を1件送り、Pi セッションに作業ディレクトリと現在の git ブランチを報告させ、構造化された返信を待って見せる。

規則: 私が言わない限り max_active は 1 のままにすること。送信結果が unknown になったら決して再送せず、まず `pi-web-dispatch collect` を実行すること。長い仕様実装の送出の前には、送ろうとしているパッケージを私に見せること。
```

自分で導入する場合は、同じ手順をシェルコマンドで実行できます。

```sh
git clone https://github.com/wai55555/pi-web-dispatch
cd pi-web-dispatch && pip install .
export PI_WEB_BASE_URL=http://127.0.0.1:8504   # あなたの PI WEB の URL
# export PI_WEB_ACCESS_TOKEN=...               # PI WEB が token を要求する場合のみ
pi-web-dispatch doctor
mkdir -p ~/.local/share/pi-web-dispatch
cp examples/registry.example.json ~/.local/share/pi-web-dispatch/registry.json
# registry.json を編集する: プロジェクトキーと cwd（Pi から見たパス）
pi-web-dispatch register-session --project demo-app
pi-web-dispatch send --project demo-app --type question --body-file question.md --wait 600
pi-web-dispatch collect
```

## 使い方

```sh
pi-web-dispatch --version                  # バージョンを表示
pi-web-dispatch doctor                     # 接続とバージョンの確認
pi-web-dispatch register-session --project demo-app

# 既定は非同期：PI WEB が受理したら戻る
pi-web-dispatch send --project demo-app --type review-fix \
    --base <head-sha> --body-file finding.md

# 構造化返信を待つ（対話利用）
pi-web-dispatch send --project demo-app --type question \
    --body-file question.md --wait 600

pi-web-dispatch collect    # 返信を回収して台帳を進める
pi-web-dispatch status     # 未完了の dispatch 一覧
pi-web-dispatch flush      # idle になった宛先のキューを送る
pi-web-dispatch watch      # 監視サイクル1回: flush + collect + 終端通知
```

オーケストレーターやスケジューラの典型ループは `collect` → `flush` →
次の `send` の判断です。常駐プロセスはなく、すべてのコマンドは一回限りの
プロセスで、実行間の記憶は台帳だけです。

人手なしで運用するには、`watch` を定期実行します（例: cron や systemd
timer から毎分）。各サイクルはキュー済みの dispatch を flush し（キュー・
ファイルが失われた queued は abandoned 化、`extra` 非オブジェクト・
不正な id・symlink の package・`packages/<dispatch_id>.txt` 外の package
パス等の壊れたキュー項目は ledger 上 queued ならエラー付きで hold、記録が
無ければ orphan として明示的に除去して非ゼロ終了し、package 欠落は後続を止めず hold）、
idle なセッションから返信を collect し、
終端遷移を JSON として出力します。`watch --on-terminal CMD`
は遷移ごとに CMD を実行し、遷移 JSON を stdin に渡すので、スケジューラや
エージェントフックは実際に何かが終わったときだけ起きれば済みます。
終端通知は ack 方式です：出した遷移は `pending`（`first_emit_at`・
`last_emit_at`・`emits`）に入り、転送側が
`pi-web-dispatch watch ack <dispatch_id>...` を実行するまで `notified` に
移りません。ack が無ければ600秒ごとに `renotify: true` と `emits` 付きで
再通知し、`--on-terminal` を再実行します。転送完了または処理済みを確認
した後だけ ack してください。転送依頼を渡しただけで転送していない場合は
pending のままにします。`--on-terminal` フックの内側から `watch ack` を
実行しないでください（フック実行中は watch ロックが保持されており、
フック子プロセスには `PI_WEB_DISPATCH_WATCH_IN_HOOK` が設定されるため、
内側の ack はロック待ちに入らず即座にエラーになります。真と解釈される
値は `1`/`true`/`yes`/`on` のみで、フック復帰後に非同期 relay が ack する
構成では `PI_WEB_DISPATCH_WATCH_IN_HOOK` を unset するか `0`/`false` に
してください）。フック外の
`watch ack` は watch ロックを待って取得し、pending に無い id を通知済みに
せず、二重 ack は成功扱いです。`watch ack` は `--dry-run`・
`--on-terminal`・id なしを検証エラーとして拒否します。not_pending の id
が含まれる場合や状態ファイル不在・不正時は非ゼロ終了しますが、同じ呼び
出し内の pending の id は通知済みとして書き込まれます（部分成功）。
未知の id は通知済みになりません。
flush は手動 `flush` とロックで排他されます。send と flush は冪等性確認・
preflight・送出まで共通の send ロックで直列化されます（`--save-first` は
再入可能、`--wait` 中は待機前にロックを解放（入れ子の save-first wait も
同様）、`--dry-run` はロック不要）。lastActivityAt が無いセッションは
60秒の短い回収スロットルを使います。終端通知は at-least-once で、
フックの非ゼロ終了や例外は記録されて次サイクルに再試行され、成功した
通知ごとに状態を保存し、フックの出力は JSON に混ざらないよう捕捉されます。
状態ファイルが無い初回は既存終端を通知済みとして seed し、破損・型違いは
履歴の再生も通知の喪失もせずエラーとして報告してファイルを触りません。
破損からの回復は、有効な JSON に直して `notified` に通知済みの dispatch
id を列挙する（`last_collect` はオブジェクト）か、バックアップを復元します。
未通知の終端が残っている間にファイルを削除すると既存終端がすべて通知済み
として seed され、`notified` を `[]` に戻すと全履歴が再生されるため、どちらも
避けてください。`last_collect` の値が activity 文字列の旧形式は `notified`
を保持したまま移行され、不正な個別エントリは通知を抑制せずに破棄されます。
フックはプロセスの全環境（設定されていれば `PI_WEB_ACCESS_TOKEN` を含む）を
継承し、stdout/stderr をサイズ上限なしでメモリに捕捉し、UTF-8（出力は置換
デコード）で実行します。1フック120秒のタイムアウトは1サイクル300秒の
残予算で上限化し、タイムアウト時はフックのプロセスグループを終了します
（起動時間と kill 後の drain 最大約5秒で公称予算をわずかに超えうる）。
killpg が OSError でも proc.kill にフォールバックして drain を続行します。
失敗・延期した遷移は次サイクル向けにローテーションされ、フック成功後の
状態保存に失敗してもそのサイクルの残フックは実行されます（at-least-once で再試行）。`setsid` で切り離した子孫は残りうるほか、stdout/stderr を
開いたままにする子孫がいる場合はフックが正常終了していてもタイムアウト
扱いとなり、毎サイクル失敗として再実行されます。タイムアウトエラーには
捕捉できた stderr が含まれます。`--dry-run` は副作用・状態保存・
フック実行なしで、キュー件数と現在すでに終端かつ未通知の遷移プレビューを
出力します（collect/abandoned の遷移はシミュレートしません。状態ファイルが
不正な場合は全終端をプレビューして `notified` の再構築を支援します。台帳読み取り
エラー時はプレビューを抑止し `preview_deferred` を記録します）。
`--on-terminal` に空文字は CLI 検証でサイクル実行前に拒否されます。
状態ファイルは内容が変わったときだけ書き換えられます（ただしフック実行前に
保存可否を確認するプローブは内容が同じでも強制的に書き換え・fsync します）。
`notified` は剪定されません（dispatch 履歴に応じて線形に成長し、通知成功ごとに
fsync されます。台帳の一時欠落後の再通知を防ぐための at-least-once トレードオフ
です）。台帳ファイルが不在・空・空白のみの間は初回シーディングを延期し、内容が
現れた時点で `state_ts + 1 <= seed_cutoff` を満たす確実に古い終端だけを通知済み
扱いにするため、同一秒やそれ以降の新しい終端は再通知側に倒されます。`seed_pending`
で `seed_cutoff` が欠落・非有限の状態は不正としてエラー表示し、状態ファイルは
変更しません。台帳が不在・空の間、flush はキューを削除・送信せず非ゼロで保持し、
`.failed` マーカーが共存するキューは回復成功まで保持します。台帳読み取りエラー中は
watch の遷移・状態保存を抑止し、`collect`/`flush` は終了コード 1 と統一エラー
メッセージを返します。`status` は読み取り専用でデータディレクトリやロックファイルを作らず、
orphan キューは status/collect/watch で報告されます。送信ロック競合・
スキャン中のロック出現・通常ファイルでない/FIFO のロック・lock open/flock
失敗はキュー件数付きの専用確認延期として表面化し、キューが空なら即時正常
終了します。書き手側の全ロック（watch.lock を含む）も同じ no-follow 通常ファイル/inode
検証ヘルパーを使い、FIFO・symlink・置換ロックは traceback ではなく統一
LOCK ERROR になります。ロック失敗時はキューを再一覧し、空になっていれば正常終了します。
台帳の同時追記で破損行を読んだ場合は一度だけ再読します。send は台帳ゲート前に inode/内容 prefix の snapshot を取得し、履歴ありで
snapshot が取得できない場合は適用前に拒否します。snapshot 後〜追記までの
削除・再作成も追記時照合で拒否します。適用/queue 中に履歴が消失・再作成された場合は
expected_states 経路も含めて記録を拒否します。`send` は queue/適用の直前に
台帳エラーを再確認し（`--save-first` 待機後を含む）、queue の台帳追記も
台帳ロック下で検査するため、apply 中・追記中の破損台帳に成功扱いの記録を
追加しません。statuses を取得できない間（不正エントリや `statuses` キー欠落を含む）も、
abandoned 判定は行わずに報告回収は継続（猶予期間内はスロットル）し、失敗は
記録されます。別の flush が
flush ロックを保持中なら、watch は終端通知を止めずにそのサイクルの flush を
スキップし、`flushed: false` と `flush` エラーを結果に記録します。別の watch が
watch ロックを保持中なら、`skipped: locked` と warning を出力します（実行中サイクルとの
正常な競合のため終了コードは 0 です）。statuses 取得失敗・壊れた queue/registry・
フック失敗などのサイクルエラーは JSON の `errors`（またはトップレベル
`error`）に残り、`watch` は終了コード 1 を返します。

### `/goal` モード

前提として、対象セッションに pi-goal 拡張が入っている必要があります。
通常パッケージでは本文が先頭に来るため、本文が `/goal` で始まると
拡張が意図せず発火します（そのため通常送出で本文が `/goal` で
始まる場合は検証エラーで止めます）。

```sh
pi-web-dispatch send --project demo-app --type spec-impl \
    --base <head-sha> --body-file goal-package.md \
    --goal --save-first \
    --goal-path /home/user/projects/demo-app/goal-package.md
```

`--body-file` は goal-package のローカル控えです。`--save-first` では
まず保存指示を送出し、その構造化完了報告を確認してから `/goal` を
送ります。`/goal` メッセージにはローカル控えの LF 正規化 sha256 が
埋め込まれ、エージェントは開始前に対象マシン側ファイルの一致を確認し、
一致しなければ `status: blocked` で止まります。報告は `goal_complete` の
summary から回収します（`goal_complete` 後は最終テキストが出ないことが
あるため）。`goal_blocked` で終わった goal は `blocked` として回収します。

`--put-first` は転記ではなく PI WEB の workspace ファイル API で直接
ファイルを配置します。

```sh
pi-web-dispatch send --project demo-app --type spec-impl \
    --base <head-sha> --body-file goal-package.md \
    --goal --put-first \
    --goal-path /home/user/projects/demo-app/goal-package.md \
    --put-file ./spec.md=/home/user/projects/demo-app/spec.md
```

配置順はエントリファイル（`--body-file` を `--goal-path` へ）、各
`--put-file LOCAL=ABSOLUTE_PATH`、そしてコミット点として最後に
`<goal-path>.manifest.json` です。manifest は配置した各ファイルの
`path`・生バイトの `sha256`・`bytes` を列挙します。ターゲットは絶対パスで
空白を含まず、ドットファイル・ドットフォルダ（`.git`, `.env`）を含まず、
拡張子が `.md` `.txt` `.json` `.yaml` `.yml` `.toml` `.csv` のいずれか
である必要があります。ローカルファイルは厳密な UTF-8 テキストで、
既存の秘密情報パターン検査を通る必要があります。登録済み workspace の
いずれにも含まれないターゲットは検証エラー（終了コード 6、配置も送出も
行わない）です。配置に失敗した場合は終了コード 3 で中止し、`/goal` は
送りません。配置は preflight 後に行い、未終了の put-first dispatch が
同じターゲットパスを使用中なら PUT 前に中止します。ローカルパスに `=` が
含まれる場合は絶対ターゲットになる最後の `=` で分割し、曖昧な指定は
拒否します。重複ターゲットはパス正規化後（Windows ドライブパスは
大文字小文字を区別しない）に比較し、`--dry-run` はターゲット制約・
workspace 解決・ターゲット競合・既存ファイル競合を配置せず検証します。
既存ファイルが同一（サイズと sha256 が一致、または切り詰め読み戻しの
内容がローカル先頭と一致）なら配置済みとして扱い、内容が異なる場合は
`--put-overwrite` がない限り中止します。途中の PUT が失敗した場合は
その実行が新規作成したファイルを削除します（既存ファイルは削除しません）。短い `/goal` メッセージは開始前に manifest の各ファイルの
sha256 とバイト数を確認するよう指示します（不一致・不在なら作業せず
`status: blocked`）。`--put-first` は `--goal` 必須で、`--save-first`・
`--steer` とは併用できません。台帳の detail には `manifest_path` と配置
ターゲット一覧を記録します。`--save-first` は小さいファイル用のフォール
バックとして残ります。

### 既知の制限

- `flush` の未完了 `/goal` 確認と `--wait` ポーリングはメッセージ末尾
  （`limit=400`）だけを読みます。非常に長い dispatch により末尾から
  押し出された goal マーカーや報告はこれらの確認で見逃すことがあります
  （collect は遡って取得し、dispatch を終端化できます）。
- put-first のターゲット競合確認は、この台帳の未終了
  （`queued`/`sent`/`unknown`）put-first dispatch だけを見ます。
  `blocked`/`abandoned`/`cancelled` などの終端状態は goal が停止した
  証明にはならず、このツール外や別台帳で開始された goal は対象外です。
- put-first でファイルを配置した後に台帳追記が失敗した場合、ファイルは
  対象マシンに存在しますがターゲット競合確認からは見えません。台帳を
  修復し、必要に応じてファイルを確認・削除してください。
- 部分配置のロールバックは失敗した実行が新規作成したファイルだけを
  削除します。`--put-overwrite` で上書き済みの既存ファイルは、後続の
  失敗で元の内容に戻りません。

### 終了コード

| コード | 意味 |
|---|---|
| 0 | 正常（受理・重複検出・dry-run・collect/status/flush/watch/doctor 正常） |
| 1 | エラー記録（`watch`/`status` のエラーは JSON/stderr 出力で台帳読み取りエラー、orphan キュー、キュー一覧エラー含む。`watch ack` は not_pending の id、watch state の不在・不正、`--on-terminal` フック内からの ack 実行で終了コード 1。`send` は読み取りエラー時に非 dry-run の適用を拒否し dry-run でも明示エラー。`collect`/`flush` は台帳読み取りエラー、キュー一覧・隔離回復・マーカーエラー、台帳不在時のキュー保持、orphan 除去の明示、エラー付きで保持またはスキップした不正キュー項目、queued 状態が台帳に残る bad-meta 保持を含む） |
| 2 | `--wait` タイムアウト。dispatch 自体は受理済みで `sent` のまま |
| 3 | `send`／`--steer`／`doctor` 経路の設定エラー（未知のプロジェクト、セッション未登録・不存在、registry cwd 不一致、`expected_model` 不一致、未完了 `/goal`、doctor 到達不可）、send/steer での PI WEB による適用拒否（`refused`：未達が確定。再送前にセッションを復旧または置き換える）、または send／`--dry-run` での put-first 配置失敗・ターゲット競合（`/goal` は未送出。メッセージ読み取りには末尾・ページング上限が適用） |
| 4 | キュー投入（宛先 busy、`max_active` 到達、PI WEB 到達不可） |
| 5 | 送信結果不明。`unknown` として記録し、自動再送しない |
| 6 | パッケージ検証エラー（put-first のターゲット制約、ローカルファイルの UTF-8・秘密情報検査、重複ターゲット、曖昧な `--put-file` 指定、登録済み workspace 外のターゲットを含む）または `watch ack` の検証エラー（ack と `--dry-run`／`--on-terminal` の併用、id なし） |
| 7 | preflight 失敗（PI WEB 到達不可・予期しない取得エラー・不正なレスポンス）により `--steer` を未送出（steer はキューに入らない） |

## 設計

状態機械、報告契約、unknown を再送しない理由は
[docs/design.md](docs/design.md) を参照してください。

## 謝辞

Gang of Beads contributors の [PI WEB](https://github.com/Gang-of-Beads/pi-web)
（MIT）の上に成り立っています。本ツールは PI WEB のコードを含まず、自分で
運用するインスタンスへ HTTP で話しかけるだけです。Pi コーディング
エージェントプロジェクトにも感謝します。

## ライセンス

MIT。[LICENSE](LICENSE) を参照してください。
