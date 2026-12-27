# 分析: sentinel-mesh

- 更新日: 2026-12-27
- 対象: `4dce45c`
- 結論: 良い点は、Go・Rust・Web・結合のテストを CI で回すこと。弱点は、master の CI が失敗したままで、文書の一部が古いこと。

このファイルは、改修の前に読む指針と問題点の一覧です。数字の推移は [metrics.csv](metrics.csv)、リポの概要は [README](../README.md) にあります。コード・テスト・実機は動かしていません。書いてあるのは、リポの中身と GitHub の記録から言えることだけです。

## 指針

- 変更の確認は `CLAUDE.md` のコマンド(`.github/workflows/ci.yml` と同じ)で行う。`go-collector/internal/pb/` は手で直さず、`proto/sentinel.proto` から作る。
- `rust-agent/agent-ebpf/` を直すときは、CI の成功だけで動くと判断しない。このクレートは workspace の外で、CI ではビルドされない(`ci.yml` の注)。nightly と bpf-linker でのビルドと、権限のある実機でのロード確認が別に要る。確認していなければ、そう書く。
- `rust-agent/agent/src/grpc.rs`(1538 行)と `go-collector/internal/receiver/grpc.go`(1403 行)は大きい。直すときは対象の処理に絞り、無関係な整理を同じ PR に混ぜない。

## 観点別の評価

| 観点 | 評価 | 根拠 |
|---|---|---|
| テストと CI | 良い | `ci.yml` は Go のテスト(カバレッジ下限 52%)、Rust の check・test(下限 50%)、ebpf feature の clippy、結合テスト、`scripts/tests/` の 7 本、Web、`go mod tidy` の差分確認を回す |
| 運用と監視 | 注意 | 対象 `4dce45c` の master への push の CI(run 51967262561、2026-12-26)は、結合テストのジョブが `protoc` の取得で 403 になり失敗した。ほかのジョブは成功(R1) |
| 文書の正しさ | 注意 | README と `docs/spec.md` は、IPv6 の TCP イベントを実機で未確認としている。#429 には 2026-11-24 に確認した記録がある(R2) |

補足: 2026-12-27 時点の open の Issue は 10 件。2026-11-26 の後のコミットは、12-26 と 12-27 の CI の 2 件。open の PR は未確認。

## 改善点

### R1 CI が `protoc` の取得失敗で落ちないようにする

- 優先: 中
- 観点: 運用と監視
- 状態: 未着手
- 根拠: run 51967262561 の失敗は `arduino/setup-protoc` のステップで、ログは `Failed to download version v23.4` と 403。同じ run の Rust のジョブにある同じステップは成功したので、一時的な失敗とみられる(原因は未確認)。`ci.yml` はこのステップを 2 か所で使う。この run は 1 回目のままで、再実行されていない
- 直し方: まず失敗したジョブを再実行する。再発を防ぐには、`rust-agent/agent/build.rs` で `protoc-bin-vendored` などの crate が持つ `protoc` を使い、`ci.yml` の `setup-protoc` を 2 か所とも外す。crate を足さない方針なら、取得の再試行だけにする
- 完了条件: master の最新の CI が成功している。`grep setup-protoc .github/workflows/ci.yml` が何も出さない(crate に替えた場合)
- Issue: なし(open の 10 件の題名で確認)

### R2 IPv6 の実機確認の結果を文書に反映し、#429 を閉じる

- 優先: 中
- 観点: 文書の正しさ
- 状態: 未着手
- 根拠: #429 のコメントに、2026-11-24 に IPv4・IPv6・v4-mapped の 3 通りをループバックで確認した記録がある。README の Event Types の表、`docs/spec.md` の 53 行目と 59 行目、`CHANGELOG.md` の Unreleased の #429 の項は未確認のまま。コメントが前提に挙げた #569 の修正は、`rust-agent/agent-ebpf/Cargo.toml` に入っている
- 直し方: 3 ファイルの「未確認」を、確認した日と範囲(ループバック、1 台、release ビルドのオブジェクト)に書き換える。debug ビルドのオブジェクトでの再確認はしていないので、そこは広げて書かない
- 完了条件: README・`docs/spec.md`・`CHANGELOG.md` に、IPv6 の TCP を実機で未確認とする記述が無い。#429 が閉じている
- Issue: #429

### R3 v0.1.0 の後の変更を次の版にする

- 優先: 低
- 観点: 文書の正しさ
- 状態: 未着手
- 根拠: タグは `v0.1.0`(2026-08-17)だけで、そこから `4dce45c` まで 283 コミット。`CHANGELOG.md` の Unreleased は 8 行目から 300 行目まで続く。README は `Release type: service` で、認証の既定を変える破壊的変更(#222、#254)を載せている
- 直し方: 版を出すかを持ち主が決める。出すなら、`CHANGELOG.md` の Unreleased を版の節に移し、移行の手順を先頭にまとめ、README の版の行を直してタグを打つ
- 完了条件: 新しいタグがあり、README の版と `CHANGELOG.md` の版の節が一致する
- Issue: なし(open の 10 件の題名で確認)
