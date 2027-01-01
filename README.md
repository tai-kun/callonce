# callonce

`callonce` は、同一キーに対する並行実行を重複排除しつつ成功結果をキャッシュする Go パッケージです。外部ランタイム依存ゼロで、ゼロ値からそのまま利用できます。

## インストール

```bash
go get github.com/tai-kun/callonce
```

## `singleflight` との違い

- **成功結果のキャッシュ**: 一度成功した結果は `CacheMap[K, V]` に保持され、以降の呼び出しは即座にキャッシュ値を返します（エラー・panic はキャッシュしません）。
- **待機者参照カウント型キャンセル**: 1 人の待機者の `ctx` がキャンセルされても、他の待機者が残っている限り実行は継続します。全待機者が離脱して `waiters == 0` になった瞬間にのみ共有 `fnCtx` をキャンセルし、現行世代を切り離します。
- **世代管理による stale 上書き防止**: `Forget` や全待機者離脱の後に旧世代が遅延完了しても、新世代のキャッシュや実行中エントリを上書き・削除しません。
- **再入検知**: `context.Context` を通じて同一 `Group`・同一キーへの再帰呼び出しを検知し、`ErrReentrantCall` を返します。
- **panic 安全性**: `fn` 内の panic は `recover` され、スタックトレース付きの `*PanicError`（`errors.Is(err, ErrPanicked)` 対応）として全待機者に通知されます。
- **ジェネリクスと差し替え可能なキャッシュ**: `Group[K comparable, V any]` と `WithCache` により、型安全な利用と任意の `CacheMap` 実装への差し替えが可能です。

## クイックスタート

```go
package main

import (
	"context"
	"fmt"
	"time"

	"github.com/tai-kun/callonce"
)

func main() {
	var g callonce.Group[string, string]

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	val, err := g.Do(ctx, "config", func(ctx context.Context) (string, error) {
		return "loaded-value", nil
	})
	if err != nil {
		panic(err)
	}
	fmt.Println(val)
}
```

## 開発コマンド

```bash
mise run check          # vet / lint / nilaway / declscope / vuln / test / website:check
mise run test           # go test -race ./...
mise run vet            # go vet ./...
mise run lint           # golangci-lint run
mise run nilaway        # nilaway ./...
mise run declscope      # declscope ./...
mise run vuln           # govulncheck ./...
mise run mutate         # gremlins unleash ./...
mise run website:check  # website の検証とビルド
```

## ライセンス

[MIT](./LICENSE)
