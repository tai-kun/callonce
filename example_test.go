package callonce_test

import (
	"context"
	"fmt"

	"github.com/tai-kun/callonce"
)

func ExampleGroup_Do() {
	var g callonce.Group[string, string]
	ctx := context.Background()

	v1, err := g.Do(ctx, "config", func(context.Context) (string, error) {
		return "loaded", nil
	})
	if err != nil {
		fmt.Println("error:", err)
		return
	}

	v2, err := g.Do(ctx, "config", func(context.Context) (string, error) {
		return "reloaded", nil
	})
	if err != nil {
		fmt.Println("error:", err)
		return
	}

	fmt.Println(v1, v2, g.Has("config"))
	// Output:
	// loaded loaded true
}

func ExampleGroup_Forget() {
	var g callonce.Group[string, int]
	ctx := context.Background()

	v1, _ := g.Do(ctx, "counter", func(context.Context) (int, error) {
		return 1, nil
	})
	g.Forget("counter")
	v2, _ := g.Do(ctx, "counter", func(context.Context) (int, error) {
		return 2, nil
	})

	fmt.Println(v1, v2)
	// Output:
	// 1 2
}
