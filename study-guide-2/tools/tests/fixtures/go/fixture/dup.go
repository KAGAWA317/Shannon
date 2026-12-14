//go:build ignore

// 定位夹具（fixture），不是业务实现，也不参与编译。
//
// 用途：验证「同一片段在同一作用域里出现两次」必须报 AMBIGUOUS，
// 而不是悄悄选第一处。两句都是真实语句形状的重复。
package fixture

func Gamma(ctx context.Context, input Input) (Result, error) {
	if len(input.Tools) > 0 && len(input.Suggested) > 0 {
		return runForced(ctx, input)
	}
	if len(input.Tools) > 0 && len(input.Suggested) > 0 {
		return runCore(ctx, input)
	}
	return Result{}, nil
}
