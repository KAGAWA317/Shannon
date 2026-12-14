//go:build ignore

// 定位夹具（fixture），不是业务实现，也不参与编译。
//
// 用途：验证 guide.py 会拒绝「文件+行号对上但语句类型错」的情况。
// 下面每一句都摘自仓库真实代码的形状（const 块、方法、raw string、注释），
// 只保留定位需要的结构，没有可运行的业务逻辑。
package fixture

const (
	MaxRetries = 3
	TimeoutSec = 30
)

type Server struct{}

func (s *Server) Close() error {
	return nil
}

type Client struct{}

func (c *Client) Close() error {
	return nil
}

func Beta(ctx context.Context, input Input) (Result, error) {
	var agentResult Result
	_ = `if len(input.Tools) > 7 {`
	// if len(input.Tools) > 8 {
	if len(input.Tools) > 0 {
		return run(ctx, input)
	}
	return agentResult, nil
}

// Delta 用来验证「讲等待要跳到 .Get 那一行，不是多行调用首行」。
func Delta(ctx context.Context, input Input) (Result, error) {
	var out Result
	_ = workflow.ExecuteActivity(ctx, "Load",
		Input{ID: input.ID},
	).Get(ctx, &out)
	return out, nil
}
