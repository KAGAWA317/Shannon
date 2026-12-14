//go:build ignore

// 定位夹具（fixture），不是业务实现，也不参与编译。
// 用途：验证 check-note 对「唯一 / 重复 / 缺失」三种情况的判定。
package fixture

// [SG2:fixture.alpha] 夹具批注：这一行是唯一锚点，用来验证 check-note 能定位首行全文。
func Alpha() {}

// [SG2:fixture.beta] 夹具批注：同一 ID 在另一个文件里再出现一次，构成重复。
func Beta() {}
