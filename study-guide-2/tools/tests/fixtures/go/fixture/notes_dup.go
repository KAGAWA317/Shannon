//go:build ignore

// 定位夹具（fixture），不是业务实现，也不参与编译。
// 用途：验证 check-note 会拒绝重复 ID（同一文件里出现两次）。
package fixture

// [SG2:fixture.dup] 夹具批注：第一次出现。
func First() {}

// [SG2:fixture.dup] 夹具批注：第二次出现，必须报 NOTE_DUPLICATE。
func Second() {}
