// goast: 把 Go 源文件的 AST 结构导出成 JSON，供 guide.py 做锚点定位。
//
// 设计原则：
//  1. 只用标准库（go/parser、go/ast、go/token），不联网、不依赖第三方模块。
//  2. 本程序只做「结构提取」，不做片段匹配。匹配、kind 判定、歧义判定全部放在
//     Python 侧，保证 Go/Python/Rust 三种语言走同一套匹配规则。
//  3. 位置一律用「行 + 列（字节，1 基）」输出，Python 侧再换算成字符偏移，
//     避免 UTF-8 中文注释导致字节偏移与字符偏移错位。
//  4. 语句枚举用 ast.Inspect 遍历函数体，天然覆盖 if/for/switch/select/case
//     以及闭包（FuncLit）内部的语句；同一节点只出现一次。
package main

import (
	"crypto/sha256"
	"encoding/json"
	"flag"
	"fmt"
	"go/ast"
	"go/parser"
	"go/scanner"
	"go/token"
	"os"
	"strings"
)

// WaitTok 是一条「阻塞等待」token（.Get/.Recv/.Wait/<-ch）的位置。
// 讲解「在等谁」时要跳到这一行，而不是整个调用表达式的首行。
type WaitTok struct {
	Name string `json:"name"`
	Line int    `json:"line"`
	Col  int    `json:"col"`
}

// Stmt 是一条语句的结构描述。
type Stmt struct {
	Kind string    `json:"kind"` // declaration/call/condition/assign/return/expr/jump/block
	Node string    `json:"node"` // AST 节点类型名，便于诊断
	SL   int       `json:"sl"`
	SC   int       `json:"sc"`
	EL   int       `json:"el"`
	EC   int       `json:"ec"`
	Wait []WaitTok `json:"wait,omitempty"`
}

// Func 是一个函数/方法声明。
type Func struct {
	Name     string `json:"name"`
	Receiver string `json:"receiver"` // 方法接收者类型名（去掉指针与类型参数），普通函数为空
	Line     int    `json:"line"`
	EndLine  int    `json:"end_line"`
	SL       int    `json:"sl"`
	SC       int    `json:"sc"`
	EL       int    `json:"el"`
	EC       int    `json:"ec"`
	Stmts    []Stmt `json:"stmts"`
}

// Decl 是文件级声明（type/var/const/import）。
// 同一段声明会导出两条记录：整块（role=decl，范围含 `type`/`var` 关键字）与
// 单个 spec（role=spec，范围只含名字）。这样 `type Foo struct {` 与 `Foo struct {`
// 都能命中，且多行 const 块里每个常量各自有准确行号。
type Decl struct {
	Name     string `json:"name"`
	DeclType string `json:"decl_type"` // func/type/var/const/import
	Role     string `json:"role"`      // decl / spec
	Line     int    `json:"line"`
	EndLine  int    `json:"end_line"`
	SL       int    `json:"sl"`
	SC       int    `json:"sc"`
	EL       int    `json:"el"`
	EC       int    `json:"ec"`
}

// Comment 是一段注释的范围（含行注释与块注释），用于拒绝「只存在于注释里」的片段。
type Comment struct {
	SL int `json:"sl"`
	SC int `json:"sc"`
	EL int `json:"el"`
	EC int `json:"ec"`
}

// StrLit 是字符串/字符字面量的范围，用于拒绝「只存在于字符串里」的片段。
type StrLit struct {
	SL int `json:"sl"`
	SC int `json:"sc"`
	EL int `json:"el"`
	EC int `json:"ec"`
}

type Out struct {
	SyntaxSHA256 string `json:"syntax_sha256"`
	OK       bool      `json:"ok"`
	Path     string    `json:"path"`
	Package  string    `json:"package"`
	Error    string    `json:"error,omitempty"`
	Comments []Comment `json:"comments"`
	Strings  []StrLit  `json:"strings"`
	Decls    []Decl    `json:"decls"`
	Funcs    []Func    `json:"funcs"`
}

func main() {
	var (
		path  = flag.String("path", "", "Go 源文件路径（相对仓库根或绝对路径）")
		jsonO = flag.Bool("json", true, "输出 JSON（保留开关，便于将来扩展）")
	)
	flag.Parse()
	_ = jsonO
	out := Out{Comments: []Comment{}, Strings: []StrLit{}, Decls: []Decl{}, Funcs: []Func{}}
	if *path == "" {
		out.Error = "missing --path"
		emit(out)
		os.Exit(2)
	}
	src, err := os.ReadFile(*path)
	if err != nil {
		out.Error = "read: " + err.Error()
		emit(out)
		os.Exit(2)
	}
	fset := token.NewFileSet()
	// ParseComments 让我们拿到注释区间；不做类型检查，因此不需要 go/types。
	f, err := parser.ParseFile(fset, *path, src, parser.ParseComments)
	if err != nil {
		out.Error = "parse: " + err.Error()
		emit(out)
		os.Exit(3)
	}
	out.OK = true
	out.Path = *path
	out.Package = f.Name.Name
	out.SyntaxSHA256 = signature(f, src)

	// 位置换算：一律用未经 //line 指令调整的物理位置。
	pos := func(p token.Pos) (int, int) {
		q := fset.PositionFor(p, false)
		return q.Line, q.Column
	}

	for _, cg := range f.Comments {
		for _, c := range cg.List {
			sl, sc := pos(c.Pos())
			el, ec := pos(c.End())
			out.Comments = append(out.Comments, Comment{SL: sl, SC: sc, EL: el, EC: ec})
		}
	}

	// 字符串/字符字面量：片段只出现在字符串里时必须拒绝（否则 raw string 里的
	// 假语句会被当成真语句）。
	ast.Inspect(f, func(n ast.Node) bool {
		lit, ok := n.(*ast.BasicLit)
		if !ok {
			return true
		}
		if lit.Kind == token.STRING || lit.Kind == token.CHAR {
			sl, sc := pos(lit.Pos())
			el, ec := pos(lit.End())
			out.Strings = append(out.Strings, StrLit{SL: sl, SC: sc, EL: el, EC: ec})
		}
		return true
	})

	for _, d := range f.Decls {
		switch v := d.(type) {
		case *ast.FuncDecl:
			fn := Func{Name: v.Name.Name, Receiver: receiverName(v)}
			fn.Line, _ = pos(v.Pos())
			fn.EndLine, _ = pos(v.End())
			if v.Body != nil {
				fn.SL, fn.SC = pos(v.Body.Lbrace)
				fn.EL, fn.EC = pos(v.Body.Rbrace)
				fn.Stmts = collectStmts(v.Body, pos)
			} else {
				fn.Stmts = []Stmt{}
			}
			out.Funcs = append(out.Funcs, fn)
		case *ast.GenDecl:
			dt := declTokenName(v.Tok)
			bsl, bsc := pos(v.Pos())
			bel, bec := pos(v.End())
			// 整块：范围含 `type`/`var`/`const`/`import` 关键字
			out.Decls = append(out.Decls, Decl{
				Name: "", DeclType: dt, Role: "decl",
				Line: bsl, EndLine: bel, SL: bsl, SC: bsc, EL: bel, EC: bec,
			})
			for _, sp := range v.Specs {
				l, c := pos(sp.Pos())
				e, ec2 := pos(sp.End())
				out.Decls = append(out.Decls, Decl{
					Name: specName(sp), DeclType: dt, Role: "spec",
					Line: l, EndLine: e, SL: l, SC: c, EL: e, EC: ec2,
				})
			}
		}
	}
	emit(out)
}

// signature 给「代码本身」做指纹：token 流、文档组与指令。
// 目的不是编译，而是让自动批注证明自己没有改动语法、字面量、构建标签或文档归属。
func signature(file *ast.File, src []byte) string {
	h := sha256.New()
	fs := token.NewFileSet()
	f := fs.AddFile("source.go", -1, len(src))
	var scan scanner.Scanner
	scan.Init(f, src, nil, scanner.ScanComments)
	for {
		_, tok, lit := scan.Scan()
		if tok == token.EOF {
			break
		}
		if tok == token.COMMENT {
			for _, prefix := range []string{"//go:", "//line ", "/*line ", "// +build", "//export "} {
				if strings.HasPrefix(lit, prefix) {
					fmt.Fprintf(h, "D%q;", lit)
				}
			}
			continue
		}
		fmt.Fprintf(h, "%d:%q;", tok, lit)
	}
	return fmt.Sprintf("%x", h.Sum(nil))
}

func emit(v Out) {
	enc := json.NewEncoder(os.Stdout)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		fmt.Fprintln(os.Stderr, "encode:", err)
		os.Exit(4)
	}
}

func declTokenName(t token.Token) string {
	switch t {
	case token.TYPE:
		return "type"
	case token.VAR:
		return "var"
	case token.CONST:
		return "const"
	case token.IMPORT:
		return "import"
	case token.FUNC:
		return "func"
	}
	return t.String()
}

func specName(sp ast.Spec) string {
	switch v := sp.(type) {
	case *ast.TypeSpec:
		return v.Name.Name
	case *ast.ValueSpec:
		if len(v.Names) > 0 {
			return v.Names[0].Name
		}
	}
	return ""
}

// receiverName 取方法接收者的类型名：*Server -> Server，Server[T] -> Server。
func receiverName(fd *ast.FuncDecl) string {
	if fd.Recv == nil || len(fd.Recv.List) == 0 {
		return ""
	}
	t := fd.Recv.List[0].Type
	for {
		switch v := t.(type) {
		case *ast.StarExpr:
			t = v.X
		case *ast.IndexExpr:
			t = v.X
		case *ast.IndexListExpr:
			t = v.X
		case *ast.ParenExpr:
			t = v.X
		case *ast.Ident:
			return v.Name
		default:
			return ""
		}
	}
}

// collectStmts 遍历函数体，导出每一条语句。
// ast.Inspect 会按源码顺序访问所有子节点，因此 if 的 init、case 子句、
// 闭包体内的语句都会被各自导出一次，且不会重复。
func collectStmts(body *ast.BlockStmt, pos func(token.Pos) (int, int)) []Stmt {
	res := []Stmt{}
	ast.Inspect(body, func(n ast.Node) bool {
		s, ok := n.(ast.Stmt)
		if !ok {
			return true
		}
		if _, isBlock := s.(*ast.BlockStmt); isBlock {
			return true // 纯块容器不单独成候选，内部语句会自己出现
		}
		sl, sc := pos(s.Pos())
		el, ec := pos(s.End())
		st := Stmt{Kind: classify(s), Node: nodeName(s), SL: sl, SC: sc, EL: el, EC: ec}
		st.Wait = findWait(s, pos)
		res = append(res, st)
		return true
	})
	return res
}

// classify 把 Go 语句映射到六种可定位类型之一。
// 额外出现的 expr/jump/block 只是内部标签，任何 target 都无法命中，会得到 KIND_MISMATCH。
func classify(s ast.Stmt) string {
	switch v := s.(type) {
	case *ast.DeclStmt:
		return "declaration"
	case *ast.AssignStmt:
		return "assign"
	case *ast.IncDecStmt:
		return "assign"
	case *ast.SendStmt:
		return "assign" // ch <- v 是一次写入，归到 assign
	case *ast.ReturnStmt:
		return "return"
	case *ast.IfStmt, *ast.ForStmt, *ast.RangeStmt, *ast.SwitchStmt,
		*ast.TypeSwitchStmt, *ast.SelectStmt, *ast.CaseClause, *ast.CommClause:
		return "condition"
	case *ast.ExprStmt:
		if _, isCall := v.X.(*ast.CallExpr); isCall {
			return "call"
		}
		return "expr"
	case *ast.GoStmt, *ast.DeferStmt:
		return "call"
	case *ast.BranchStmt:
		return "jump" // break/continue/goto/fallthrough 不在六种类型内
	case *ast.LabeledStmt:
		return "block"
	}
	return "stmt"
}

func nodeName(s ast.Stmt) string {
	switch s.(type) {
	case *ast.DeclStmt:
		return "DeclStmt"
	case *ast.AssignStmt:
		return "AssignStmt"
	case *ast.IncDecStmt:
		return "IncDecStmt"
	case *ast.SendStmt:
		return "SendStmt"
	case *ast.ReturnStmt:
		return "ReturnStmt"
	case *ast.IfStmt:
		return "IfStmt"
	case *ast.ForStmt:
		return "ForStmt"
	case *ast.RangeStmt:
		return "RangeStmt"
	case *ast.SwitchStmt:
		return "SwitchStmt"
	case *ast.TypeSwitchStmt:
		return "TypeSwitchStmt"
	case *ast.SelectStmt:
		return "SelectStmt"
	case *ast.CaseClause:
		return "CaseClause"
	case *ast.CommClause:
		return "CommClause"
	case *ast.ExprStmt:
		return "ExprStmt"
	case *ast.GoStmt:
		return "GoStmt"
	case *ast.DeferStmt:
		return "DeferStmt"
	case *ast.BranchStmt:
		return "BranchStmt"
	case *ast.LabeledStmt:
		return "LabeledStmt"
	}
	return "Stmt"
}

// findWait 找出一条语句里的阻塞等待 token。
// .Get / .Recv / .Wait 是 Temporal Future、channel、sync.WaitGroup 的等待点；
// <-ch 是 channel 接收。讲解「这一行在等谁」时跳到这里。
func findWait(s ast.Stmt, pos func(token.Pos) (int, int)) []WaitTok {
	var res []WaitTok
	ast.Inspect(s, func(n ast.Node) bool {
		switch v := n.(type) {
		case *ast.SelectorExpr:
			switch v.Sel.Name {
			case "Get", "Recv", "Wait":
				l, c := pos(v.Sel.Pos())
				res = append(res, WaitTok{Name: v.Sel.Name, Line: l, Col: c})
			}
		case *ast.UnaryExpr:
			if v.Op == token.ARROW {
				l, c := pos(v.OpPos)
				res = append(res, WaitTok{Name: "<-", Line: l, Col: c})
			}
		}
		return true
	})
	return res
}
