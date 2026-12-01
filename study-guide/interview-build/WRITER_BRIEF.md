# WRITER_BRIEF — Wave 2 域写手专用

先读 `BRIEF_COMMON.md`（红线、禁用黑话、事实来源全在里面）。本文件只讲**怎么把 JSON 写成 HTML 片段**。

## 1. 你写哪个文件
`/Users/kristifler/IdeaProjects/Shannon/study-guide/interview-build/fragments/domain_<X>.html`
（一个文件，只写片段，不写 `<html>` / `<head>` / `<body>` / `<style>` / `<script>` / `<img>`）

## 2. 每个条目 = 一张卡，骨架照抄（只替换内容）

```html
<article class="iv-card" id="a1">
<h3><span class="iv-idx">A1</span>不要把工具返回的结果拼成普通文本，塞进 user 消息里喂回给模型<span class="iv-badge hot">面试必考</span></h3>

<div class="iv-step"><h4><span class="iv-num">①</span>Shannon 实际是怎么做的（以及当年为什么要这么妥协）</h4>
<p>……白话正文……</p>
<a class="zed-link" href="zed://file/Users/kristifler/IdeaProjects/Shannon/go/orchestrator/internal/workflows/patterns/react.go:612">在 Zed 核对 · react.go:612</a>
<span class="copy-path">go/orchestrator/internal/workflows/patterns/react.go:612</span>
<a class="zed-link" href="zed://file/Users/kristifler/IdeaProjects/Shannon/...:123">在 Zed 核对 · xxx.go:123</a>
<span class="copy-path">...:123</span>
</div>

<div class="iv-step"><h4><span class="iv-num">②</span>为什么照抄这个在面试里会扣分</h4>
<div class="iv-risk">……线上会出什么事的白话……</div>
<div class="iv-probe"><b>面试官大概率会反问：</b><ol><li>……</li><li>……</li></ol></div>
</div>

<div class="iv-step"><h4><span class="iv-num">③</span>正规生产实现应该怎么做</h4>
<div class="tw"><table>
<tr><th>对比维度</th><th>Shannon 的做法</th><th>业界正规做法</th></tr>
<tr><td>……</td><td>……</td><td>……</td></tr>
</table></div>
<details class="code-box"><summary>Go 骨架 · 一句话说明这份代码做什么</summary><pre><code class="lang-go">package main

func main() {
}
</code></pre></details>
</div>

<div class="iv-step"><h4><span class="iv-num">④</span>面试加分话术（怎么把坑聊成亮点）</h4>
<ul class="iv-tp">
<li>……第一句……</li>
<li>……第二句……</li>
<li>……第三句……</li>
<li>……第四句……</li>
</ul>
</div>
</article>
```

## 3. 机械规则（脚本会硬检，错一个字就报错）
1. **卡片 id 必须小写**：`a1`、`a2`、`c3`。
2. **badge**：`面试必考` → `class="iv-badge hot"`；`高频追问` → `class="iv-badge freq"`。只能这两种。
3. **zed 链接格式逐字固定**：
   `<a class="zed-link" href="zed://file/Users/kristifler/IdeaProjects/Shannon/<相对路径>:<行号>">在 Zed 核对 · <文件名>:<行号></a>`
   紧跟一行 `<span class="copy-path"><相对路径>:<行号></span>`。
   `<相对路径>` 不含开头的 `/`，`<行号>` 就是 findings 里的 `line`，**不许改**。
   每张卡 2 个链接即可（最多 3 个），必须来自该条目 `anchors` 里已核对过的位置。
4. **表格必须包在 `<div class="tw">` 里**，否则报错。
5. **代码块只能写成** `<details class="code-box"><summary>…</summary><pre><code class="lang-go">…</code></pre></details>`。
   - `<pre>` 上不能有任何属性；`<code>` 上只能有 `class="lang-go"` 或 `class="lang-json"`。
   - 代码内容必须做 HTML 转义：`&` → `&amp;`、`<` → `&lt;`、`>` → `&gt;`、`"` → `&quot;`。
   - **不要自己写 `<span class="tok-*">`**，高亮由构建脚本生成。
   - 不要写 Python 代码块（会直接报错）。
6. **Go 代码必须是能编译的真代码**：只用标准库；如果写了 `package main` 就必须有 `func main()`，否则脚本会用 `go build` 检查并失败。更省事的做法：写 `func xxx(...)` 这种函数级片段，脚本会自动包一层 `package p`。
7. **禁止**：`<script>`、`<img>`、任何 `http://` 或 `https://` 链接、`style="width:NNNpx"`（>360 的固定宽度）、裸 `<pre>`。
8. **篇幅**：每个条目正文（不含代码）600-1100 汉字。四条卡合计约 3000-4500 汉字。
9. **禁用黑话**：见 BRIEF_COMMON 第 1.4 节，出现即返工。写完之后自己把那段词表 grep 一遍。

## 4. 内容要求（比格式更重要）
- ① 段必须点名真实函数名/字段名，把流程按时间顺序讲一遍：谁调谁、存到哪、失败会怎样。让读者闭眼能画出时序。
- ② 段必须写出**用户能感知的现象**（不是「数据不一致」，而是「用户刷新页面看到任务一直在转圈，其实早跑完了」）。
- ③ 段的表格每一行都要有信息量，不要写「较好 / 较差」这种废话。Go 骨架要真的能跑，且体现业界做法（原生 tool_calls、幂等键、结构化错误码、prefix cache 稳定前缀等）。
- ④ 段话术口语化：先承认当初的合理动机，再点出根因，最后给出自己的改造方案。**不要出现「综上所述」「首先其次最后」这种作文腔**。
- 全篇不要出现「本章」「本节」「读者」这类教材腔，直接讲事。

## 5. 完成后
最终回复只报：文件名、条目数、每个条目的 id + 标题、代码块数量、总汉字数估计。不要贴正文。
