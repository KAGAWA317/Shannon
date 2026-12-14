# I.review.modules-a — 进度

审校范围：01-architecture、03-gateway、04-orchestrator、05-workflows、06-activities 五个模块页
及其内容源（content/pages/*.json、targets.json、notes.json）。

规则：brief.md v2；只写本目录；不改源码/页面；不 Git 写；不启服务。

## 阶段

- [x] 建目录 + 本文件
- [x] 读 brief v2、content/README.md
- [x] 源码重建：gateway 五层中间件链（main.go 324-336）、各路由分层、cors 包 mux
- [ ] 源码重建：SubmitTask→ExecuteWorkflow / OrchestratorWorkflow 三种 simple 入口 / DAG 三路执行器 / ExecuteSimpleTask→executeAgentCore
- [ ] 审 01-architecture
- [ ] 审 03-gateway
- [ ] 审 04-orchestrator
- [ ] 审 05-workflows
- [ ] 审 06-activities
- [ ] REPORT.md

## 说明
每审完一页立即向 issues.jsonl 追加问题行（无问题写 info 行）。
问题格式：问题ID｜严重性｜页面/步骤｜现象｜反证｜应修｜复验
