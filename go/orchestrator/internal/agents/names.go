/*
[CH15][导读] 一百多行的文件只做一件事：把一个 workflow 里的第 n 个 agent 映射成一个固定的名字。
 1. 角色：身份生成器。swarm、并行、顺序、混合、研究、监督者所有执行器都从这里取 agent 名，名字随后变成信号通道与信箱键的一部分。
 2. 必看：取名字那三行（哈希、加下标、取模），以及顶部那段号段注释——它解释了为什么不同执行器要用不同下标，避免同一个 workflow 里撞名。
 3. 可跳过：站名清单本身，除了固定不变这一点没有信息量。
 4. 上下游：上游是各个起 agent 的地方（swarm 里是 spawnAgent 闭包）→ 本文件 → 下游是 Temporal 信号通道名与 Redis 信箱键。
*/
package agents

import "hash/fnv"

// Reserved agent index ranges to avoid collision:
// 0-49:    Main subtask agents (parallel/sequential/hybrid execution)
// 100-149: Domain prefetch agents
// 200:     Final synthesis agent
// 201:     Intermediate synthesis agent
// 210:     Research refiner
// 211:     Coverage evaluator
// 212:     Subquery generator
// 213:     Fact extraction
// 214:     Entity localization
// 215:     Fallback search
// 220:     Ads keyword extraction
// 221-229: Ads LP analysis (221+i)
// 230:     Ads synthesis
// 231:     Ads Yahoo JP discover
// 232:     Ads Meta Ad Library discover
// 233:     Ads video analysis
// 240:     React synthesizer
// 250:     DAG synthesis
// 251:     Supervisor synthesis
// 252:     Streaming synthesis
// 260-269: Sagasu competitor snapshot agents (260+i)
// 270:     Sagasu research agent
// 271:     Sagasu synthesis agent
// 272:     Sagasu ads monitor agent
// 300+:    Swarm dynamically spawned agents (300+i)
// 保留的 agent 索引区间（用于避免冲突）：
// 0-49：主子 task agent（并行/顺序/混合执行）
// 100-149：领域预取 agent
// 200：最终汇总 agent；201：中间汇总 agent
// 210-215：研究精炼 / 覆盖评估 / 子查询生成 / 事实抽取 / 实体定位 / 兜底搜索
// 220-229：广告关键词抽取与落地页分析（221+i）
// 230-233：广告汇总 / Yahoo JP 发现 / Meta Ad Library 发现 / 视频分析
// 240-252：React 汇总 / DAG 汇总 / Supervisor 汇总 / streaming 汇总
// 260-269：Sagasu 竞品快照 agent（260+i）
// 270-272：Sagasu 研究 / 汇总 / 广告监控 agent
// 300+：swarm 动态派生的 agent（300+i）
const (
	IdxSynthesis             = 200
	IdxIntermediateSynthesis = 201
	IdxResearchRefiner       = 210
	IdxCoverageEvaluator     = 211
	IdxSubqueryGenerator     = 212
	IdxFactExtraction        = 213
	IdxEntityLocalization    = 214
	IdxFallbackSearch        = 215
	IdxAdsKeywordExtraction  = 220
	IdxAdsLPAnalysisBase     = 221 // Use 221+i for LP analysis 注：LP 分析用 221+i
	IdxAdsSynthesis          = 230
	IdxAdsYahooJPDiscover    = 231
	IdxAdsMetaDiscover       = 232
	IdxAdsVideoAnalysis      = 233
	IdxReactSynthesizer      = 240
	IdxDAGSynthesis          = 250
	IdxSupervisorSynthesis   = 251
	IdxStreamingSynthesis    = 252
	IdxDomainPrefetchBase    = 100 // Use 100+i for domain prefetch 注：domain prefetch 用 100+i
	IdxSwarmDynamicBase = 300 // Use 300+i for dynamically spawned swarm agents 注：动态 spawn 的 swarm agent 用 300+i
)

// stationNames is the pool of Japanese station-inspired agent names.
// The list is fixed to maintain determinism for workflow replays.
// stationNames 是受日本车站名启发的 agent 名称池。
// 列表固定不变，以保证 workflow 重放时的确定性。
/*
[CH15][!避坑] 多 agent 系统里最容易被忽略的是名字也要可重放：用随机数、用时间戳、用遍历映射表取键，本地跑一百次都对，重放一次就错。
 1. 这里把名称池写成包级固定切片，取名字只依赖 workflow 标识与下标两个输入，没有任何运行时状态。
 2. 避开的是确定性校验失败——那类报错通常指向某个 activity 的调用顺序，排查时容易往业务逻辑上找，其实根因是身份在两次执行间变了。
*/
var stationNames = []string{
	// Classics with proper romanization
	// 带规范罗马字的经典站名
	"Ōme", "Gora", "Maji", "Ebisu", "Ōsaki",
	"Otaru", "Namba", "Tenma", "Mejiro", "Kōenji",
	"Gotanda", "Ryōgoku", "Yūtenji", "Nippori", "Asagaya",
	"Mojikō", "Kottoi", "Taishō", "Yumoto", "Odawara",
	"Enoshima", "Ogikubo", "Ichigaya", "Komazawa", "Todoroki",
	// Quirky names
	// 古怪站名
	"Obama", "Usa", "Gero", "Ōboke", "Koboke",
	"Naruto", "Zushi", "Fussa", "Oppama", "Pippu",
	"Mashike", "Zōshiki",
	// Remote & scenic gems
	// 偏远风景站名
	"Nikkō", "Hakone", "Beppu", "Atami", "Wakkanai",
	"Koboro", "Shimonada", "Tadami", "Tsuwano", "Okutama",
	"Nagatoro", "Kazamatsuri", "Chōshi", "Kururi", "Biei",
	"Minobu", "Shimonita",
	// Saitama & West Tokyo deep cuts
	// 埼玉与西东京的冷门站名
	"Tama", "Musashi", "Urawa", "Kawagoe", "Hannō",
	"Chichibu", "Takao", "Mitaka", "Kichijōji",
	// Bonus obscure finds
	// 额外冷门发现
	"Karasuyama", "Ashikaga", "Sasago", "Shimokita", "Kuragano",
}

// GetAgentName returns a deterministic agent name for a given workflow and index.
// This is safe for Temporal workflow replays: the same workflowID and index
// will always produce the same name.
// GetAgentName 按 workflow 与索引返回确定性的 agent 名称。
// 这对 Temporal workflow 重放是安全的：相同的 workflowID 与索引总会得到相同的名称。
func GetAgentName(workflowID string, index int) string {
	if len(stationNames) == 0 {
		return ""
	}

	hash := fnv32a(workflowID)
	/*
		[CH15][★核心] 名字在这里不只是显示用：它同时是子 workflow 的信号通道后缀、Redis 信箱的键、以及日志里的追踪字段，所以它必须是纯函数算出来的。
		 1. 生成方式是 workflow 标识的哈希加下标再对名称池取模，同一 workflow 同一序号永远得到同一个名字，跨进程、跨重放一致；池子是写死的切片，不读任何外部数据。
		 2. 换成随机名或时间戳的后果不是重名，而是重放时算不出当初那个通道名——唤醒信号会打到不存在的 workflow 上，错误却指向 activity 序列。
		 3. 不读不写任何存储：重启后只要 workflow 标识不变，第 n 个 agent 的名字就能算回来。
	*/
	nameIndex := (int(hash) + index) % len(stationNames)
	return stationNames[nameIndex]
}

func fnv32a(s string) uint32 {
	h := fnv.New32a()
	_, _ = h.Write([]byte(s))
	return h.Sum32()
}
