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
		// [SG2:go6.agents.name-pool-fixed] 名称池是包级固定切片，取名字只吃 workflow 标识与下标两个输入，不读任何运行时状态；池子一改，所有历史 workflow 重放时算出的 agent 身份都跟着变。
		// 避开的是确定性校验失败：用随机数、时间戳或遍历 map 取键，本地跑一百次都对，重放一次就报错，而报错通常指向某个 activity 的调用顺序，根因其实是身份在两次执行间变了。
		// 池子只有 68 个名字且含非 ASCII（Ōme、Kōenji、Kichijōji），直接当事件 AgentID、邮箱收件人与日志字段用，改顺序或改名都属于破坏性变更。
		return ""
	}

	hash := fnv32a(workflowID)
	nameIndex := (int(hash) + index) % len(stationNames)
	return stationNames[nameIndex]
}

func fnv32a(s string) uint32 {
	// [SG2:go6.agents.name-pure-hash] 名字是纯函数算出来的：fnv32a(workflowID) 加下标再对名称池长度取模，同一 workflow 同一序号跨进程、跨重放永远同名，全程不读不写任何存储。
	// 它不只用于显示：同时是事件里的 AgentID、agent 间邮箱消息的收件人键与日志追踪字段；换成随机名或时间戳的后果不是重名，而是重放时算不出当初那个通道名。
	// 取模把 68 个名字摊到全部下标上：索引相差 68 的整数倍必然同名（常量 232 与 300 就是一对），文件头「预留区间避免冲突」只保证下标不撞，保证不了名字不撞。
	h := fnv.New32a()
	_, _ = h.Write([]byte(s))
	return h.Sum32()
}
