/*
[CH15][导读] 整个文件两个函数，专门服务收尾：拼一份给 Lead 看的摘要，判断 Lead 的回复能不能直接当最终答案。
 1. 角色：把散在结果表与磁盘里的成果，压成一段能塞进一次决策的文本；它决定了收尾阶段 Lead 看得见什么。
 2. 必看：摘要的两级分流（本轮文件给内容、旧文件给路径），以及回复合法性的判定条件。
 3. 可跳过：字符串拼接与截断的细节，没有分支逻辑。
 4. 上下游：上游 SwarmWorkflow 的收尾阶段 → 本文件 → 下游收尾决策事件的输入。
*/
package workflows

import (
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/Kocoro-lab/Shannon/go/orchestrator/internal/activities"
)

// buildClosingSummary creates a concise summary for the Lead's closing_checkpoint event.
// Includes agent results and workspace file list.
// currentRunFiles identifies files written by THIS swarm run's agents — their content is prioritized.
// Files from previous runs (multi-turn session) are listed as paths only to avoid crowding out current content.
// currentRunFiles 标识本轮 swarm 的 agent 写出的文件，其内容优先展示；
// 以往轮次（多轮 session）的文件只列路径，避免挤掉本轮内容。
/*
[CH15][★核心] 摘要由两块拼成：agent 名单（编号、角色、成败、截断后的自述）与文件清单（路径、字符数、视来源决定是否附内容）。
 1. 文件按来源分流是关键：本轮写出的给内容，以往轮次留下的只给路径——多轮会话里这决定了 Lead 看到的是这一轮的成果，还是一堆旧文件名。
 2. 排序用的是按键排序后遍历，而不是直接遍历映射表；否则同一份数据每次拼出来的顺序都不同，收尾决策会在两次重放里看到不同材料。
 3. 这份文本只活在事件里，不落库；重启后由结果表与文件系统重新拼一次，所以每段内容的截断长度是唯一的信息丢失点。
 4. 收益是把要读多少的控制权交给调用方：摘要不读全量文件，Lead 想深看就自己发读文件动作，零模型成本。
*/
func buildClosingSummary(results map[string]AgentLoopResult, files []activities.WorkspaceMaterial, currentRunFiles map[string]bool) string {
	var parts []string

	// Agent summary
	// agent 总结
	ids := slices.Sorted(maps.Keys(results))

	parts = append(parts, fmt.Sprintf("%d agents completed.", len(results)))
	for _, id := range ids {
		r := results[id]
		status := "success"
		if !r.Success {
			status = "failed"
		}
		summary := r.Response
		if len(summary) > 200 {
			summary = summary[:200] + "..."
		}
		parts = append(parts, fmt.Sprintf("- %s [%s, %s]: %s", r.AgentID, r.Role, status, summary))
	}

	// Workspace files — prioritize current run's files with full content
	// workspace 文件——优先本次 run 的文件，并给出完整内容
	if len(files) > 0 {
		var currentFiles, olderFiles []activities.WorkspaceMaterial
		for _, f := range files {
			if currentRunFiles[f.Path] {
				currentFiles = append(currentFiles, f)
			} else {
				olderFiles = append(olderFiles, f)
			}
		}

		fileLines := []string{fmt.Sprintf("Workspace files (%d total, %d from this run):", len(files), len(currentFiles))}

		// Current run files: include full content (up to 4000 chars each)
		// 本次 run 的文件：包含完整内容（每个最多 4000 字符）
		for _, f := range currentFiles {
			content := f.Content
			if len(content) > 4000 {
				content = content[:4000] + "\n... (truncated)"
			}
			fileLines = append(fileLines, fmt.Sprintf("--- %s (%d chars) ---\n%s", f.Path, len(f.Content), content))
		}

		// Older files from previous runs: path only (Lead can file_read if needed)
		// 之前 run 的旧文件：仅给出路径（需要时 Lead 可 file_read）
		if len(olderFiles) > 0 {
			fileLines = append(fileLines, fmt.Sprintf("\nFiles from previous runs (%d, use file_read to access):", len(olderFiles)))
			for _, f := range olderFiles {
				fileLines = append(fileLines, fmt.Sprintf("- %s (%d chars)", f.Path, len(f.Content)))
			}
		}

		parts = append(parts, strings.Join(fileLines, "\n"))
	} else {
		parts = append(parts, "No workspace files produced.")
	}

	return strings.Join(parts, "\n")
}

// isLeadReplyValid checks if a Lead reply meets minimum quality bar.
// Only rejects truly empty or trivial replies — agents already did the heavy lifting.
// isLeadReplyValid 检查 Lead 回复是否达到最低质量要求。
// 只拒绝真正为空或无实质内容的回复——agent 已经完成了主要工作。
func isLeadReplyValid(reply string, _ []activities.WorkspaceMaterial) bool {
	return len(strings.TrimSpace(reply)) >= 50
}
