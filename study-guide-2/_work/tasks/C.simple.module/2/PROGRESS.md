started
read: internal/activities/simple_task.go (128/128 lines) -> findings E-C.simple.001..008
read: internal/workflows/simple_workflow.go (1-816) -> findings 009..019
read: internal/registry/registry.go (40-160, 313-345) -> findings 020..021
read: internal/activities/agent.go (800-1180, 1250-1360, 1570-2200, 2200-2600) -> findings 022..031, 035..036
read: orchestrator_router.go (1340-1410), server/service.go (945-970), helpers.go convertHistoryForAgent
read: temporal sdk v1.31.0 internal_worker.go getFunctionName/RegisterActivity, workflow.go ExecuteActivity
wrote: findings.jsonl (36 rows, all snippets verified unique)
wrote: anchors.json (17 entries, all snippets verified unique, valid JSON)
wrote: mechanism.md
wrote: SUMMARY.md
done
