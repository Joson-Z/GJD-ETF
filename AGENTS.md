# 观潮开发约定

默认按 Low 推进。收到观潮开发、研究、审计或任务拆解请求时，按 [.agents/skills/guanchao-routing/SKILL.md](.agents/skills/guanchao-routing/SKILL.md) 判断是否需要分档提醒。日常任务直接完成，只有更高档位能解决具体风险时才主动提醒。尊重用户指定的档位和范围。详见 [开发分档指南](ai-plan/观潮开发分档指南.md)。

新会话开发、重构或审计前先读 [项目索引](PROJECT_INDEX.md) 和 [文档索引](ai-plan/INDEX.md)，优先复用已有入口。
增删或改名模块、变更核心表或线上路由、完成影响运行方式的发布时，同步更新相关索引，日常小修无需改索引。
动态状态写入会话交接或专项验收记录。提交索引前运行 `python tests/test_project_index.py --check-git` 核对引用是否已纳入 Git。
