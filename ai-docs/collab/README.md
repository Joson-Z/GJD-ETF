# 跨工具多模型文件协作区（`ai-docs/collab/`）

本目录参照 `D:\ThreeBoll\ai-docs\collab` 流程，用于 **Antigravity（Gemini）**、**Codex（GPT）** 与 **Claude** 之间通过约定文件交接任务、独立代码/量化评审与最终决议，避免跨窗口复制丢细节。

> **观潮项目安全与隐私红线**：`data/personal/` 下的个人持仓金额、现金流、密钥、口令及 QQ 接收人信息**严禁**写入 `ai-docs/collab/` 下的任何请求单、回执或决议文件。量化策略讨论一律使用标准化本金（如 `10,000` 元）与公开历史库样本。

## 目录约定

* `inbox-gpt/`：写给 Codex（GPT）的任务单或评审请求（`YYYYMMDD-任务名.md`）
* `inbox-gemini/`：写回给 Antigravity（Gemini）的交接单或执行回执
* `inbox-claude/`：整理给 Claude 独立评审/拍板的审批单与一页题面（`YYYYMMDD-议题.md`）
* `decisions/`：Claude 或三方会谈拍板后的正式评审结论与验收标准

## 常用触发口令（用户直接粘贴即可）

1. **请 Claude 独立审批 / 出具评审决议**：
   * 在 Claude 会话发送：
     `只读 ai-docs/collab/inbox-claude/<文件名>.md 及其中列出的代码文件，按要求完成独立只读审计（严禁改业务代码、严禁将 data/personal/ 私人金额写入公开文档），并将结论写入 ai-docs/collab/decisions/<文件名>.md。`
2. **切回当前实现方返修落地**：
   * 在 Antigravity / Codex 发送：
     `读 ai-docs/collab/decisions/<文件名>.md，按 Claude 审批结论逐项返修并跑全量回归测试。`
