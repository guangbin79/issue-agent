# 面板留言大白话化契约（ag-c683cd）

## 是什么
issue 面板所有给人看的 bot 评论 = 一句话结论（emoji 开头）＋「下一步：」行（求助/阻塞类必带）＋技术细节收进 `<details>` 折叠块。黑话替换表：nudge→催、判僵→没动静、板面活动→动静、名额→处理名额、欠账/补推→按事实直说、评审→检查、worker→执行 AI。生效文件：agora_monitor.py / orchestrator.py / approval.py 的全部 `_post_note`/`_comment`/`_comment_once` 面板串。

## 契约要点（改文案前必读，机器依赖面一字不许动）
- **协议面零改动**：api.py `build_note_body`/`note_marker`/`build_claim_body` 不碰；fsm/runner/gitop/state/daemon 不碰。
- **锚词**（验收 grep 判定）：agora_monitor.py 含「卡住了」「没动静」「已按你面板上的」「不用你再操作」「下一步：」；orchestrator.py 含「下一步：」。
- **指令词保持原词**：「重试」「重发汇报」「暂停」「恢复」「批准」——fsm 整行匹配依赖；bot 评论经 marker 过滤＋全行匹配双闸，文案含命令词不会自触发。
- **卡死卡裁定id**（8 位小写 hex）必须在评论体可被「批准 <id>」引用；卡内行首协议行只许模板自带（worker 文本换行中性化 `" ⏎ "` 保证）。
- **worker 报告逐字保留**（`_report_comment` details 内，含末行「坑位：」行）——Router 下轮上下文依赖；报告内伪 `</details>` 提前闭合折叠块是本次包裹新引入的展示面（规格明确接受，执行面零影响）。
- **测试锚藏 details**：REDISPATCH_NOTE 的「重派／新 worker／post(kind=note)」（F160 契约句）是 test_orch 断言锚——收进折叠块既人话又保锚，勿删。

## 坑（评审环判例）
- **不可信文本进评论唯一通道 = `_comment_safe_body`**：在 raw body 之后追加 bot 固定行（如「下一步：」）前必须先中性化——否则 worker 自带同形行即可仿冒 bot 指令（C 册 warning 判例，answer 镜像踩过已修）。
- **同义改写要全量扫测试锚**：旧文案特征词（已交付/需人工处理/欠账巡检…）大量以 substring 躺在 5 个测试文件里，改文案先 `grep -rn <旧词> tests/` 逐处按新定稿同步，勿只改报红的第一处。

代码指纹: _report_comment, _stuck_card, _stall_ladder, announce_cancelled, UNPAUSE_NOTE, REDISPATCH_NOTE, REVIEW_FAILED_NOTE, REPOST_NOT_FOUND_NOTE, _close_push_note, _REVERIFY_EXHAUSTED_TEXT, CommentApproval._done, _comment_safe_body, agora_monitor.py, orchestrator.py, approval.py
