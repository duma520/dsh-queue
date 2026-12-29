/**
 * lib/recovery.js —— 任务中断分类与续跑内容构造（纯函数，便于测试）。
 *
 * 用途：
 *   - classifyTurnEnd(reason)：把 turn/end 的 reason 分成「可自动挂号续跑的中断」与「不算中断」，
 *     并识别「太长」类中断（上下文窗口溢出 / 输出达到 max-tokens）。
 *   - summarizeMessages(messages)：从会话消息里提炼「原任务」与「最后进展」，给新建的续跑会话做交接。
 *   - continuationPrompt(active)：新会话被叫号时，发过去的交接提示词。
 */

/** 归一化字符串（统一小写、去掉多余空白）。 */
export function normText(value) {
  return String(value ?? '').replace(/\s+/g, ' ').trim()
}

/**
 * 判断一个 LlmFailure 是否属于「上下文太长 / 超出上下文窗口」。
 * DSH 自己把 pi-ai / 各家 provider 的溢出报错统一映射为 code = 'CONTEXT_WINDOW_EXCEEDED'；
 * 这里同时兜底匹配若干常见文案，防止不同适配器写法不同。
 */
export function isContextOverflowFailure(error) {
  if (!error) return false
  const code = String(error.code ?? '').toUpperCase()
  if (code === 'CONTEXT_WINDOW_EXCEEDED' || code === 'CONTEXT_LENGTH_EXCEEDED') return true
  if (code.includes('OVERSIZE')) return true
  if (code.includes('CONTEXT') && (code.includes('EXCEED') || code.includes('LENGTH'))) return true
  const msg = String(error.message ?? '')
  // 2026-12-28 线上真实形态：DSH 把它包成 code=PI_AI_ERROR，message 是 `422: {json}`，
  // 里面才是 bili_gate_oversize_refusal_fallback（billion-context 本地拒绝：bili proxy 没起来、
  // 未压缩体 ~1.35M tok 超过 1,000,000 窗口，提示 start a fresh session）。
  // 同时修正原正则：`the model context window`（model 没有 s/'s）此前匹配不到。
  if (/bili_gate_oversize|billion-context refused this request locally|outgrown the (?:context )?window|oversize[_ ]?(?:refusal|history)/i.test(msg)) return true
  return /context[_ -]?(window|length)[_ -]?exceed|prompt is too long|maximum context|exceeds? the (model'?s? |models )?(maximum )?context|exceeds the (?:context )?window|too many tokens|reduce the length of the messages|input length .* exceeds|request too large/i.test(msg)
}

/** 判断一个 LlmFailure 是否属于「输出太长 / 达到输出 token 上限」。 */
export function isOutputLimitFailure(error) {
  if (!error) return false
  const code = String(error.code ?? '').toUpperCase()
  if (code === 'MAX_OUTPUT_TOKENS' || code === 'MAX_TOKENS') return true
  return /max[_ ]?output[_ ]?tokens|maximum output tokens|reached? the maximum number of tokens/i.test(String(error.message ?? ''))
}

/**
 * 分类一次 turn/end。
 * @param {object} reason TurnEndReason（{kind, reason?, error?}）
 * @returns {{interruption: boolean, overflow: boolean, label: string, detail: string}}
 *   interruption = 任务没正常完成、应自动挂号续跑；
 *   overflow     = 属于「太长」类中断（上下文溢出或输出超长），应新建会话续跑。
 */
export function classifyTurnEnd(reason) {
  const kind = reason?.kind
  if (kind === 'completed') return { interruption: false, overflow: false, label: '正常完成', detail: '' }
  if (kind === 'forked') return { interruption: false, overflow: false, label: '分叉', detail: '' }
  if (kind === 'max-tokens') {
    return { interruption: true, overflow: true, label: '输出太长（达到 max-tokens 上限）', detail: 'max-tokens' }
  }
  if (kind === 'error') {
    const err = typeof reason?.error === 'string' ? { message: reason.error } : (reason?.error ?? {})
    const code = String(err.code ?? '').trim()
    const msg = normText(err.message).slice(0, 240)
    if (isContextOverflowFailure(err)) {
      return { interruption: true, overflow: true, label: '上下文太长（超出上下文窗口）', detail: code || msg }
    }
    if (isOutputLimitFailure(err)) {
      return { interruption: true, overflow: true, label: '输出太长（达到输出 token 上限）', detail: code || msg }
    }
    const label = code ? `出错（${code}）` : '出错'
    return { interruption: true, overflow: false, label, detail: msg || code }
  }
  if (kind === 'interrupted') return { interruption: true, overflow: false, label: '被中断', detail: '' }
  if (kind === 'blocked') return { interruption: true, overflow: false, label: '被阻塞', detail: '' }
  if (kind === 'aborted') {
    const cause = reason?.reason?.kind
    if (cause === 'user') return { interruption: false, overflow: false, label: '用户手动中止', detail: 'user' }
    if (cause === 'disposed') return { interruption: true, overflow: false, label: '环境关闭导致中止', detail: 'disposed' }
    return { interruption: true, overflow: false, label: `被中止（${cause || '未知原因'}）`, detail: String(cause || '') }
  }
  return { interruption: false, overflow: false, label: String(kind || '未知'), detail: '' }
}

/** 从一条消息里抽出纯文本（兼容 string content 与 ContentBlock[]）。 */
export function messageText(message) {
  const content = message?.content
  if (typeof content === 'string') return content
  if (!Array.isArray(content)) return ''
  const parts = []
  for (const block of content) {
    if (!block || typeof block !== 'object') continue
    if ((block.type === 'text' || block.type === 'input_text' || block.type === 'output_text') && typeof block.text === 'string') {
      parts.push(block.text)
    }
  }
  return parts.join('\n')
}

function clip(text, max) {
  const s = String(text ?? '').trim()
  if (max <= 0) return ''
  if (s.length <= max) return s
  return s.slice(0, max) + '…（已截断）'
}

/** 去掉提示词里夹带的 <system-reminder> 运行期附加块（可能未闭合被截断）。 */
function stripRuntimeNoise(text) {
  return normText(
    String(text ?? '')
      .replace(/<system-reminder>[\s\S]*?<\/system-reminder>/gi, ' ')
      .replace(/<system-reminder>[\s\S]*$/i, ' '),
  )
}

/**
 * 以 user 身份投递、但其实不是用户真实任务的自动消息：
 *   - 排号插件自己的叫号/续跑提示词；
 *   - Harness 重启接续提示；
 *   - 定时任务提醒（[SCHEDULE REMINDER]，例如「本会话刚才因为 DSH 重启被中断了」）；
 *   - 子智能体结束/来消息通知（Background subagent ... finished / Agent xxx sent a message）；
 *   - 后台任务（pwsh 等）完成通知；
 *   - 技能清单注入块（<skill_content ...>）。
 * 2026-12-28 线上真实案例：某个线上会话的续跑摘要把「Background subagent busy-ui finished」
 * 当成了原任务，真正在做的排号插件工作反而没进交接。
 */
export function isQueueGeneratedText(text) {
  const t = String(text ?? '').trim()
  if (t === '') return true
  if (t.startsWith('【排号叫号')) return true
  if (/^The Harness was restarted while you were working in this session\./i.test(t)) return true
  if (/^\[SCHEDULE REMINDER\]/i.test(t)) return true
  if (/^Background subagent\b[\s\S]{0,200}?\b(?:finished|sent a message)/i.test(t)) return true
  if (/^Subagent\b[\s\S]{0,200}?\b(?:finished|sent a message)/i.test(t)) return true
  if (/^Agent\s+[\w.-]+\s+sent a message\b/i.test(t)) return true
  if (/^background job\s+\S+[\s\S]{0,200}?\bfinished\b/i.test(t)) return true
  if (t.startsWith('<skill_content')) return true
  return false
}

/**
 * 从会话消息列表里提炼交接内容：原任务（最近几条「真实用户消息」，按时间顺序拼成一段，
 * 跳过队列自己发的【排号叫号…】提示词并剥掉 <system-reminder> 块）与最后进展（最后一条 assistant 文本）。
 */
export function summarizeMessages(messages, { maxTask = 1000, maxProgress = 1000, maxUserMessages = 3 } = {}) {
  const list = Array.isArray(messages) ? messages : []
  const users = list.filter((m) => m && m.role === 'user')
  const assistants = list.filter((m) => m && m.role === 'assistant')
  const nonEmpty = (arr) => arr.map((m) => normText(messageText(m))).filter((t) => t !== '')
  const userTexts = nonEmpty(users)
    .map((t) => stripRuntimeNoise(t))
    .filter((t) => t !== '' && !isQueueGeneratedText(t))
  const assistantTexts = nonEmpty(assistants)
  const picked = []
  let remaining = Math.max(0, Math.floor(Number(maxTask) || 0))
  const limit = Math.max(1, Math.floor(Number(maxUserMessages) || 3))
  for (let i = userTexts.length - 1; i >= 0 && picked.length < limit; i -= 1) {
    const t = userTexts[i]
    if (picked.length > 0 && remaining <= 120) break
    if (remaining <= 0) break
    const part = clip(t, remaining)
    picked.push(part)
    remaining -= part.length
  }
  // 恢复时间顺序：更早的交代在前，最近一条任务押后（最贴近当前要做的事）。
  const task = picked.reverse().join('\n（更早的交代）\n')
  const progress = maxProgress > 0 ? clip(assistantTexts[assistantTexts.length - 1] || '', maxProgress) : ''
  return { task, progress }
}

/**
 * 新建会话被叫号时的交接提示词。
 * active.continuation = { fromSessionId, reason, task, progress, chainId? }
 */
export function continuationPrompt(active) {
  const c = active?.continuation ?? {}
  const rawTask = String(c.task ?? '').trim()
  // 旧版本可能已把自动通知写进 continuation.task：叫号时再兜底识别一次，避免误导新会话。
  const taskText = rawTask === '' || isQueueGeneratedText(rawTask) ? '' : c.task
  const lines = []
  lines.push(`【排号叫号 · 新会话续跑】${active.ticket} 号。`)
  lines.push(`原会话 ${c.fromSessionId || '（未知）'} 因「${c.reason || '上下文太长'}」中断。系统已在同一个工作区新建了本会话，接替它把没做完的任务继续做完。`)
  lines.push('')
  lines.push('原任务：')
  lines.push(taskText !== '' ? taskText : '（原会话里没有提取到任务文本，请根据工作区现状与下面的进展判断要继续做什么）')
  lines.push('')
  lines.push('中断前最后的进展 / 交代：')
  lines.push(c.progress ? c.progress : '（没有提取到最后一条回复；请先检查工作区文件和 git 状态确认已完成到哪一步）')
  lines.push('')
  lines.push('注意：本会话是全新的上下文，原会话的中间步骤不在你的记忆里。请先核实工作区当前状态（文件、改动、测试结果），再从中断处继续；已经完成的部分不要重做，无法确认的地方用工具查证，不要臆造。完成后正常结束即可，下一个排队会话会自动叫号。')
  return lines.join('\n')
}

/** 同会话自动续跑（非太长类中断）被叫号时的提示词。 */
export function autoResumePrompt(active) {
  const summary = normText(active?.summary) || '（没有记录任务说明，请根据本会话之前的上下文继续）'
  const label = active?.interruptLabel || '中断'
  return [
    `【排号叫号 · 自动续跑】${active.ticket} 号。`,
    `本会话上一次运行因「${label}」没有完成，任务还需要继续。现在重新叫到你了：请接着做没做完的部分。`,
    `先检查当前状态（文件、命令输出、待办），从中断处继续；已经完成的不要重复，不能确认的地方先用工具核实。完成后正常结束即可。`,
    `任务：${summary}`,
  ].join('\n')
}
