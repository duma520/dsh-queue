/**
 * 无人值守自动回答：作用于进入挂号系统的会话。
 *
 * 只接管普通的选择/提问（user-questions/request 的 questions 里不含 intent）；
 * 审批（approval）与计划评审（plan-review）带 intent，一律不碰，交回后续处理器。
 *
 * DSH 的 AskUserQuestionOption 没有 recommended 字段，约定是：
 *   - 推荐项放在选项列表第一位，并在 label 末尾附上 "(Recommended)"；
 *   - 中文界面/模型也可能写成「推荐」。
 * 因此优先选 label 含「推荐 / recommended」的选项，否则选第一个选项。
 * 单选题只选一个；多选题选所有推荐项（没有推荐就选第一个）。
 * 没有提供 options 的自由提问：用 custom 文本回答，要求模型按最稳妥方案继续推进。
 * 选中后按官方 Web 卡片的提交口径，去掉末尾的 "(Recommended)" 后缀再回给提问方。
 */

const RECOMMENDED_RE = /推荐|recommended/i
const FREE_TEXT_CUSTOM = '【无人值守】请按你的最佳判断选择最稳妥的方案继续执行，不要停下来等待用户回答。'

/** 追加到所有叫号/恢复提示词末尾：进入挂号系统的会话一律无人值守。 */
const UNATTENDED_NOTE =
  '【无人值守模式】本会话已进入排号叫号系统：遇到提问/选择/确认时请直接按推荐方案或最稳妥的方案自行决定并继续执行，不要停下来等待用户回答；只有涉及不可逆或高风险操作时，才在最终回复中说明你的决定和影响。'

function normalizeQuestions(questions) {
  return Array.isArray(questions) ? questions.filter((q) => q && typeof q.id === 'string' && q.id !== '') : []
}

function pickOption(options) {
  const valid = options.filter((o) => o && typeof o.label === 'string' && o.label !== '')
  if (valid.length === 0) return { recommended: false, picks: [] }
  const recommended = valid.filter((o) => RECOMMENDED_RE.test(o.label))
  return { recommended: recommended.length > 0, picks: recommended.length > 0 ? recommended : [valid[0]] }
}

/** 官方 Web 卡片提交时会去掉标签末尾的 "(Recommended)" 后缀；这里保持一致。 */
function submittedLabel(label) {
  const stripped = String(label).replace(/\s*\(Recommended\)\s*$/i, '').trim()
  return stripped !== '' ? stripped : label
}

/**
 * 为一个提问事件生成无人值守答案。
 * @param {Array} questions AskUserQuestionItem[]
 * @returns {{answers: Array<{id:string, selected:string[], custom?:string}>}|undefined}
 *   含不适合自动回答的问题（intent / 无有效 id）时返回 undefined，由调用方交回 next()。
 */
export function pickUnattendedAnswers(questions) {
  const list = normalizeQuestions(questions)
  if (list.length === 0) return undefined

  const answers = []
  for (const q of list) {
    // 审批、计划评审等结构化流程：不接管。
    if (q.intent !== undefined && q.intent !== null) return undefined

    const options = Array.isArray(q.options) ? q.options : []
    if (options.length === 0) {
      // 自由提问：没有选项可点，用 custom 文本推进。
      answers.push({ id: q.id, selected: [], custom: FREE_TEXT_CUSTOM })
      continue
    }

    const { picks } = pickOption(options)
    if (picks.length === 0) {
      // 选项全无有效 label：同样用 custom 推进（单选下 custom 覆盖 selected）。
      answers.push({ id: q.id, selected: [], custom: FREE_TEXT_CUSTOM })
      continue
    }

    if (q.multiSelect === true) {
      answers.push({ id: q.id, selected: picks.map((o) => submittedLabel(o.label)) })
    } else {
      answers.push({ id: q.id, selected: [submittedLabel(picks[0].label)] })
    }
  }
  return { answers }
}

export function isRecommendedLabel(label) {
  return typeof label === 'string' && RECOMMENDED_RE.test(label)
}

export { FREE_TEXT_CUSTOM, UNATTENDED_NOTE }
