/**
 * lib/model.js —— 排队叫号的纯数据模型（无 IO、无 ctx，可直接单测）。
 *
 * 状态文件结构（state.json）：
 *   {
 *     version: 1,
 *     seq: 0,                      // 已发出的最大号码
 *     actives: [ {                 // 当前占用坐诊位的号（默认 1 个坐诊位，可配置多个）
 *       ticket, sessionId, summary, priority, grade,
 *       status: 'calling' | 'running' | 'preempted',
 *       startedAt, calledAt, observedRunning,
 *     } ],
 *     waiting: [ {                 // 等待中的号（按执行顺序排列，第 0 个就是下一个）
 *       ticket, sessionId, summary, priority: 'normal' | 'priority' | 'green',
 *       grade: 'ordinary' | 'high' | 'special',
 *       enqueuedAt, afterSessionId, gate, freezeArmed,
 *       paused?, pausedAt?, pausedReason?, nearNotified?,
 *     } ],
 *     reserved: [ {                // 为“当前正在运行、还没进队列”的会话预留的号（占位发号）
 *       ticket, sessionId, reservedAt, reason: 'running',
 *     } ],
 *     clinic: {                    // 停诊状态：停诊期间不受理新号，等待中的号移入 suspended
 *       closed, closedAt,
 *       suspended: [ { ticket, sessionId, summary, priority, grade, enqueuedAt, suspendedAt } ],
 *     },
 *     moves: [ { type: 'suspend'|'reopen'|'reschedule', at, sessionId, summary, priority, grade, from, to, wasActive } ],
 *     history: [ { ticket, sessionId, summary, priority, startedAt, finishedAt, durationMs, outcome, error? } ],
 *   }
 *
 * 规则：
 *   - 队列支持多个坐诊位（state.actives）；doctorCount 只由配置层控制，本模型只保存“实际占用”的 active 列表。
 *     旧状态（state.active 单对象）在 normalizeState 自动迁移为 actives 数组；state.active 作为只读取第一个的兼容别名保留（不落盘）。
 *   - “排队 <上一个会话ID>”：把那个会话当作前置等待对象；它还在队列里时，
 *     新取的号天然在它后面，但不会压过同档更早取到的号；它不在队列里时，
 *     记为外部门控 gate=true，直到那个会话闲下来（由调度层判断）。
 *   - 绿通（priority='green'）：插到等待队首；若当前有号在跑，它排在新队首，
 *     原运行号被暂挂（preempted）并排在绿通号的紧后面，绿通结束后恢复。
 *   - 优先插队（priority='priority'）：中间档，排在绿通之后、普通号之前；
 *     只抢占正在运行的普通号（被抢占的普通号暂挂后回到普通档队首），不抢占绿通或同档号。
 *   - 占位发号：join/green 时，把当前正在运行且还没进队列的会话先预留号（reserved），
 *     新来的会话拿到更大的票号；同档内按票号升序叫号（暂挂号例外，始终在同档最前），
 *     所以运行中先占的低号即使更晚跑完入场，也排在后来号前面。
 *   - 重启：pending 的号（active/waiting/reserved）全部落盘；重启后 active 由调度层放回
 *     等待队首并标 paused（pausedReason='restart'），号码不变，同档顺序按票号排序（单一 A 号段）。
 */

export const TICKET_PREFIX = 'A'
export const LINE_OUTPATIENT = 'outpatient'
export const LINE_INPATIENT = 'inpatient'
export const LINE_LABELS = { outpatient: '门诊', inpatient: '住院' }
export const LINE_PREFIX = { outpatient: 'A', inpatient: 'B' }
export const LINE_SEQ_KEYS = { outpatient: 'seq', inpatient: 'inpatientSeq' }

export function normalizeLine(value) {
  return value === 'inpatient' || value === 'B' || value === '住院' ? LINE_INPATIENT : LINE_OUTPATIENT
}

/** 票号前缀是线路的权威来源；没有票号时退回条目上的 line。 */
export function lineOf(entry) {
  const t = String(entry?.ticket ?? '')
  if (/^B\d+$/.test(t)) return LINE_INPATIENT
  if (/^A\d+$/.test(t)) return LINE_OUTPATIENT
  return normalizeLine(entry?.line)
}

export function ticketLine(ticket) {
  const t = String(ticket ?? '')
  return /^B\d+$/.test(t) ? LINE_INPATIENT : /^A\d+$/.test(t) ? LINE_OUTPATIENT : null
}

/** 新式调用 ticketLabel(n, line)；旧的单参调用默认门诊 A。 */
export function ticketLabel(n, line = LINE_OUTPATIENT) {
  return LINE_PREFIX[normalizeLine(line)] + String(Math.max(0, Math.floor(Number(n) || 0))).padStart(3, '0')
}

export function parseTicketNumber(ticket) {
  const m = /^[AB](\d+)$/.exec(String(ticket ?? ''))
  return m ? Number(m[1]) : 0
}

/** 取下一个号（按线路各自递增），返回票号。 */
export function nextTicket(state, line = LINE_OUTPATIENT) {
  const ln = normalizeLine(line)
  const key = LINE_SEQ_KEYS[ln]
  const next = Math.max(0, Math.floor(Number(state?.[key]) || 0)) + 1
  state[key] = next
  return ticketLabel(next, ln)
}

/**
 * 优先级：normal（普通）< priority（优先插队）< green（急诊绿通）。
 * 数字越大越先执行。
 */
export const PRIORITY_RANK = { normal: 0, priority: 1, green: 2 }
export const GRADE_RANK = { ordinary: 0, high: 1, special: 2 }
export const CATEGORY_LABELS = { green: '急诊', priority: '插队', normal: '挂号' }
export const GRADE_LABELS = { special: '特级', high: '高级', ordinary: '普通' }

export function normalizePriority(value) {
  return value === 'green' ? 'green' : value === 'priority' ? 'priority' : 'normal'
}

export function priorityRank(priority) {
  return PRIORITY_RANK[normalizePriority(priority)]
}

/** 等级归一：特级 / 高级 / 普通，未指定或无法识别一律普通。 */
export function normalizeGrade(value) {
  const v = String(value ?? '').trim().toLowerCase()
  if (v === 'special' || v === '特级' || v === '最高' || v === '最高级') return 'special'
  if (v === 'high' || v === '高级' || v === '中级' || v === '中') return 'high'
  return 'ordinary'
}

export function gradeRank(grade) {
  return GRADE_RANK[normalizeGrade(grade)]
}

/** 复合档位：门诊按类别×等级（九档）；住院只有等级三档，统一排在所有门诊档之后。 */
export function ticketRank(entry) {
  if (lineOf(entry) === LINE_INPATIENT) return 9 + gradeRank(entry?.grade)
  return priorityRank(entry?.priority) * 3 + gradeRank(entry?.grade)
}

export function priorityLabel(priority) {
  return CATEGORY_LABELS[normalizePriority(priority)]
}

export function gradeLabel(grade) {
  return GRADE_LABELS[normalizeGrade(grade)]
}

export function levelLabel(priority, grade, line = LINE_OUTPATIENT) {
  if (normalizeLine(line) === LINE_INPATIENT) return `住院·${gradeLabel(grade)}`
  return `${priorityLabel(priority)}·${gradeLabel(grade)}`
}

/**
 * 等待队列的排序：
 *   1. 九档复合优先级高的在前（急诊 > 插队 > 挂号，类内 特级 > 高级 > 普通）；
 *   2. 同一档里暂挂（待恢复）的在前；
 *   3. 同档非暂挂号严格按票号升序（取号先后），而不是按“什么时候跑完入队/入队先后”。
 *      典型：运行中的会话先占号（A022），另一个会话后占号（A023）却先跑完入场，
 *      A022 跑完入场后仍排在 A023 前面。
 * 暂挂号之间保持原稳定顺序（不按票号重排），避免破坏“抢占者在前、被抢占者紧随其后”的语义。
 */
export function compareWaitingOrder(a, b) {
  // 暂停出诊（held）的号排在本线路最后：保留原号但不参与叫号，直到「恢复出诊 / 继续推进」。
  const aHeld = a?.held === true ? 1 : 0
  const bHeld = b?.held === true ? 1 : 0
  if (aHeld !== bHeld) return aHeld - bHeld
  // 「继续推进」的号临时提到本线路最前：坐诊位一空就先叫它。
  const aAdv = a?.manualAdvance === true ? 0 : 1
  const bAdv = b?.manualAdvance === true ? 0 : 1
  if (aAdv !== bAdv) return aAdv - bAdv
  const rankDiff = ticketRank(b) - ticketRank(a)
  if (rankDiff !== 0) return rankDiff
  const aPaused = a?.paused === true ? 0 : 1
  const bPaused = b?.paused === true ? 0 : 1
  if (aPaused !== bPaused) return aPaused - bPaused
  if (aPaused === 1) {
    // 同档非暂挂号：按票号的数值先后（不是字符串比较，避免 A100 排在 A99 前）
    const an = parseTicketNumber(a?.ticket)
    const bn = parseTicketNumber(b?.ticket)
    if (an > 0 && bn > 0 && an !== bn) return an - bn
  }
  return 0
}

export function sortWaiting(state) {
  if (Array.isArray(state?.waiting)) state.waiting.sort(compareWaitingOrder)
  return state
}

/**
 * 按九档复合优先级插入到同一档的最前面。
 * 用于：新绿通入队、被抢占号回到自己档位的队首、提升档位保留原号提前。
 */
export function insertWaitingFront(state, entry) {
  if (!Array.isArray(state.waiting)) state.waiting = []
  if (entry?.held === true) {
    state.waiting.push(entry)
    return sortWaiting(state)
  }
  const rank = ticketRank(entry)
  const paused = entry?.paused === true
  let index = state.waiting.length
  for (let i = 0; i < state.waiting.length; i += 1) {
    const t = state.waiting[i]
    const tr = ticketRank(t)
    if (tr < rank) {
      index = i
      break
    }
    if (tr === rank) {
      if (paused) {
        if (entry?.priority === 'green' && t?.paused !== true) {
          // 新绿通（同复合档）抢占了正在跑的旧绿通：抢占者排在前面，被抢占的旧绿通紧随其后
          index = i + 1
        } else {
          index = i
        }
        break
      }
      if (entry?.priority === 'green') {
        // 新绿通排在同档（含暂挂）之前
        index = i
        break
      }
      if (t?.paused === true) continue
      index = i
      break
    }
  }
  state.waiting.splice(index, 0, entry)
  return state
}

/** 按九档复合优先级插入到同一档的最末尾（同档非暂挂号最终按票号升序排位）。 */
export function insertWaitingBack(state, entry) {
  if (!Array.isArray(state.waiting)) state.waiting = []
  state.waiting.push(entry)
  return sortWaiting(state)
}

/** 本地时间日期键（YYYY-MM-DD）：号码重置按本地自然日计算（本地零点翻篇）。 */
export function dayKey(now = Date.now()) {
  const d = new Date(now)
  const y = d.getFullYear()
  const m = String(d.getMonth() + 1).padStart(2, '0')
  const dd = String(d.getDate()).padStart(2, '0')
  return `${y}-${m}-${dd}`
}

function clampText(value, max) {
  const s = String(value ?? '').replace(/\s+/g, ' ').trim()
  if (s === '') return ''
  return s.length > max ? s.slice(0, max - 1) + '…' : s
}

export function createState() {
  const state = {
    version: 1, seq: 0, inpatientSeq: 0, ticketDay: '', actives: [], waiting: [], reserved: [], history: [],
    clinic: { closed: false, closedAt: 0, suspended: [] }, manualPaused: [], moves: [], savedAt: 0,
  }
  // 兼容旧调用方的只读别名：读写 state.active 等价于操作 actives 的第一位；
  // 不设为可枚举，落盘只写 actives，避免新旧两份状态不一致。
  Object.defineProperty(state, 'active', {
    enumerable: false,
    configurable: true,
    get() {
      const list = Array.isArray(this.actives) ? this.actives : []
      return list.find((a) => a && a.status !== 'preempted' && lineOf(a) === LINE_OUTPATIENT)
        ?? list.find((a) => a && lineOf(a) === LINE_OUTPATIENT) ?? null
    },
    set(value) {
      const list = Array.isArray(this.actives) ? this.actives : []
      if (value && typeof value === 'object') {
        if (list.includes(value)) return
        this.actives = [value, ...list.filter((a) => a !== value)]
      } else {
        this.actives = []
      }
    },
  })
  return state
}

/** 统一的 active 列表读取（兼容尚未归一化的旧内存对象）。 */
export function activesOf(state) {
  if (!state || typeof state !== 'object') return []
  if (!Array.isArray(state.actives)) {
    const legacy = state.active
    state.actives = legacy && typeof legacy === 'object' ? [legacy] : []
  }
  return state.actives
}

export function primaryActive(state) {
  return activesOf(state).find((a) => a && a.status !== 'preempted' && lineOf(a) === LINE_OUTPATIENT)
    ?? activesOf(state).find((a) => a && lineOf(a) === LINE_OUTPATIENT) ?? null
}

function normalizeEntry(raw, { isActive, now }) {
  const ticketRaw = String(raw?.ticket ?? '')
  const rawLine = raw?.line === LINE_INPATIENT || raw?.line === 'B' || raw?.line === '住院'
    ? LINE_INPATIENT
    : raw?.line === LINE_OUTPATIENT || raw?.line === 'A' || raw?.line === '门诊' ? LINE_OUTPATIENT : null
  const ticketLineOfRaw = ticketLine(ticketRaw)
  const line = rawLine ?? ticketLineOfRaw ?? LINE_OUTPATIENT
  const ticket = ticketLineOfRaw === line ? ticketRaw : ''
  const entry = {
    ticket,
    line,
    sessionId: String(raw?.sessionId ?? ''),
    summary: clampText(raw?.summary, 80),
    priority: line === LINE_INPATIENT ? 'normal' : normalizePriority(raw?.priority),
    grade: normalizeGrade(raw?.grade),
    enqueuedAt: Number.isFinite(raw?.enqueuedAt) ? raw.enqueuedAt : now,
    afterSessionId: typeof raw?.afterSessionId === 'string' && raw.afterSessionId !== '' ? raw.afterSessionId : null,
    gate: raw?.gate === true,
    freezeArmed: raw?.freezeArmed === true,
  }
  // 改诊 / 恢复出诊的来源号：持久化后重启仍要让面板显示「改诊自 Axxx / 复诊自 Axxx」。
  if (typeof raw?.rescheduledFrom === 'string' && /^[AB]\d+$/.test(raw.rescheduledFrom)) entry.rescheduledFrom = raw.rescheduledFrom
  if (typeof raw?.reopenedFrom === 'string' && /^[AB]\d+$/.test(raw.reopenedFrom)) entry.reopenedFrom = raw.reopenedFrom
  if (typeof raw?.transferredFrom === 'string' && /^[AB]\d+$/.test(raw.transferredFrom)) entry.transferredFrom = raw.transferredFrom
  if (typeof raw?.renumberedFrom === 'string' && /^[AB]\d+$/.test(raw.renumberedFrom)) entry.renumberedFrom = raw.renumberedFrom
  if (isActive) {
    entry.status = ['calling', 'running', 'preempted'].includes(raw?.status) ? raw.status : 'running'
    entry.startedAt = Number.isFinite(raw?.startedAt) ? raw.startedAt : now
    entry.calledAt = Number.isFinite(raw?.calledAt) ? raw.calledAt : entry.startedAt
    entry.observedRunning = raw?.observedRunning === true
    if (raw?.resumedFromPause === true) {
      entry.resumedFromPause = true
      entry.resumeReason = ['green', 'priority', 'grade', 'restart', 'preempted'].includes(raw?.resumeReason) ? raw.resumeReason : 'preempted'
    }
    if (['green', 'priority', 'grade'].includes(raw?.preemptedBy)) entry.preemptedBy = raw.preemptedBy
    // 运行中的号改号后：本回合正常跑完，收到 turn/end 即转为等待并冻结，等重新叫号后再开始下一回合。
    if (raw?.requeueAfterTurn === true) entry.requeueAfterTurn = true
    // 临时出诊：由「操作 → 临时出诊」临时派出的号，不占坐诊位，跑完即结束、不补位。
    if (raw?.tempDoctor === true) entry.tempDoctor = true
    // 运行中的号点了「暂停出诊」：不打断当前回合，本轮结束后转入等待队列并保持暂停（保留原号）。
    if (raw?.holdAfterTurn === true) entry.holdAfterTurn = true
    // 用户点「继续推进」被叫到的号：用专门的推进提示词，而不是普通到号文案。
    if (raw?.manualAdvance === true) entry.manualAdvance = true
  }
  if (!isActive && raw?.paused === true) {
    entry.paused = true
    entry.pausedAt = Number.isFinite(raw?.pausedAt) ? raw.pausedAt : now
    entry.pausedReason = ['green', 'priority', 'grade', 'restart', 'preempted'].includes(raw?.pausedReason) ? raw.pausedReason : 'preempted'
  }
  if (!isActive && raw?.nearNotified === true) entry.nearNotified = true
  // 暂停出诊：保留原号、排在本线路最后、不占坐诊位也不叫号；恢复出诊 / 继续推进时清掉。
  if (!isActive && raw?.held === true) {
    entry.held = true
    entry.heldAt = Number.isFinite(raw?.heldAt) ? raw.heldAt : now
    if (raw?.heldFromRunning === true) entry.heldFromRunning = true
  }
  // 继续推进的号（等待中）：排序时排到本线路最前，被叫到时用专门的推进提示词。
  if (!isActive && raw?.manualAdvance === true) entry.manualAdvance = true
  // 自动续跑标记：中断后由插件自己重新挂的号。
  if (raw?.autoResume === true) {
    entry.autoResume = true
    entry.interruptLabel = clampText(raw?.interruptLabel, 40)
  }
  // 新会话续跑交接包：原会话 / 中断原因 / 原任务 / 最后进展。
  if (raw?.continuation && typeof raw.continuation === 'object') {
    const c = raw.continuation
    entry.continuation = {
      fromSessionId: String(c.fromSessionId ?? '').slice(0, 120),
      reason: clampText(c.reason, 60),
      task: clampText(c.task, 1000),
      progress: clampText(c.progress, 1000),
    }
  }
  return entry
}

export function normalizeState(raw, now = Date.now()) {
  const state = createState()
  state.savedAt = Number.isFinite(raw?.savedAt) ? raw.savedAt : 0
  state.seq = Number.isFinite(raw?.seq) && raw.seq > 0 ? Math.floor(raw.seq) : 0
  state.inpatientSeq = Number.isFinite(raw?.inpatientSeq) && raw.inpatientSeq > 0 ? Math.floor(raw.inpatientSeq) : 0
  // 老状态没有 ticketDay：按「今天」算，升级当下不重排；之后到下一个本地零点才重置。
  state.ticketDay = typeof raw?.ticketDay === 'string' && /^\d{4}-\d{2}-\d{2}$/.test(raw.ticketDay) ? raw.ticketDay : dayKey(now)
  const seenSessions = new Set()
  const seenTickets = new Set()
  const maxByLine = { [LINE_OUTPATIENT]: 0, [LINE_INPATIENT]: 0 }

  const take = (entry, isActive) => {
    if (entry.sessionId === '' || seenSessions.has(entry.sessionId)) return null
    if (entry.ticket !== '') {
      const num = parseTicketNumber(entry.ticket)
      if (seenTickets.has(entry.ticket) || ticketLine(entry.ticket) !== entry.line) {
        entry.ticket = ''
      } else {
        seenTickets.add(entry.ticket)
        if (num > maxByLine[entry.line]) maxByLine[entry.line] = num
      }
    }
    if (entry.ticket === '') {
      const key = LINE_SEQ_KEYS[entry.line]
      state[key] += 1
      entry.ticket = ticketLabel(state[key], entry.line)
      seenTickets.add(entry.ticket)
      maxByLine[entry.line] = Math.max(maxByLine[entry.line], state[key])
    }
    seenSessions.add(entry.sessionId)
    return entry
  }

  // 新状态读 raw.actives；旧状态（0.6.0 及以前）只有 raw.active 单对象，升级时自动迁移成一位。
  const rawActives = Array.isArray(raw?.actives) ? raw.actives : (raw?.active && typeof raw.active === 'object' ? [raw.active] : [])
  for (const item of rawActives) {
    if (!item || typeof item !== 'object') continue
    const active = take(normalizeEntry(item, { isActive: true, now }), true)
    if (active) state.actives.push(active)
  }
  if (Array.isArray(raw?.waiting)) {
    for (const item of raw.waiting) {
      if (!item || typeof item !== 'object' || !item.sessionId) continue
      const entry = take(normalizeEntry(item, { isActive: false, now }), false)
      if (entry) state.waiting.push(entry)
    }
  }
  if (Array.isArray(raw?.reserved)) {
    for (const item of raw.reserved) {
      if (!item || typeof item !== 'object' || !item.sessionId) continue
      const sid = String(item.sessionId)
      const ticket = /^[AB]\d+$/.test(String(item.ticket ?? '')) ? String(item.ticket) : ''
      if (ticket === '' || seenSessions.has(sid) || seenTickets.has(ticket)) continue
      const line = ticketLine(ticket)
      seenSessions.add(sid)
      seenTickets.add(ticket)
      const num = parseTicketNumber(ticket)
      if (num > maxByLine[line]) maxByLine[line] = num
      state.reserved.push({
        ticket,
        line,
        sessionId: sid,
        reservedAt: Number.isFinite(item.reservedAt) ? item.reservedAt : now,
        reason: 'running',
      })
    }
  }
  state.seq = Math.max(state.seq, maxByLine[LINE_OUTPATIENT])
  state.inpatientSeq = Math.max(state.inpatientSeq, maxByLine[LINE_INPATIENT])

  // 非挂号会话的「暂停出诊」名单（不影响排队号，只阻止它被自动续跑/委托续跑）。
  if (Array.isArray(raw?.manualPaused)) {
    const seenManual = new Set()
    for (const item of raw.manualPaused) {
      if (!item || typeof item !== 'object') continue
      const sid = String(item.sessionId ?? '').slice(0, 120)
      if (sid === '' || seenManual.has(sid)) continue
      seenManual.add(sid)
      state.manualPaused.push({
        sessionId: sid,
        pausedAt: Number.isFinite(item.pausedAt) ? item.pausedAt : now,
        summary: clampText(item.summary, 80),
      })
    }
  }

  if (raw?.clinic && typeof raw.clinic === 'object') {
    state.clinic.closed = raw.clinic.closed === true
    state.clinic.closedAt = Number.isFinite(raw.clinic.closedAt) ? raw.clinic.closedAt : 0
    if (Array.isArray(raw.clinic.suspended)) {
      for (const item of raw.clinic.suspended) {
        if (!item || typeof item !== 'object' || !item.sessionId) continue
        const entry = take(normalizeEntry(item, { isActive: false, now }), false)
        if (!entry) continue
        // 停诊名单里的号只保留“恢复挂号”需要的信息与续跑元数据，旧暂挂/门控标记不再生效。
        delete entry.paused
        delete entry.pausedAt
        delete entry.pausedReason
        delete entry.nearNotified
        delete entry.afterSessionId
        delete entry.gate
        entry.freezeArmed = false
        entry.suspendedAt = Number.isFinite(item.suspendedAt) ? item.suspendedAt : now
        state.clinic.suspended.push(entry)
      }
    }
  }
  state.seq = Math.max(state.seq, maxByLine[LINE_OUTPATIENT])
  state.inpatientSeq = Math.max(state.inpatientSeq, maxByLine[LINE_INPATIENT])

  if (Array.isArray(raw?.moves)) {
    state.moves = raw.moves
      .filter((m) => m && typeof m === 'object')
      .slice(-200)
      .map((m) => ({
        type: ['suspend', 'reopen', 'reschedule', 'transfer', 'renumber', 'change'].includes(m.type) ? m.type : 'reschedule',
        at: Number.isFinite(m.at) ? m.at : 0,
        sessionId: String(m.sessionId ?? ''),
        summary: clampText(m.summary, 80),
        line: normalizeLine(m.line ?? ticketLine(m.to) ?? ticketLine(m.from) ?? LINE_OUTPATIENT),
        priority: normalizePriority(m.priority),
        grade: normalizeGrade(m.grade),
        from: String(m.from ?? ''),
        to: String(m.to ?? ''),
        wasActive: m.wasActive === true,
      }))
  }

  if (Array.isArray(raw?.history)) {
    state.history = raw.history
      .filter((h) => h && typeof h === 'object' && h.ticket)
      .slice(-100)
      .map((h) => ({
        ticket: String(h.ticket),
        sessionId: String(h.sessionId ?? ''),
        summary: clampText(h.summary, 80),
        line: lineOf({ ticket: h.ticket, line: h.line }),
        priority: normalizePriority(h.priority),
        grade: normalizeGrade(h.grade),
        startedAt: Number.isFinite(h.startedAt) ? h.startedAt : 0,
        finishedAt: Number.isFinite(h.finishedAt) ? h.finishedAt : 0,
        durationMs: Number.isFinite(h.durationMs) ? h.durationMs : 0,
        outcome: ['completed', 'cancelled', 'error', 'discharged'].includes(h.outcome) ? h.outcome : 'completed',
        error: typeof h.error === 'string' ? clampText(h.error, 200) : undefined,
      }))
  }
  return sortWaiting(state)
}

export function totalTickets(state, line = null) {
  const ln = line === null ? null : normalizeLine(line)
  const match = (x) => ln === null || lineOf(x) === ln
  const suspended = Array.isArray(state?.clinic?.suspended) ? state.clinic.suspended.filter(match).length : 0
  const list = (arr) => (Array.isArray(arr) ? arr.filter(match).length : 0)
  return activesOf(state).filter(match).length + list(state.waiting) + list(state.reserved) + suspended
}

/**
 * 过零点号码重置：到了新的本地自然日，把所有在队的号按原执行顺序重新编号 A001、A002…
 *   - 顺序：active（正在运行，恒为 A001）→ reserved（占号，按原号码）→ waiting（等待数组顺序，含绿通/暂挂）
 *     → clinic.suspended（停诊名单，按原顺序）；
 *   - 只换号码、不换顺序，seq 归到在队总数，次日新取的号接着递增；历史记录里的旧号码不动；
 *   - 同一天内重复调用返回 null（幂等）。
 * @returns {null | {day:string, previousDay:string, assigned:number, changes:Array<{sessionId:string, from:string, to:string}>}}
 */
export function resetTicketsForNewDay(state, now = Date.now()) {
  const today = dayKey(now)
  if (state.ticketDay === today) return null
  const previousDay = state.ticketDay || ''
  state.ticketDay = today
  const changes = []
  let assigned = 0
  for (const line of [LINE_OUTPATIENT, LINE_INPATIENT]) {
    const own = (x) => lineOf(x) === line
    const order = []
    for (const a of activesOf(state).filter(own)) order.push(a)
    const reserved = [...(Array.isArray(state.reserved) ? state.reserved : [])].filter(own)
      .sort((a, b) => parseTicketNumber(a.ticket) - parseTicketNumber(b.ticket))
    for (const r of reserved) order.push(r)
    for (const w of state.waiting.filter(own)) order.push(w)
    for (const s of (Array.isArray(state?.clinic?.suspended) ? state.clinic.suspended : []).filter(own)) order.push(s)
    let n = 0
    for (const entry of order) {
      const from = entry.ticket
      n += 1
      entry.ticket = ticketLabel(n, line)
      entry.line = line
      if (from !== entry.ticket) changes.push({ sessionId: entry.sessionId, from, to: entry.ticket })
    }
    state[LINE_SEQ_KEYS[line]] = n
    assigned += n
  }
  return { day: today, previousDay, assigned, changes }
}

export function findBySession(state, sessionId) {
  const active = activesOf(state).find((a) => a.sessionId === sessionId)
  if (active) return active
  return state.waiting.find((t) => t.sessionId === sessionId) ?? null
}

export function findByTicket(state, ticket) {
  const active = activesOf(state).find((a) => a.ticket === ticket)
  if (active) return active
  return state.waiting.find((t) => t.ticket === ticket) ?? null
}

/** 返回某个号在前面的还排了多少个（running 中的算第 0 位之前，已叫到=0）。 */
export function aheadCount(state, ticket) {
  const line = ticketLine(ticket)
  if (!line) return -1
  if (activesOf(state).some((a) => a.ticket === ticket)) return 0
  const same = (x) => lineOf(x) === line
  // 临时出诊号不占坐诊位，也不把后面的号往后推。
  const activeCount = activesOf(state).filter((a) => a && a.status !== 'preempted' && a.tempDoctor !== true && same(a)).length
  const waitingIndex = state.waiting.filter(same).findIndex((t) => t.ticket === ticket)
  if (waitingIndex < 0) return -1
  const reservedAhead = (Array.isArray(state.reserved) ? state.reserved : []).filter(same).length
  return activeCount + reservedAhead + waitingIndex
}

/**
 * 占位发号：给“正在运行、还没进队列”的会话预留一个号。
 * 已有 active/waiting/reserved 的会话直接返回已有号，不重复发号。
 */
export function reserveTicket(state, { sessionId, now = Date.now(), line = LINE_OUTPATIENT } = {}) {
  const sid = String(sessionId ?? '').trim()
  if (sid === '') return null
  const ln = normalizeLine(line)
  const existing = findBySession(state, sid)
  if (existing) return { ticket: existing.ticket, created: false }
  if (!Array.isArray(state.reserved)) state.reserved = []
  const r = state.reserved.find((x) => x.sessionId === sid)
  if (r) return { ticket: r.ticket, created: false }
  const ticket = nextTicket(state, ln)
  state.reserved.push({ ticket, line: ln, sessionId: sid, reservedAt: now, reason: 'running' })
  return { ticket, created: true }
}

/** 释放某个会话的占位号（会话已闲 / 被叫到 / 取消）。 */
export function releaseReservation(state, sessionId) {
  if (!Array.isArray(state.reserved)) return null
  const i = state.reserved.findIndex((x) => x.sessionId === sessionId)
  if (i < 0) return null
  return state.reserved.splice(i, 1)[0]
}

/** 对外展示用的完整快照（Web API 与工具共用）。第三参可传 { doctorCount, inpatientDoctorCount } 或旧式数字。 */
export function snapshot(state, now = Date.now(), options = {}) {
  const allActives = activesOf(state)
  const allWaiting = Array.isArray(state.waiting) ? state.waiting : []
  const allReserved = Array.isArray(state.reserved) ? state.reserved : []
  const allSuspended = Array.isArray(state?.clinic?.suspended) ? state.clinic.suspended : []
  const rows = []
  const clinicClosed = state?.clinic?.closed === true
  const rawLimitA = typeof options === 'number' ? options : options?.doctorCount
  const rawLimitB = typeof options === 'object' && options !== null ? options.inpatientDoctorCount : undefined

  const buildLine = (line, rawLimit) => {
    const same = (x) => lineOf(x) === line
    const lineActives = allActives.filter(same)
    const lineRunning = lineActives.filter((a) => a && a.status !== 'preempted')
    const regularRunning = lineRunning.filter((a) => a.tempDoctor !== true)
    const tempRunning = lineRunning.filter((a) => a.tempDoctor === true)
    const lineParked = lineActives.filter((a) => a && a.status === 'preempted')
    const lineWaiting = allWaiting.filter(same)
    const lineReserved = allReserved.filter(same)
    const lineSuspended = allSuspended.filter(same)
    const limit = Number.isInteger(rawLimit) && rawLimit >= 1 ? rawLimit : Math.max(1, regularRunning.length)
    const activeRows = []
    const orderedRunning = [...regularRunning, ...tempRunning]
    orderedRunning.forEach((active, idx) => {
      const isTemp = active.tempDoctor === true
      const row = {
        ticket: active.ticket,
        line,
        sessionId: active.sessionId,
        summary: active.summary,
        priority: line === LINE_INPATIENT ? 'normal' : active.priority,
        grade: normalizeGrade(active.grade),
        level: levelLabel(active.priority, active.grade, line),
        state: 'running',
        tempDoctor: isTemp,
        slotPosition: isTemp ? null : idx + 1,
        position: idx + 1,
        ahead: 0,
        startedAt: active.startedAt,
        calledAt: active.calledAt ?? active.startedAt,
        elapsedMs: Math.max(0, now - active.startedAt),
        holdAfterTurn: active.holdAfterTurn === true,
      }
      rows.push(row)
      activeRows.push(row)
    })
    lineWaiting.forEach((t) => {
      let st = 'waiting'
      if (t.held === true) st = 'held'
      else if (t.paused) st = 'paused'
      else if (line === LINE_OUTPATIENT && t.priority === 'green') st = 'green'
      const ahead = aheadCount(state, t.ticket)
      rows.push({
        ticket: t.ticket,
        line,
        sessionId: t.sessionId,
        summary: t.summary,
        priority: line === LINE_INPATIENT ? 'normal' : t.priority,
        grade: normalizeGrade(t.grade),
        level: levelLabel(t.priority, t.grade, line),
        state: st,
        position: ahead + 1,
        ahead,
        enqueuedAt: t.enqueuedAt,
        waitedMs: Math.max(0, now - t.enqueuedAt),
        paused: t.paused === true,
        pausedReason: t.paused === true ? (t.pausedReason ?? 'preempted') : null,
        gate: t.gate === true,
        afterSessionId: t.afterSessionId ?? null,
        rescheduledFrom: t.rescheduledFrom ?? null,
        reopenedFrom: t.reopenedFrom ?? null,
        transferredFrom: t.transferredFrom ?? null,
        held: t.held === true,
        heldAt: t.held === true ? (t.heldAt ?? now) : null,
        heldFromRunning: t.held === true && t.heldFromRunning === true,
      })
    })
    lineParked.forEach((active, idx) => {
      const ahead = regularRunning.length + lineReserved.length + lineWaiting.filter((t) => t.held !== true).length + idx
      rows.push({
        ticket: active.ticket,
        line,
        sessionId: active.sessionId,
        summary: active.summary,
        priority: line === LINE_INPATIENT ? 'normal' : active.priority,
        grade: normalizeGrade(active.grade),
        level: levelLabel(active.priority, active.grade, line),
        state: 'paused',
        position: ahead + 1,
        ahead,
        startedAt: active.startedAt,
        elapsedMs: Math.max(0, now - active.startedAt),
        paused: true,
        pausedReason: active?.preemptedBy === 'priority' ? 'priority' : active?.preemptedBy === 'grade' ? 'grade' : 'green',
      })
    })
    for (const t of lineSuspended) {
      rows.push({
        ticket: t.ticket,
        line,
        sessionId: t.sessionId,
        summary: t.summary,
        priority: line === LINE_INPATIENT ? 'normal' : t.priority,
        grade: normalizeGrade(t.grade),
        level: levelLabel(t.priority, t.grade, line),
        state: 'suspended',
        position: rows.length + 1,
        ahead: null,
        enqueuedAt: t.enqueuedAt,
        suspendedAt: t.suspendedAt ?? now,
        waitedMs: Math.max(0, now - (t.enqueuedAt ?? now)),
        suspendedMs: Math.max(0, now - (t.suspendedAt ?? now)),
        paused: false,
        pausedReason: null,
        gate: false,
        afterSessionId: null,
        reopenedFrom: t.reopenedFrom ?? null,
        rescheduledFrom: null,
        transferredFrom: t.transferredFrom ?? null,
      })
    }
    const totals = {
      active: activeRows.length,
      paused: lineParked.length + lineWaiting.filter((t) => t.paused && t.held !== true).length,
      held: lineWaiting.filter((t) => t.held === true).length,
      waiting: lineWaiting.filter((t) => !t.paused && t.held !== true && t.priority === 'normal').length,
      priority: lineWaiting.filter((t) => !t.paused && t.held !== true && t.priority === 'priority').length,
      green: lineWaiting.filter((t) => !t.paused && t.held !== true && t.priority === 'green').length,
      reserved: lineReserved.length,
      suspended: lineSuspended.length,
      temp: tempRunning.length,
      total: totalTickets(state, line),
    }
    return {
      activeRows, totals, line,
      doctors: { limit, running: regularRunning.length, temp: tempRunning.length },
      reserved: lineReserved.map((r) => ({ ticket: r.ticket, line, sessionId: r.sessionId, reservedAt: r.reservedAt })),
    }
  }
  const a = buildLine(LINE_OUTPATIENT, rawLimitA)
  const b = buildLine(LINE_INPATIENT, rawLimitB)
  const totals = {
    active: a.totals.active + b.totals.active,
    paused: a.totals.paused + b.totals.paused,
    held: a.totals.held + b.totals.held,
    waiting: a.totals.waiting + b.totals.waiting,
    priority: a.totals.priority,
    green: a.totals.green,
    reserved: a.totals.reserved + b.totals.reserved,
    suspended: a.totals.suspended + b.totals.suspended,
    temp: a.totals.temp + b.totals.temp,
    total: totalTickets(state),
  }
  const avgSeconds = averageSeconds(state)
  return {
    version: state.version,
    updatedAt: now,
    clinicClosed,
    clinicClosedAt: Number.isFinite(state?.clinic?.closedAt) ? state.clinic.closedAt : 0,
    active: a.activeRows[0] ?? null,
    actives: a.activeRows,
    doctors: a.doctors,
    totals,
    rows,
    reserved: a.reserved,
    inpatient: {
      active: b.activeRows[0] ?? null,
      actives: b.activeRows,
      doctors: b.doctors,
      totals: b.totals,
      reserved: b.reserved,
    },
    avgSeconds,
    manualPaused: (Array.isArray(state.manualPaused) ? state.manualPaused : []).map((p) => ({ sessionId: p.sessionId, pausedAt: p.pausedAt, summary: p.summary })),
    moves: (Array.isArray(state.moves) ? state.moves.slice(-20) : []).map((m) => ({ ...m, line: lineOf(m), level: levelLabel(m.priority, m.grade, lineOf(m)) })),
    history: state.history.slice(-10).map((h) => ({
      ticket: h.ticket, line: lineOf(h), sessionId: h.sessionId, summary: h.summary,
      priority: h.priority, grade: normalizeGrade(h.grade), level: levelLabel(h.priority, h.grade, lineOf(h)),
      outcome: h.outcome, finishedAt: h.finishedAt, durationMs: h.durationMs, tempDoctor: h.tempDoctor === true,
    })),
  }
}

export function averageSeconds(state, fallback = 180) {
  const done = state.history.filter((h) => h.outcome === 'completed' && h.durationMs > 0).slice(-20)
  if (done.length === 0) return fallback
  const total = done.reduce((sum, h) => sum + h.durationMs, 0)
  return Math.max(1, Math.round(total / done.length / 1000))
}

/**
 * 取号加入队列。
 * @returns {{ok:true, ticket:string, position:number, ahead:number, total:number, gate:boolean, afterSessionId:string|null}
 *   | {ok:false, code:'already'|'self_after'|'invalid', ticket?:string, position?:number, ahead?:number, message:string}}
 */
export function addTicket(state, { sessionId, summary = '', priority = 'normal', grade = 'ordinary', afterSessionId = null, now = Date.now(), line = LINE_OUTPATIENT } = {}) {
  const sid = String(sessionId ?? '').trim()
  if (sid === '') return { ok: false, code: 'invalid', message: '缺少会话 ID' }
  const ln = normalizeLine(line)

  const existing = findBySession(state, sid)
  if (existing) {
    const isActive = activesOf(state).includes(existing)
    return {
      ok: false,
      code: 'already',
      ticket: existing.ticket,
      position: isActive ? 1 : aheadCount(state, existing.ticket) + 1,
      ahead: isActive ? 0 : aheadCount(state, existing.ticket),
      message: `本会话已经在队列里：${existing.ticket}（${isActive ? '正在运行' : '等待中'}）`,
    }
  }

  const after = typeof afterSessionId === 'string' && afterSessionId.trim() !== '' ? afterSessionId.trim() : null
  if (after !== null && after === sid) return { ok: false, code: 'self_after', message: '不能排在“上一个会话”是自己后面：请填前一个会话的 session ID' }

  let ticket = ''
  if (Array.isArray(state.reserved)) {
    const ri = state.reserved.findIndex((r) => r.sessionId === sid && lineOf(r) === ln)
    if (ri >= 0) ticket = state.reserved.splice(ri, 1)[0].ticket
  }
  if (ticket === '') {
    ticket = nextTicket(state, ln)
  }
  const entry = {
    ticket,
    line: ln,
    sessionId: sid,
    summary: clampText(summary, 80),
    priority: ln === LINE_INPATIENT ? 'normal' : normalizePriority(priority),
    grade: normalizeGrade(grade),
    enqueuedAt: now,
    afterSessionId: ln === LINE_OUTPATIENT && after !== null ? after : null,
    gate: false,
    freezeArmed: false,
  }

  if (ln === LINE_INPATIENT) {
    insertWaitingBack(state, entry)
  } else if (entry.priority === 'green') {
    insertWaitingFront(state, entry)
  } else if (entry.priority === 'priority') {
    insertWaitingBack(state, entry)
  } else if (after !== null) {
    // “排在 X 后面”是把 X 当作前置等待对象，不再手工插到 X 紧后面去压过同档更早的号：
    // 新号本就拿到更靠后的票号，按票号排位；X 还在队列里时，自然排在 X 之后。
    // X 不在队列里（外部会话 / 正在运行但尚未入场）时记外部门控，等它闲下来才轮到本号。
    const targetInQueue = activesOf(state).some((a) => a.sessionId === after) || state.waiting.some((t) => t.sessionId === after)
    if (!targetInQueue) {
      entry.afterSessionId = after
      entry.gate = true
    }
    insertWaitingBack(state, entry)
  } else {
    insertWaitingBack(state, entry)
  }

  const ahead = aheadCount(state, ticket)
  return { ok: true, ticket, line: ln, position: ahead + 1, ahead, total: totalTickets(state), lineTotal: totalTickets(state, ln), gate: entry.gate, afterSessionId: entry.afterSessionId }
}

/**
 * 急诊绿通：把某个会话提到队首（若已在等待中，保留原号码只提前；若不在队列中，现场发号）。
 * 注意：这里只改数据结构；抢占当前运行号由调度层（service.js）负责。
 * @returns {{ok:true, ticket:string, wasWaiting:boolean, preemptTicket:string|null, position:number}
 *   | {ok:false, code:'already_running'|'invalid'|'paused', ticket?:string, message:string}}
 */
export function promoteGreen(state, { sessionId, summary = '', grade = undefined, now = Date.now() } = {}) {
  const sid = String(sessionId ?? '').trim()
  if (sid === '') return { ok: false, code: 'invalid', message: '缺少会话 ID' }
  const inpatientHere = findBySession(state, sid)
  if (inpatientHere && lineOf(inpatientHere) === LINE_INPATIENT) {
    return { ok: false, code: 'wrong_line', ticket: inpatientHere.ticket, message: `当前是住院号 ${inpatientHere.ticket}，住院线不支持急诊绿通；如需回门诊请转门诊` }
  }
  const selfActive = activesOf(state).find((x) => x && x.sessionId === sid)
  if (selfActive) {
    const a = selfActive
    const nextGrade = grade === undefined ? normalizeGrade(a.grade) : normalizeGrade(grade)
    if (ticketRank({ priority: 'green', grade: nextGrade }) <= ticketRank(a)) {
      return { ok: false, code: 'already_running', ticket: a.ticket, message: `当前会话已经在运行${levelLabel(a.priority, a.grade, lineOf(a))}（${a.ticket}），无需再挂急诊` }
    }
    // 当前会话自己正在运行：允许原地升档（保留号码），不需要抢占自己。
    a.priority = 'green'
    a.grade = nextGrade
    return { ok: true, ticket: a.ticket, wasWaiting: false, upgradedActive: true, preemptTicket: null, position: 1, grade: nextGrade, level: levelLabel('green', nextGrade) }
  }
  const idx = state.waiting.findIndex((t) => t.sessionId === sid)
  let entry
  let wasWaiting = false
  if (idx >= 0) {
    entry = state.waiting.splice(idx, 1)[0]
    wasWaiting = true
    if (entry.paused) {
      // 被暂挂的号本来就在最前面，直接恢复优先级
      entry.priority = 'green'
    } else {
      entry.priority = 'green'
      entry.enqueuedAt = entry.enqueuedAt ?? now
    }
    entry.afterSessionId = null
    entry.gate = false
    entry.nearNotified = undefined
    // 已存在的号：没点名等级时保留原等级，只有显式给了 grade 才改。
    entry.grade = grade === undefined ? normalizeGrade(entry.grade) : normalizeGrade(grade)
  } else {
    let ticket = ''
    if (Array.isArray(state.reserved)) {
      const ri = state.reserved.findIndex((r) => r.sessionId === sid && lineOf(r) === LINE_OUTPATIENT)
      if (ri >= 0) ticket = state.reserved.splice(ri, 1)[0].ticket
    }
    if (ticket === '') {
      ticket = nextTicket(state, LINE_OUTPATIENT)
    }
    entry = {
      ticket,
      line: LINE_OUTPATIENT,
      sessionId: sid,
      summary: clampText(summary, 80),
      priority: 'green',
      grade: normalizeGrade(grade),
      enqueuedAt: now,
      afterSessionId: null,
      gate: false,
      freezeArmed: false,
    }
  }
  insertWaitingFront(state, entry)
  const preemptTicket = activesOf(state).find((x) => x && x.status !== 'preempted' && lineOf(x) === LINE_OUTPATIENT)?.ticket ?? null
  return { ok: true, ticket: entry.ticket, wasWaiting, preemptTicket, position: aheadCount(state, entry.ticket) + 1, grade: normalizeGrade(entry.grade), level: levelLabel('green', entry.grade) }
}

/**
 * 优先插队：中间优先级（低于绿通、高于普通）。
 *   - 已在等待中：保留原号码，提到绿通之后的优先档最前（同档暂挂恢复号优先）；
 *   - 不在队列中：现场发号（或消费预留号），排到已有优先号之后；
 *   - 已在绿通队列 / active 是绿通：不降级、报 already_green；
 *   - 已在运行（普通或优先）：报 already_running。
 * 只改数据结构；抢占当前普通运行号由调度层（service.js）负责。
 */
export function promotePriority(state, { sessionId, summary = '', grade = undefined, now = Date.now() } = {}) {
  const sid = String(sessionId ?? '').trim()
  if (sid === '') return { ok: false, code: 'invalid', message: '缺少会话 ID' }
  const inpatientHere = findBySession(state, sid)
  if (inpatientHere && lineOf(inpatientHere) === LINE_INPATIENT) {
    return { ok: false, code: 'wrong_line', ticket: inpatientHere.ticket, message: `当前是住院号 ${inpatientHere.ticket}，住院线不支持优先插队；如需回门诊请转门诊` }
  }
  const selfActive = activesOf(state).find((x) => x && x.sessionId === sid)
  if (selfActive) {
    const a = selfActive
    if (a.priority === 'green') {
      return { ok: false, code: 'already_green', ticket: a.ticket, message: `当前会话正在走急诊档（${levelLabel(a.priority, a.grade)}），优先级更高，不需要再优先插队` }
    }
    const nextGrade = grade === undefined ? normalizeGrade(a.grade) : normalizeGrade(grade)
    if (ticketRank({ priority: 'priority', grade: nextGrade }) <= ticketRank(a)) {
      return { ok: false, code: 'already_running', ticket: a.ticket, message: `当前会话已经在运行${levelLabel(a.priority, a.grade)}（${a.ticket}），无需再插队` }
    }
    // 当前会话自己正在运行：允许原地升档（保留号码），不需要抢占自己。
    a.priority = 'priority'
    a.grade = nextGrade
    return { ok: true, ticket: a.ticket, wasWaiting: false, upgradedActive: true, preemptTicket: null, position: 1, grade: nextGrade, level: levelLabel('priority', nextGrade) }
  }
  const idx = state.waiting.findIndex((t) => t.sessionId === sid)
  let entry
  let wasWaiting = false
  if (idx >= 0) {
    const existing = state.waiting[idx]
    if (existing.priority === 'green') {
      return { ok: false, code: 'already_green', ticket: existing.ticket, message: '这个号已经是急诊绿通（优先级更高），无需优先插队' }
    }
    entry = state.waiting.splice(idx, 1)[0]
    wasWaiting = true
    entry.priority = 'priority'
    if (grade !== undefined) entry.grade = normalizeGrade(grade)
    else entry.grade = normalizeGrade(entry.grade)
    entry.enqueuedAt = entry.enqueuedAt ?? now
    entry.afterSessionId = null
    entry.gate = false
    entry.nearNotified = undefined
  } else {
    let ticket = ''
    if (Array.isArray(state.reserved)) {
      const ri = state.reserved.findIndex((r) => r.sessionId === sid && lineOf(r) === LINE_OUTPATIENT)
      if (ri >= 0) ticket = state.reserved.splice(ri, 1)[0].ticket
    }
    if (ticket === '') {
      ticket = nextTicket(state, LINE_OUTPATIENT)
    }
    entry = {
      ticket,
      line: LINE_OUTPATIENT,
      sessionId: sid,
      summary: clampText(summary, 80),
      priority: 'priority',
      grade: normalizeGrade(grade),
      enqueuedAt: now,
      afterSessionId: null,
      gate: false,
      freezeArmed: false,
    }
  }
  if (wasWaiting) insertWaitingFront(state, entry)
  else insertWaitingBack(state, entry)
  const preemptTicket = activesOf(state).find((x) => x && x.status !== 'preempted' && lineOf(x) === LINE_OUTPATIENT)?.ticket ?? null
  return { ok: true, ticket: entry.ticket, wasWaiting, preemptTicket, position: aheadCount(state, entry.ticket) + 1, grade: normalizeGrade(entry.grade), level: levelLabel('priority', entry.grade) }
}

/**
 * 取消一个排队/等待中的号（不负责取消正在跑的会话回合，调度层处理）。
 * 返回被移除的条目；若目标是 active，调用方要把状态处理成“直接取消当前回合”。
 */
export function removeFromWaiting(state, { ticket = null, sessionId = null } = {}) {
  const i = state.waiting.findIndex((t) => (ticket !== null && t.ticket === ticket) || (sessionId !== null && t.sessionId === sessionId))
  if (i < 0) return null
  return state.waiting.splice(i, 1)[0]
}

/**
 * 把正在跑但被暂挂（status==='preempted'）的号移回等待队列（自己档位的队首）。
 * target 可传 active 对象、sessionId 或 ticket；省略时取第一个被暂挂的 active。
 */
export function parkPreemptedActive(state, now = Date.now(), reason = 'green', target = null) {
  const list = activesOf(state)
  let index = -1
  if (target && typeof target === 'object') index = list.indexOf(target)
  else if (typeof target === 'string' && target !== '') index = list.findIndex((x) => x && (x.sessionId === target || x.ticket === target))
  else index = list.findIndex((x) => x && x.status === 'preempted')
  if (index < 0) return null
  const a = list[index]
  if (!a || a.status !== 'preempted') return null
  const entry = {
    ticket: a.ticket,
    line: lineOf(a),
    sessionId: a.sessionId,
    summary: a.summary,
    priority: a.priority,
    grade: normalizeGrade(a.grade),
    enqueuedAt: a.enqueuedAt ?? a.startedAt,
    afterSessionId: null,
    gate: false,
    freezeArmed: false,
    paused: true,
    pausedAt: now,
    pausedReason: ['green', 'priority', 'grade'].includes(reason) ? reason : 'green',
  }
  insertWaitingFront(state, entry)
  list.splice(index, 1)
  return entry
}

/**
 * 完成一个 active：写入历史并清出对应坐诊位。
 * 默认取第一个 active；可传 sessionId / ticket / active 精确指定（多坐诊位并发时使用）。
 */
export function finishActive(state, { outcome = 'completed', error = null, now = Date.now(), sessionId = null, ticket = null, active = null } = {}) {
  const list = activesOf(state)
  let index = -1
  if (active && typeof active === 'object') index = list.indexOf(active)
  else if (sessionId !== null) index = list.findIndex((x) => x && x.sessionId === sessionId)
  else if (ticket !== null) index = list.findIndex((x) => x && x.ticket === ticket)
  else index = list.findIndex((x) => x && x.status !== 'preempted')
  if (index < 0) index = list.length > 0 ? 0 : -1
  if (index < 0) return null
  const a = list[index]
  const row = {
    ticket: a.ticket,
    line: lineOf(a),
    sessionId: a.sessionId,
    summary: a.summary,
    priority: a.priority,
    grade: normalizeGrade(a.grade),
    startedAt: a.startedAt,
    finishedAt: now,
    durationMs: Math.max(0, now - a.startedAt),
    outcome: ['completed', 'cancelled', 'error', 'discharged'].includes(outcome) ? outcome : 'completed',
  }
  if (typeof error === 'string' && error !== '') row.error = clampText(error, 200)
  if (a.tempDoctor === true) row.tempDoctor = true
  state.history.push(row)
  if (state.history.length > 100) state.history = state.history.slice(-100)
  list.splice(index, 1)
  return row
}

/** 把 waiting[0]（或指定线路的第一个等待号）取出来变成 active（calling）。返回新的 active 条目。 */
export function takeNextAsActive(state, now = Date.now(), line = null) {
  let next = null
  if (line === null) {
    const idx = state.waiting.findIndex((t) => t && t.held !== true)
    if (idx >= 0) next = state.waiting.splice(idx, 1)[0]
  } else {
    const ln = normalizeLine(line)
    const index = state.waiting.findIndex((t) => lineOf(t) === ln && t.held !== true)
    if (index >= 0) next = state.waiting.splice(index, 1)[0]
  }
  if (!next) return null
  const { paused, pausedAt, pausedReason, nearNotified, ...rest } = next
  const active = { ...rest, line: lineOf(next), gate: false, afterSessionId: null, freezeArmed: false, status: 'calling', startedAt: now, calledAt: now, observedRunning: false, green: next.priority === 'green' }
  if (paused) {
    active.resumedFromPause = true
    active.resumeReason = ['green', 'priority', 'grade', 'restart', 'preempted'].includes(pausedReason) ? pausedReason : 'preempted'
  }
  activesOf(state).push(active)
  return active
}

/**
 * 临时出诊：把 waiting 里的某一个号（按 ticket 或 sessionId 指定）摘出来，
 * 直接置为 active 并标 tempDoctor:true。它不占坐诊位（医生数不变），也不影响
 * 其余等待号的相对顺序；跑完后照常 finishActive 进 history，不补位、不加医生。
 * @returns {{ok:true, active:object, index:number, original:object}
 *   | {ok:false, code:'invalid'|'not_found'|'already_running'|'paused'|'mismatch', ticket?:string, message:string}}
 */
export function takeWaitingAsTempActive(state, { ticket = null, sessionId = null, now = Date.now() } = {}) {
  const tid = typeof ticket === 'string' && ticket.trim() !== '' ? ticket.trim() : null
  const sid = typeof sessionId === 'string' && sessionId.trim() !== '' ? sessionId.trim() : null
  if (tid === null && sid === null) return { ok: false, code: 'invalid', message: '缺少号码或会话 ID' }
  const waiting = Array.isArray(state.waiting) ? state.waiting : []
  let index = -1
  if (tid !== null) index = waiting.findIndex((t) => t && t.ticket === tid)
  else index = waiting.findIndex((t) => t && t.sessionId === sid)
  if (index < 0) {
    const active = activesOf(state).find((a) => a && ((tid !== null && a.ticket === tid) || (tid === null && a.sessionId === sid)))
    if (active) return { ok: false, code: 'already_running', ticket: active.ticket, message: `${active.ticket} 号正在运行，不需要临时出诊` }
    const suspended = (Array.isArray(state?.clinic?.suspended) ? state.clinic.suspended : []).find((t) => t && ((tid !== null && t.ticket === tid) || (tid === null && t.sessionId === sid)))
    if (suspended) return { ok: false, code: 'suspended', ticket: suspended.ticket, message: `${suspended.ticket} 号已停诊，恢复出诊后才能临时出诊` }
    return { ok: false, code: 'not_found', message: tid !== null ? `队列里没有 ${tid} 号` : '队列里没有这个会话' }
  }
  const original = waiting[index]
  if (tid !== null && sid !== null && original.sessionId !== sid) return { ok: false, code: 'mismatch', message: `${tid} 号不属于这个会话` }
  if (original.paused === true) return { ok: false, code: 'paused', ticket: original.ticket, message: `${original.ticket} 号处于暂挂状态，暂不能临时出诊` }
  if (original.held === true) return { ok: false, code: 'held', ticket: original.ticket, message: `${original.ticket} 号处于暂停出诊状态，暂不能临时出诊（可先恢复出诊）` }
  waiting.splice(index, 1)
  const { paused, pausedAt, pausedReason, nearNotified, ...rest } = original
  const active = {
    ...rest,
    line: lineOf(original),
    gate: false,
    afterSessionId: null,
    freezeArmed: false,
    status: 'calling',
    startedAt: now,
    calledAt: now,
    observedRunning: false,
    green: original.priority === 'green',
    tempDoctor: true,
  }
  activesOf(state).push(active)
  return { ok: true, active, index, original }
}

/** 临时出诊派发失败时回滚：撤掉刚建的 active，把原等待条目放回原位置。 */
export function restoreTempActive(state, { active, original, index = 0 } = {}) {
  const list = activesOf(state)
  const i = list.indexOf(active)
  if (i >= 0) list.splice(i, 1)
  if (!original || typeof original !== 'object') return false
  const waiting = Array.isArray(state.waiting) ? state.waiting : (state.waiting = [])
  const pos = Math.max(0, Math.min(Number.isInteger(index) ? index : waiting.length, waiting.length))
  waiting.splice(pos, 0, original)
  return true
}
