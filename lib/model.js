/**
 * lib/model.js —— 排队叫号的纯数据模型（无 IO、无 ctx，可直接单测）。
 *
 * 状态文件结构（state.json）：
 *   {
 *     version: 1,
 *     seq: 0,                      // 已发出的最大号码
 *     active: null | {             // 当前占用“运行中槽位”的那一个号
 *       ticket, sessionId, summary, priority, grade,
 *       status: 'calling' | 'running' | 'preempted',
 *       startedAt, calledAt, observedRunning,
 *     },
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
 *   - 全队列同一时刻只有一个 active（串行，一个窗口）。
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

export function ticketLabel(n) {
  return TICKET_PREFIX + String(Math.max(0, Math.floor(Number(n) || 0))).padStart(3, '0')
}

export function parseTicketNumber(ticket) {
  const m = /^A(\d+)$/.exec(String(ticket ?? ''))
  return m ? Number(m[1]) : 0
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

/** 复合档位：类别优先（急诊 > 插队 > 挂号），同类按等级（特级 > 高级 > 普通）。 */
export function ticketRank(entry) {
  return priorityRank(entry?.priority) * 3 + gradeRank(entry?.grade)
}

export function priorityLabel(priority) {
  return CATEGORY_LABELS[normalizePriority(priority)]
}

export function gradeLabel(grade) {
  return GRADE_LABELS[normalizeGrade(grade)]
}

export function levelLabel(priority, grade) {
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
  return {
    version: 1, seq: 0, ticketDay: '', active: null, waiting: [], reserved: [], history: [],
    clinic: { closed: false, closedAt: 0, suspended: [] }, moves: [], savedAt: 0,
  }
}

function normalizeEntry(raw, { isActive, now }) {
  const ticketRaw = String(raw?.ticket ?? '')
  const entry = {
    ticket: /^A\d+$/.test(ticketRaw) ? ticketRaw : '',
    sessionId: String(raw?.sessionId ?? ''),
    summary: clampText(raw?.summary, 80),
    priority: normalizePriority(raw?.priority),
    grade: normalizeGrade(raw?.grade),
    enqueuedAt: Number.isFinite(raw?.enqueuedAt) ? raw.enqueuedAt : now,
    afterSessionId: typeof raw?.afterSessionId === 'string' && raw.afterSessionId !== '' ? raw.afterSessionId : null,
    gate: raw?.gate === true,
    freezeArmed: raw?.freezeArmed === true,
  }
  // 改诊 / 恢复出诊的来源号：持久化后重启仍要让面板显示「改诊自 Axxx / 复诊自 Axxx」。
  if (typeof raw?.rescheduledFrom === 'string' && /^A\d+$/.test(raw.rescheduledFrom)) entry.rescheduledFrom = raw.rescheduledFrom
  if (typeof raw?.reopenedFrom === 'string' && /^A\d+$/.test(raw.reopenedFrom)) entry.reopenedFrom = raw.reopenedFrom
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
  }
  if (!isActive && raw?.paused === true) {
    entry.paused = true
    entry.pausedAt = Number.isFinite(raw?.pausedAt) ? raw.pausedAt : now
    entry.pausedReason = ['green', 'priority', 'grade', 'restart', 'preempted'].includes(raw?.pausedReason) ? raw.pausedReason : 'preempted'
  }
  if (!isActive && raw?.nearNotified === true) entry.nearNotified = true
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
  // 老状态没有 ticketDay：按「今天」算，升级当下不重排；之后到下一个本地零点才重置。
  state.ticketDay = typeof raw?.ticketDay === 'string' && /^\d{4}-\d{2}-\d{2}$/.test(raw.ticketDay) ? raw.ticketDay : dayKey(now)
  const seenSessions = new Set()
  const seenTickets = new Set()
  let maxTicket = 0

  const take = (entry, isActive) => {
    if (entry.sessionId === '' || seenSessions.has(entry.sessionId)) return null
    if (entry.ticket !== '') {
      const num = parseTicketNumber(entry.ticket)
      if (seenTickets.has(entry.ticket)) {
        entry.ticket = ''
      } else {
        seenTickets.add(entry.ticket)
        if (num > maxTicket) maxTicket = num
      }
    }
    if (entry.ticket === '') {
      state.seq += 1
      entry.ticket = ticketLabel(state.seq)
      seenTickets.add(entry.ticket)
      maxTicket = Math.max(maxTicket, state.seq)
    }
    seenSessions.add(entry.sessionId)
    return entry
  }

  if (raw?.active && typeof raw.active === 'object') {
    const active = take(normalizeEntry(raw.active, { isActive: true, now }), true)
    if (active) state.active = active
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
      const ticket = /^A\d+$/.test(String(item.ticket ?? '')) ? String(item.ticket) : ''
      if (ticket === '' || seenSessions.has(sid) || seenTickets.has(ticket)) continue
      seenSessions.add(sid)
      seenTickets.add(ticket)
      const num = parseTicketNumber(ticket)
      if (num > maxTicket) maxTicket = num
      state.reserved.push({
        ticket,
        sessionId: sid,
        reservedAt: Number.isFinite(item.reservedAt) ? item.reservedAt : now,
        reason: 'running',
      })
    }
  }
  if (state.seq < maxTicket) state.seq = maxTicket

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
  if (state.seq < maxTicket) state.seq = maxTicket

  if (Array.isArray(raw?.moves)) {
    state.moves = raw.moves
      .filter((m) => m && typeof m === 'object')
      .slice(-200)
      .map((m) => ({
        type: ['suspend', 'reopen', 'reschedule'].includes(m.type) ? m.type : 'reschedule',
        at: Number.isFinite(m.at) ? m.at : 0,
        sessionId: String(m.sessionId ?? ''),
        summary: clampText(m.summary, 80),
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
        priority: normalizePriority(h.priority),
        grade: normalizeGrade(h.grade),
        startedAt: Number.isFinite(h.startedAt) ? h.startedAt : 0,
        finishedAt: Number.isFinite(h.finishedAt) ? h.finishedAt : 0,
        durationMs: Number.isFinite(h.durationMs) ? h.durationMs : 0,
        outcome: ['completed', 'cancelled', 'error'].includes(h.outcome) ? h.outcome : 'completed',
        error: typeof h.error === 'string' ? clampText(h.error, 200) : undefined,
      }))
  }
  return sortWaiting(state)
}

export function totalTickets(state) {
  const suspended = Array.isArray(state?.clinic?.suspended) ? state.clinic.suspended.length : 0
  return (state.active ? 1 : 0) + state.waiting.length + (Array.isArray(state.reserved) ? state.reserved.length : 0) + suspended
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
  if (totalTickets(state) === 0) {
    state.seq = 0
    return { day: today, previousDay, assigned: 0, changes: [] }
  }
  const order = []
  if (state.active) order.push(state.active)
  const reserved = [...(Array.isArray(state.reserved) ? state.reserved : [])]
    .sort((a, b) => parseTicketNumber(a.ticket) - parseTicketNumber(b.ticket))
  for (const r of reserved) order.push(r)
  for (const w of state.waiting) order.push(w)
  for (const s of (Array.isArray(state?.clinic?.suspended) ? state.clinic.suspended : [])) order.push(s)
  const changes = []
  let n = 0
  for (const entry of order) {
    const from = entry.ticket
    n += 1
    entry.ticket = ticketLabel(n)
    if (from !== entry.ticket) changes.push({ sessionId: entry.sessionId, from, to: entry.ticket })
  }
  state.seq = n
  return { day: today, previousDay, assigned: n, changes }
}

export function findBySession(state, sessionId) {
  if (state.active && state.active.sessionId === sessionId) return state.active
  return state.waiting.find((t) => t.sessionId === sessionId) ?? null
}

export function findByTicket(state, ticket) {
  if (state.active && state.active.ticket === ticket) return state.active
  return state.waiting.find((t) => t.ticket === ticket) ?? null
}

/** 返回某个号在前面的还排了多少个（running 中的算第 0 位之前，已叫到=0）。 */
export function aheadCount(state, ticket) {
  if (state.active && state.active.ticket === ticket) return 0
  const activeCount = state.active && state.active.status !== 'preempted' ? 1 : 0
  const num = parseTicketNumber(ticket)
  const reservedAhead = (Array.isArray(state.reserved) ? state.reserved : []).filter((r) => parseTicketNumber(r.ticket) < num).length
  const i = state.waiting.findIndex((t) => t.ticket === ticket)
  if (i < 0) return -1
  return activeCount + reservedAhead + i
}

/**
 * 占位发号：给“正在运行、还没进队列”的会话预留一个号。
 * 已有 active/waiting/reserved 的会话直接返回已有号，不重复发号。
 */
export function reserveTicket(state, { sessionId, now = Date.now() } = {}) {
  const sid = String(sessionId ?? '').trim()
  if (sid === '') return null
  const existing = findBySession(state, sid)
  if (existing) return { ticket: existing.ticket, created: false }
  if (!Array.isArray(state.reserved)) state.reserved = []
  const r = state.reserved.find((x) => x.sessionId === sid)
  if (r) return { ticket: r.ticket, created: false }
  state.seq += 1
  const ticket = ticketLabel(state.seq)
  state.reserved.push({ ticket, sessionId: sid, reservedAt: now, reason: 'running' })
  return { ticket, created: true }
}

/** 释放某个会话的占位号（会话已闲 / 被叫到 / 取消）。 */
export function releaseReservation(state, sessionId) {
  if (!Array.isArray(state.reserved)) return null
  const i = state.reserved.findIndex((x) => x.sessionId === sessionId)
  if (i < 0) return null
  return state.reserved.splice(i, 1)[0]
}

/** 对外展示用的完整快照（Web API 与工具共用）。 */
export function snapshot(state, now = Date.now()) {
  const active = state.active
  const rows = []
  const activeParked = active && active.status === 'preempted'
  const suspended = Array.isArray(state?.clinic?.suspended) ? state.clinic.suspended : []
  const clinicClosed = state?.clinic?.closed === true
  if (active && !activeParked) {
    rows.push({
      ticket: active.ticket,
      sessionId: active.sessionId,
      summary: active.summary,
      priority: active.priority,
      grade: normalizeGrade(active.grade),
      level: levelLabel(active.priority, active.grade),
      state: 'running',
      position: 1,
      ahead: 0,
      startedAt: active.startedAt,
      calledAt: active.calledAt ?? active.startedAt,
      elapsedMs: Math.max(0, now - active.startedAt),
    })
  }
  state.waiting.forEach((t) => {
    let st = 'waiting'
    if (t.paused) st = 'paused'
    else if (t.priority === 'green') st = 'green'
    const ahead = aheadCount(state, t.ticket)
    rows.push({
      ticket: t.ticket,
      sessionId: t.sessionId,
      summary: t.summary,
      priority: t.priority,
      grade: normalizeGrade(t.grade),
      level: levelLabel(t.priority, t.grade),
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
    })
  })
  if (activeParked) {
    const ahead = (Array.isArray(state.reserved) ? state.reserved.length : 0) + state.waiting.length
    rows.push({
      ticket: active.ticket,
      sessionId: active.sessionId,
      summary: active.summary,
      priority: active.priority,
      grade: normalizeGrade(active.grade),
      level: levelLabel(active.priority, active.grade),
      state: 'paused',
      position: ahead + 1,
      ahead,
      startedAt: active.startedAt,
      elapsedMs: Math.max(0, now - active.startedAt),
      paused: true,
      pausedReason: active?.preemptedBy === 'priority' ? 'priority' : active?.preemptedBy === 'grade' ? 'grade' : 'green',
    })
  }
  for (const t of suspended) {
    rows.push({
      ticket: t.ticket,
      sessionId: t.sessionId,
      summary: t.summary,
      priority: t.priority,
      grade: normalizeGrade(t.grade),
      level: levelLabel(t.priority, t.grade),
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
    })
  }
  const avgSeconds = averageSeconds(state)
  return {
    version: state.version,
    updatedAt: now,
    clinicClosed: clinicClosed,
    clinicClosedAt: Number.isFinite(state?.clinic?.closedAt) ? state.clinic.closedAt : 0,
    totals: {
      active: active && !activeParked ? 1 : 0,
      paused: (activeParked ? 1 : 0) + state.waiting.filter((t) => t.paused).length,
      waiting: state.waiting.filter((t) => !t.paused && t.priority === 'normal').length,
      priority: state.waiting.filter((t) => !t.paused && t.priority === 'priority').length,
      green: state.waiting.filter((t) => !t.paused && t.priority === 'green').length,
      reserved: Array.isArray(state.reserved) ? state.reserved.length : 0,
      suspended: suspended.length,
      total: totalTickets(state),
    },
    rows,
    reserved: (Array.isArray(state.reserved) ? state.reserved : []).map((r) => ({ ticket: r.ticket, sessionId: r.sessionId, reservedAt: r.reservedAt })),
    avgSeconds,
    moves: Array.isArray(state.moves) ? state.moves.slice(-20) : [],
    history: state.history.slice(-10).map((h) => ({ ticket: h.ticket, sessionId: h.sessionId, summary: h.summary, priority: h.priority, grade: normalizeGrade(h.grade), level: levelLabel(h.priority, h.grade), outcome: h.outcome, finishedAt: h.finishedAt, durationMs: h.durationMs })),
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
export function addTicket(state, { sessionId, summary = '', priority = 'normal', grade = 'ordinary', afterSessionId = null, now = Date.now() } = {}) {
  const sid = String(sessionId ?? '').trim()
  if (sid === '') return { ok: false, code: 'invalid', message: '缺少会话 ID' }

  const existing = findBySession(state, sid)
  if (existing) {
    const isActive = state.active === existing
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
    const ri = state.reserved.findIndex((r) => r.sessionId === sid)
    if (ri >= 0) ticket = state.reserved.splice(ri, 1)[0].ticket
  }
  if (ticket === '') {
    state.seq += 1
    ticket = ticketLabel(state.seq)
  }
  const entry = {
    ticket,
    sessionId: sid,
    summary: clampText(summary, 80),
    priority: normalizePriority(priority),
    grade: normalizeGrade(grade),
    enqueuedAt: now,
    afterSessionId: null,
    gate: false,
    freezeArmed: false,
  }

  if (entry.priority === 'green') {
    insertWaitingFront(state, entry)
  } else if (entry.priority === 'priority') {
    insertWaitingBack(state, entry)
  } else if (after !== null) {
    // “排在 X 后面”是把 X 当作前置等待对象，不再手工插到 X 紧后面去压过同档更早的号：
    // 新号本就拿到更靠后的票号，按票号排位；X 还在队列里时，自然排在 X 之后。
    // X 不在队列里（外部会话 / 正在运行但尚未入场）时记外部门控，等它闲下来才轮到本号。
    const targetInQueue = (state.active && state.active.sessionId === after) || state.waiting.some((t) => t.sessionId === after)
    if (!targetInQueue) {
      entry.afterSessionId = after
      entry.gate = true
    }
    insertWaitingBack(state, entry)
  } else {
    insertWaitingBack(state, entry)
  }

  const ahead = aheadCount(state, ticket)
  return { ok: true, ticket, position: ahead + 1, ahead, total: totalTickets(state), gate: entry.gate, afterSessionId: entry.afterSessionId }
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
  if (state.active && state.active.sessionId === sid) {
    const a = state.active
    const nextGrade = grade === undefined ? normalizeGrade(a.grade) : normalizeGrade(grade)
    if (ticketRank({ priority: 'green', grade: nextGrade }) <= ticketRank(a)) {
      return { ok: false, code: 'already_running', ticket: a.ticket, message: `当前会话已经在运行${levelLabel(a.priority, a.grade)}（${a.ticket}），无需再挂急诊` }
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
      const ri = state.reserved.findIndex((r) => r.sessionId === sid)
      if (ri >= 0) ticket = state.reserved.splice(ri, 1)[0].ticket
    }
    if (ticket === '') {
      state.seq += 1
      ticket = ticketLabel(state.seq)
    }
    entry = {
      ticket,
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
  const preemptTicket = state.active && state.active.status !== 'preempted' ? state.active.ticket : null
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
  if (state.active && state.active.sessionId === sid) {
    const a = state.active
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
      const ri = state.reserved.findIndex((r) => r.sessionId === sid)
      if (ri >= 0) ticket = state.reserved.splice(ri, 1)[0].ticket
    }
    if (ticket === '') {
      state.seq += 1
      ticket = ticketLabel(state.seq)
    }
    entry = {
      ticket,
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
  const preemptTicket = state.active && state.active.status !== 'preempted' ? state.active.ticket : null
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

/** 把正在跑但被暂挂（active.status==='preempted' 且已闲）的号移回等待队列（自己档位的队首）。 */
export function parkPreemptedActive(state, now = Date.now(), reason = 'green') {
  const a = state.active
  if (!a || a.status !== 'preempted') return null
  const entry = {
    ticket: a.ticket,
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
  state.active = null
  return entry
}

/** 完成 active：写入历史并清空 active 槽位。 */
export function finishActive(state, { outcome = 'completed', error = null, now = Date.now() } = {}) {
  const a = state.active
  if (!a) return null
  const row = {
    ticket: a.ticket,
    sessionId: a.sessionId,
    summary: a.summary,
    priority: a.priority,
    grade: normalizeGrade(a.grade),
    startedAt: a.startedAt,
    finishedAt: now,
    durationMs: Math.max(0, now - a.startedAt),
    outcome: ['completed', 'cancelled', 'error'].includes(outcome) ? outcome : 'completed',
  }
  if (typeof error === 'string' && error !== '') row.error = clampText(error, 200)
  state.history.push(row)
  if (state.history.length > 100) state.history = state.history.slice(-100)
  state.active = null
  return row
}

/** 把 waiting[0] 取出来变成 active（calling）。返回新的 active 条目。 */
export function takeNextAsActive(state, now = Date.now()) {
  const next = state.waiting.shift()
  if (!next) return null
  const { paused, pausedAt, pausedReason, nearNotified, ...rest } = next
  const active = { ...rest, gate: false, afterSessionId: null, freezeArmed: false, status: 'calling', startedAt: now, calledAt: now, observedRunning: false, green: next.priority === 'green' }
  if (paused) {
    active.resumedFromPause = true
    active.resumeReason = ['green', 'priority', 'grade', 'restart', 'preempted'].includes(pausedReason) ? pausedReason : 'preempted'
  }
  state.active = active
  return active
}
