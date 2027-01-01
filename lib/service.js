/**
 * lib/service.js —— 排号叫号调度核心。
 *
 * 思路（医院叫号）：
 *   - 每个会话取一个号（A001、A002…），排进同一队列；同一时刻只允许一个号“占窗口”运行。
 *   - 用户说“排队 + 上一个会话ID” → join()：排到那个会话对应号的后面；那个会话不在队列里时
 *     记为外部门控（gate），等它闲下来才轮到。
 *   - 轮到某号时，向该会话投递一条“到号”消息（sessionController.prompt，mode=queue），会话自己开始干活。
 *   - 怎么判断“上一个会话完全结束”？isSettled()：会话不是 live、不在 running、queue 空、
 *     pendingInput 空、没有 armed 的 active goal、且最后事件后静置 settleDelayMs 毫秒。宁可多等，不误判。
 *   - 等待中的会话被冻结（agent/pre-step 返回 {kind:'reject'}）：它不能自己跑，只能等叫号。
 *   - 急诊绿通：插到队首；若当前有号在跑，标记 active.status='preempted' 并 cancel 当前回合，
 *     立刻把它暂挂到等待队列（排在绿通后面，不必等它慢慢收尾），绿通跑完再恢复执行。
 *   - 队头号如果本来就在运行（典型：在正在运行的会话里发起绿通），直接登记为“正在叫号运行中”，
 *     不能因为“有会话在跑”就把它挡在等待队列里（否则会出现“暂无运行中的号”且队列停摆）。
 */
import { EventEmitter } from 'node:events'
import { randomUUID } from 'node:crypto'
import {
  addTicket, promoteGreen, promotePriority, insertWaitingFront, insertWaitingBack, sortWaiting, removeFromWaiting, finishActive, takeNextAsActive,
  takeWaitingAsTempActive, restoreTempActive,
  findBySession, findByTicket, aheadCount, totalTickets, snapshot, averageSeconds, normalizeState,
  reserveTicket, releaseReservation, ticketLabel, nextTicket, resetTicketsForNewDay,
  normalizeGrade, ticketRank, levelLabel, gradeLabel, priorityLabel, parseTicketNumber,
  activesOf,
  lineOf, ticketLine, normalizeLine, LINE_OUTPATIENT, LINE_INPATIENT, LINE_LABELS,
} from './model.js'
import * as paths from './paths.js'
import { notify as defaultNotify } from './notify.js'
import { classifyTurnEnd, summarizeMessages, continuationPrompt, autoResumePrompt } from './recovery.js'
import { pickUnattendedAnswers, UNATTENDED_NOTE } from './unattended.js'
import { formatDuration } from './duration.js'

function abortAfter(ms) {
  const c = new AbortController()
  const t = setTimeout(() => c.abort(), ms)
  if (typeof t.unref === 'function') t.unref()
  return c.signal
}

function fmtDuration(ms) {
  const s = Math.max(0, Math.round(Number(ms || 0) / 1000))
  if (s < 60) return s + ' 秒'
  const m = Math.floor(s / 60)
  const r = s % 60
  return r === 0 ? m + ' 分钟' : m + ' 分 ' + r + ' 秒'
}

function shortId(id) {
  const s = String(id ?? '')
  return s.length > 22 ? s.slice(0, 8) + '…' + s.slice(-6) : s
}

/** 取条目等级（归一化）。 */
function gradeOf(entry) {
  return normalizeGrade(entry?.grade)
}

function normalizePriorityForRecovery(value) {
  return value === 'green' ? 'green' : value === 'priority' ? 'priority' : 'normal'
}

/** 复合档位：类别（急诊/插队/挂号）× 等级（特级/高级/普通）。 */
function rankOf(entry) {
  return ticketRank({ priority: entry?.priority, grade: gradeOf(entry) })
}

function entryLevel(entry) {
  return levelLabel(entry?.priority, entry?.grade, lineOf(entry))
}

/**
 * 号码输入归一：去空白、转大写；只写数字序号时可用 fallbackPrefix 补线路前缀；
 * 输出规范为「A/B + 至少三位数字」（A10 → A010）。无法识别或 0 号返回空串。
 */
function normalizeTicketInput(value, fallbackPrefix = '') {
  let text = String(value ?? '').trim().toUpperCase()
  if (text === '') return ''
  if (/^\d+$/.test(text)) {
    if (!fallbackPrefix) return ''
    text = fallbackPrefix + text
  }
  const m = /^([AB])0*(\d+)$/.exec(text)
  if (!m) return ''
  const n = Number(m[2])
  if (!Number.isSafeInteger(n) || n < 1) return ''
  return ticketLabel(n, m[1] === 'B' ? LINE_INPATIENT : LINE_OUTPATIENT)
}

function lineTag(entry) {
  const line = lineOf(entry)
  return line === LINE_INPATIENT ? '住院线（B 号）' : '门诊线（A 号）'
}

/** 抢占原因：绿通 → green；插队或挂号高等级 → grade/priority。 */
function preemptReasonFor(entry) {
  if (entry?.priority === 'green') return 'green'
  if (entry?.priority === 'priority') return 'priority'
  return 'grade'
}

function callText(active, wasPaused) {
  const withNote = (text) => `${text}\n${UNATTENDED_NOTE}`
  const line = lineOf(active)
  const lineNote = line === LINE_INPATIENT
    ? '\n本条是住院线（B 号），与门诊线相互独立、只占用住院坐诊位；住院号支持特级/高级/普通三档。'
    : ''
  // 新会话续跑（太长类中断后新建的会话）：把原任务与最后进展交接过去。
  if (active.continuation) return withNote(continuationPrompt(active))
  // 同会话自动续跑（其他异常中断后插件自己重新挂的号）。
  if (active.autoResume === true && !wasPaused) return withNote(autoResumePrompt(active))
  const summary = active.summary && active.summary.trim() !== '' ? active.summary.trim() : '（排队时没有填写任务说明）'
  const level = entryLevel(active)
  // 临时出诊：由原坐诊医生之外的“临时医生”临时接手一个等待中的号；做完即结束，不占坐诊位。
  if (active.tempDoctor === true) {
    return withNote([
      `【排号叫号 · 临时出诊】${active.ticket} 号（${level}）请立即开始。`,
      `你本来在排队等待，现在有一位临时医生临时接手，先来执行你登记的任务。`,
      `这是临时出诊：不占原来的坐诊位，原来的排队顺序与坐诊医生保持不变；你完成后本次临时出诊就结束，不会再补位。`,
      `任务：${summary}`,
      `请直接开始执行；完成后正常结束即可。`,
    ].join('\n') + lineNote)
  }
  // 用户点「继续推进」把暂停/等待中的号提前叫到：用专门的推进提示词。
  if (active.manualAdvance === true && !wasPaused) {
    const lines = [
      `【排号叫号 · 继续推进】${active.ticket} 号（${level}）。`,
      '用户要求你立即继续推进之前没有做完的任务。',
    ]
    if (active.autoResume === true) lines.push(`本会话上一次运行因「${active.interruptLabel || '中断'}」没有完成，任务还需要继续。`)
    lines.push('先检查当前状态（文件、命令输出、待办），从中断处继续；已经完成的不要重复，不能确认的地方先用工具核实。完成后正常结束即可，下一个排队会话会自动叫号。')
    lines.push(`任务：${summary}`)
    return withNote(lines.join('\n') + lineNote)
  }
  if (wasPaused) {
    const reason = active.resumeReason ?? 'preempted'
    if (reason === 'restart') {
      return withNote([
        `【排号叫号 · 重启续跑】${active.ticket} 号（${level}，原号码保留）恢复执行。`,
        `DSH 或插件刚刚重启过，你这个号之前已经被叫到、但还没完成；现在继续处理没做完的任务。`,
        `任务：${summary}`,
      ].join('\n') + lineNote)
    }
    if (reason === 'priority') {
      return withNote([
        `【排号叫号 · 恢复】${active.ticket} 号（${level}）恢复执行。`,
        `优先插队已经结束，请继续你刚才被暂挂前没有完成的任务；如果已经做完，直接简短说明并正常结束即可。`,
        `任务：${summary}`,
      ].join('\n'))
    }
    if (reason === 'grade') {
      return withNote([
        `【排号叫号 · 恢复】${active.ticket} 号（${level}）恢复执行。`,
        `比你等级更高的号已经结束，请继续你刚才被暂挂前没有完成的任务；如果已经做完，直接简短说明并正常结束即可。`,
        `任务：${summary}`,
      ].join('\n'))
    }
    return withNote([
      `【排号叫号 · 恢复】${active.ticket} 号（${level}）恢复执行。`,
      `绿通插队已经结束，请继续你刚才被暂挂前没有完成的任务；如果已经做完，直接简短说明并正常结束即可。`,
      `任务：${summary}`,
    ].join('\n'))
  }
  if (active.renumberedFrom && active.renumberedFrom !== active.ticket) {
    return withNote([
      `【排号叫号 · 改号后重新叫号】${active.ticket} 号（${level}）请继续。`,
      `你之前以 ${active.renumberedFrom} 号运行，改号后已在本回合结束时暂停并重新排队；现在重新叫到，请继续执行排队时登记的任务。`,
      `任务：${summary}`,
      `请直接开始执行；完成后正常结束即可，下一个排队会话会自动叫号。`,
    ].join('\n') + lineNote)
  }
  return withNote([
    `【排号叫号 · 到号】${active.ticket} 号（${level}）请开始。`,
    `前一个会话已经结束，现在轮到本会话执行排队时登记的任务。`,
    `任务：${summary}`,
    `请直接开始执行；完成后正常结束即可，下一个排队会话会自动叫号。`,
  ].join('\n') + lineNote)
}

export function createQueueService(ctx, options = {}) {
  const store = options.store ?? {
    loadState: () => paths.loadState(),
    saveState: (s) => paths.saveState(s),
    loadConfig: () => paths.loadConfig(),
    saveConfig: (c) => paths.saveConfig(c),
  }
  const notifier = options.notifier ?? ((cfg, kind, vars) => defaultNotify(cfg, kind, vars))
  const emitter = new EventEmitter()
  emitter.setMaxListeners(50)

  let state = normalizeState(store.loadState())
  let config = store.loadConfig()
  const actives = () => activesOf(state)
  const runningActives = () => actives().filter((a) => a && a.status !== 'preempted')
  const doctorLimit = () => paths.normalizeDoctorCount(config?.doctorCount, 1)
  const inpatientLimit = () => paths.normalizeDoctorCount(config?.inpatientDoctorCount, 1)
  const limitFor = (line) => (normalizeLine(line) === LINE_INPATIENT ? inpatientLimit() : doctorLimit())
  // 坐诊位占用：临时出诊号（tempDoctor:true）不占坐诊位，不计入满员判断，也不能被抢占。
  const runningActivesOf = (line) => runningActives().filter((a) => a.tempDoctor !== true && lineOf(a) === normalizeLine(line))
  const snap = (now = Date.now()) => snapshot(state, now, { doctorCount: doctorLimit(), inpatientDoctorCount: inpatientLimit() })
  const running = new Map()
  const lastEventAt = new Map()
  // 自动续跑相关（不落盘，重启后重新计）：
  const suppressedAuto = new Map()   // sid -> 到期时间戳：我们自己触发的中止不计为「中断」
  const autoAttempts = new Map()     // chainKey -> { count, lastAt }：一条任务链自动续跑次数
  const chainOf = new Map()          // 新会话 sid -> 原任务链 key
  const overflowHandled = new Set()  // 已经为它新建过续跑会话的原会话 sid

  let disposed = false
  let startupReconciled = false
  let debounceTimer = null
  let tickTimer = null
  let tail = Promise.resolve()
  // 叫号投递失败的重试计数（按会话 id，不落盘）：重启/加载期 sessionController 半就绪时
  // prompt 可能抛错或未被接受，此时票必须保留重试，不能像以前那样直接标 error 清空整个队列。
  const callRetries = new Map()
  const CALL_RETRY_MAX = 6
  const CALL_RETRY_DELAYS = [1500, 3000, 6000, 12000, 24000, 30000]
  let runtimeWaitMs = 400
  let readinessLogged = false
  const continuationRetries = new Map()
  /** 只有「服务没就绪 / 暂时投递不进去」类错误才退避重试；会话真不存在这类永久错误立即记 error 跳过。 */
  const isTransientCallError = (message) => /不可用|未被接受|未就绪|not ready|not registered|starting|正在启动|timeout|timed out|abort|interrupt|busy|忙|cooldown|稍后重试|ECONNRESET|ECONNREFUSED|socket hang up/i.test(String(message ?? ''))

  const log = (...args) => {
    const line = args.map((a) => (typeof a === 'string' ? a : JSON.stringify(a))).join(' ')
    paths.appendLog(line)
  }

  const getService = (name) => {
    try {
      if (typeof ctx.get === 'function') return ctx.get(name)
      return ctx[name]
    } catch {
      return undefined
    }
  }
  const controller = () => getService('sessionController')
  const agentsService = () => getService('agents')
  const goalsService = () => getService('goals')
  const subagentsService = () => getService('subagents')
  const jobsService = () => getService('jobs')
  const sessionsService = () => getService('sessions')
  const presetsService = () => getService('agentPresets')

  const cleanSummary = (value) => String(value ?? '').replace(/\s+/g, ' ').trim().slice(0, 80)
  /** 从 actives 里精确摘掉一个号（对象 / sessionId / ticket），返回被摘掉的 active。 */
  const removeActive = (target) => {
    const list = actives()
    let i = -1
    if (target && typeof target === 'object') i = list.indexOf(target)
    else if (typeof target === 'string') i = list.findIndex((a) => a && (a.sessionId === target || a.ticket === target))
    if (i < 0) return null
    return list.splice(i, 1)[0]
  }
  const findActive = ({ sessionId = null, ticket = null } = {}) =>
    actives().find((a) => a && ((sessionId !== null && a.sessionId === sessionId) || (ticket !== null && a.ticket === ticket))) ?? null

  // ── 停诊 / 恢复出诊 / 改诊辅助 ───────────────────────────────────────
  const clinicClosed = () => state.clinic?.closed === true
  const suspendedList = () => (Array.isArray(state?.clinic?.suspended) ? state.clinic.suspended : [])
  const findSuspended = ({ ticket = null, sessionId = null } = {}) =>
    suspendedList().find((t) => (ticket !== null && t.ticket === ticket) || (sessionId !== null && t.sessionId === sessionId)) ?? null
  const clinicReject = (label) => ({ ok: false, code: 'clinic_closed', message: `当前停诊中，暂不受理${label}；请先说“恢复出诊”。` })

  function pushMove(type, { from = '', to = '', line = null, sessionId, summary, priority, grade, wasActive = false, at = Date.now() }) {
    if (!Array.isArray(state.moves)) state.moves = []
    const moveLine = normalizeLine(line ?? ticketLine(to) ?? ticketLine(from) ?? LINE_OUTPATIENT)
    state.moves.push({
      type,
      at,
      line: moveLine,
      sessionId: String(sessionId ?? ''),
      summary: cleanSummary(summary),
      priority: moveLine === LINE_INPATIENT ? 'normal' : (priority === 'green' ? 'green' : priority === 'priority' ? 'priority' : 'normal'),
      grade: normalizeGrade(grade),
      from,
      to,
      wasActive: wasActive === true,
    })
    if (state.moves.length > 200) state.moves = state.moves.slice(-200)
  }

  /** 把等待/暂挂条目转成停诊名单条目：保留续跑交接包，清掉旧暂挂/门控状态。 */
  function makeSuspended(entry, now = Date.now()) {
    const item = {
      ticket: entry.ticket,
      line: lineOf(entry),
      sessionId: entry.sessionId,
      summary: entry.summary,
      priority: lineOf(entry) === LINE_INPATIENT ? 'normal' : (entry.priority === 'green' ? 'green' : entry.priority === 'priority' ? 'priority' : 'normal'),
      grade: gradeOf(entry),
      enqueuedAt: entry.enqueuedAt ?? entry.startedAt ?? now,
      suspendedAt: now,
    }
    if (entry.autoResume === true) {
      item.autoResume = true
      item.interruptLabel = entry.interruptLabel
    }
    if (entry.continuation) item.continuation = { ...entry.continuation }
    return item
  }

  /** 恢复出诊时重新发号：保留原类别/等级与续跑交接包，作为全新等待条目排入。 */
  function reissuedEntry(item, ticket, now) {
    const entry = {
      ticket,
      line: lineOf(item),
      sessionId: item.sessionId,
      summary: item.summary,
      priority: lineOf(item) === LINE_INPATIENT ? 'normal' : (item.priority === 'green' ? 'green' : item.priority === 'priority' ? 'priority' : 'normal'),
      grade: gradeOf(item),
      enqueuedAt: now,
      afterSessionId: null,
      gate: false,
      freezeArmed: true,
      reopenedFrom: item.ticket,
    }
    if (item.autoResume === true) {
      entry.autoResume = true
      entry.interruptLabel = item.interruptLabel
    }
    if (item.continuation) entry.continuation = { ...item.continuation }
    return entry
  }

  function persist() {
    try {
      store.saveState(state)
    } catch (error) {
      log('saveState failed:', String(error?.message || error))
    }
  }

  function emitChanged() {
    try {
      emitter.emit('changed', snap())
    } catch {
      /* 监听方出错不影响调度 */
    }
  }

  function safeNotify(kind, vars) {
    if (config.notifyEnabled === false) return
    if (config.notifyTriggers && config.notifyTriggers[kind] === false) return
    try {
      const p = notifier(config, kind, vars)
      if (p && typeof p.catch === 'function') p.catch((error) => log('notify failed:', kind, String(error?.message || error)))
    } catch (error) {
      log('notify threw:', kind, String(error?.message || error))
    }
  }

  function serial(fn) {
    const p = tail.then(fn, fn)
    tail = p.catch(() => {})
    return p
  }

  function evaluate() {
    return serial(async () => {
      try {
        await pump()
      } catch (error) {
        log('pump error:', String(error?.stack || error))
      }
    })
  }

  function schedule(delay = 150) {
    if (disposed) return
    if (debounceTimer) clearTimeout(debounceTimer)
    debounceTimer = setTimeout(() => {
      debounceTimer = null
      void evaluate()
    }, Math.max(10, delay))
    if (typeof debounceTimer.unref === 'function') debounceTimer.unref()
  }

  /** 运行时是否就绪：sessionController 与 agents 都已注册（DSH 重启后插件往往先于它们加载）。 */
  function runtimeReady() {
    const c = controller()
    const a = agentsService()
    return !!(c && typeof c.prompt === 'function' && typeof c.state === 'function'
      && a && typeof a.get === 'function' && typeof a.list === 'function')
  }

  /** 过零点号码重置：每次调度/取号前调用（幂等）。返回重置信息或 null。 */
  function rollDay() {
    let change = null
    try {
      change = resetTicketsForNewDay(state, Date.now())
    } catch (error) {
      log('rollDay failed:', String(error?.message || error))
      return null
    }
    if (!change) return null
    callRetries.clear()
    persist()
    emitChanged()
    if (change.changes.length > 0) {
      log(`ticket reset ${change.previousDay || '(new)'} -> ${change.day}: ` + change.changes.map((c) => `${c.from}->${c.to}`).join(' '))
    } else if (change.previousDay) {
      log(`ticket reset ${change.previousDay} -> ${change.day}: queue empty`)
    }
    return change
  }

  // ── 状态判定 ────────────────────────────────────────────────────────

  /** 顶层会话（用户对话）；子智能体会话不算占号、不阻塞叫号。 */
  function isTopLevelSession(sid) {
    try {
      const ss = sessionsService()
      if (!ss || typeof ss.get !== 'function') return true
      const header = ss.get(sid)?.header
      if (!header) return true
      if (header.origin === 'subagent') return false
      if (Number(header.delegationDepth ?? 0) > 0) return false
      return true
    } catch {
      return true
    }
  }

  async function isSessionLiveRunning(sid) {
    try {
      const c = controller()
      if (!c || typeof c.state !== 'function') return running.get(sid) === true
      const st = await c.state({ sessionId: sid }, abortAfter(1500))
      const r = st?.running === true
      running.set(sid, r)
      return r
    } catch {
      return running.get(sid) === true
    }
  }

  /** 当前正在运行的顶层会话 id 列表（含本会话自己）。 */
  async function listRunningTopLevel() {
    const ids = new Set()
    try {
      const a = agentsService()
      if (a && typeof a.list === 'function') {
        for (const ag of a.list()) {
          if (ag && ag.id) ids.add(ag.id)
        }
      }
    } catch { /* ignore */ }
    for (const [id, r] of running) {
      if (r === true) ids.add(id)
    }
    const out = []
    for (const id of ids) {
      if (!isTopLevelSession(id)) continue
      if (await isSessionLiveRunning(id)) out.push(id)
    }
    return out
  }

  /** 给“正在运行但还没进队列”的顶层会话占位发号（已有号的不重复发）。返回是否有变化。 */
  async function reserveRunningSessions(now = Date.now()) {
    let changed = false
    const ids = await listRunningTopLevel()
    for (const id of ids) {
      if (findBySession(state, id)) continue
      const r = reserveTicket(state, { sessionId: id, now })
      if (r?.created) {
        changed = true
        log(`reserve ${r.ticket} -> ${id} (running)`)
      }
    }
    return changed
  }

  /** 释放已经闲下来的占位号（会话结束/不再运行）。 */
  async function reconcileReservations() {
    if (!Array.isArray(state.reserved) || state.reserved.length === 0) return false
    let changed = false
    const keep = []
    for (const r of state.reserved) {
      if (findBySession(state, r.sessionId)) {
        changed = true
        continue
      }
      let stillRunning = false
      let known = false
      try {
        const a = agentsService()
        const live = a && typeof a.get === 'function' ? a.get(r.sessionId) : undefined
        if (!live) {
          stillRunning = false
          known = true
        } else {
          const c = controller()
          if (c && typeof c.state === 'function') {
            const st = await c.state({ sessionId: r.sessionId }, abortAfter(1500))
            stillRunning = st?.running === true
            running.set(r.sessionId, stillRunning)
            known = true
          }
        }
      } catch {
        known = false
      }
      if (known && !stillRunning) {
        changed = true
        log(`release reserved ${r.ticket} <- ${r.sessionId} (idle)`)
        continue
      }
      keep.push(r)
    }
    if (changed) {
      state.reserved = keep
      persist()
      emitChanged()
    }
    return changed
  }

  /** 全局门控：找任意一个正在运行的顶层会话（可排除一个或多个；多坐诊位时排除已在 active 里的会话）。 */
  async function findRunningSession(exceptIds = null) {
    const skip = new Set(Array.isArray(exceptIds) ? exceptIds : (exceptIds ? [exceptIds] : []))
    const ids = await listRunningTopLevel()
    for (const id of ids) {
      if (skip.has(id)) continue
      return id
    }
    return null
  }

  function consumeReservedTicket(sid) {
    if (!Array.isArray(state.reserved)) return ''
    const ri = state.reserved.findIndex((r) => r.sessionId === sid)
    if (ri < 0) return ''
    return state.reserved.splice(ri, 1)[0].ticket
  }

  /**
   * 重启/重载恢复：若 active 的会话已经不在了（或已不再运行），把 active 放回等待队首
   * 并标 paused（restart）。号码不变、不重排；叫到它时投递“重启续跑”消息。
   * 如果插件只是热重载、会话还在跑，则保持 active 不动。
   */
  async function reconcileOnStartup() {
    let changed = false
    for (const a of [...actives()]) {
      if (!a || a.status === 'preempted') continue
      let liveRunning = false
      try {
        const agents = agentsService()
        const live = agents && typeof agents.get === 'function' ? agents.get(a.sessionId) : undefined
        if (live) {
          const c = controller()
          if (c && typeof c.state === 'function') {
            const st = await c.state({ sessionId: a.sessionId }, abortAfter(2000))
            liveRunning = st?.running === true
          }
        }
      } catch {
        liveRunning = false
      }
      if (liveRunning) continue
      const now = Date.now()
      if (a.holdAfterTurn === true && !clinicClosed()) {
        // 重启前已点「暂停出诊」的运行号：保留原号转入暂停出诊状态，不自动续跑。
        const heldEntry = {
          ticket: a.ticket,
          line: lineOf(a),
          sessionId: a.sessionId,
          summary: a.summary,
          priority: a.priority,
          grade: gradeOf(a),
          enqueuedAt: a.enqueuedAt ?? a.startedAt,
          afterSessionId: null,
          gate: false,
          freezeArmed: true,
          held: true,
          heldAt: now,
          heldFromRunning: true,
        }
        if (a.autoResume === true) {
          heldEntry.autoResume = true
          heldEntry.interruptLabel = a.interruptLabel
        }
        if (a.continuation) heldEntry.continuation = { ...a.continuation }
        removeActive(a)
        state.waiting.push(heldEntry)
        sortWaiting(state)
        changed = true
        log(`startup: holdAfterTurn ${heldEntry.ticket} -> held in waiting queue (${heldEntry.sessionId})`)
        continue
      }
      if (clinicClosed()) {
        const item = makeSuspended({ ...a, grade: gradeOf(a) }, now)
        if (!findSuspended({ ticket: item.ticket, sessionId: item.sessionId })) state.clinic.suspended.push(item)
        removeActive(a)
        pushMove('suspend', { from: item.ticket, sessionId: item.sessionId, summary: item.summary, priority: item.priority, grade: item.grade, wasActive: true, at: now })
        changed = true
        log(`startup: clinic closed, active ${item.ticket} -> suspended list (${item.sessionId})`)
        continue
      }
      const entry = {
        ticket: a.ticket,
        line: lineOf(a),
        sessionId: a.sessionId,
        summary: a.summary,
        priority: a.priority,
        grade: gradeOf(a),
        enqueuedAt: a.enqueuedAt ?? a.startedAt,
        afterSessionId: null,
        gate: false,
        freezeArmed: true,
        paused: true,
        pausedAt: Date.now(),
        pausedReason: 'restart',
      }
      if (a.autoResume === true) {
        entry.autoResume = true
        entry.interruptLabel = a.interruptLabel
      }
      if (a.continuation) entry.continuation = a.continuation
      if (a.tempDoctor === true) {
        // 临时出诊号重启后回落到普通等待队列的原有档位，不插到队首抢占正式排队的位置。
        delete entry.paused
        delete entry.pausedAt
        delete entry.pausedReason
        state.waiting.push(entry)
        sortWaiting(state)
        log(`startup: temp ${entry.ticket} returned to waiting queue (${entry.sessionId})`)
      } else {
        insertWaitingFront(state, entry)
      }
      removeActive(a)
      changed = true
      log(`startup: restart resume queued ${entry.ticket} -> ${entry.sessionId}`)
    }
    if (changed) {
      persist()
      emitChanged()
    }
  }

  async function isSettled(sessionId) {
    try {
      const agents = agentsService()
      if (!agents || typeof agents.get !== 'function') return true
      const live = agents.get(sessionId)
      if (!live) return true
      if (running.get(sessionId) === true) return false
      const c = controller()
      if (!c || typeof c.state !== 'function') return false
      let st
      try {
        st = await c.state({ sessionId }, abortAfter(4000))
      } catch {
        return false
      }
      if (st?.running === true) {
        running.set(sessionId, true)
        return false
      }
      if (Array.isArray(st?.queue) && st.queue.length > 0) return false
      if (Array.isArray(st?.pendingInput) && st.pendingInput.length > 0) return false
      try {
        const g = goalsService()
        if (g && typeof g.get === 'function') {
          const view = g.get(live)
          if (view && view.phase === 'active' && view.activation === 'armed') return false
        }
      } catch {
        /* goals 服务不可用就不作为门控条件 */
      }
      // 子智能体还跑着 → 不算结束
      try {
        const sa = subagentsService()
        if (sa && typeof sa.listDescendants === 'function') {
          const list = await sa.listDescendants(sessionId, abortAfter(2500))
          if (Array.isArray(list) && list.some((d) => d && d.kind === 'child' && d.activity === 'running')) return false
        }
      } catch {
        /* 服务不可用就不作为门控条件 */
      }
      // 本会话名下还有后台 job 在跑/在停 → 不算结束
      try {
        const js = jobsService()
        if (js && typeof js.list === 'function') {
          const list = js.list(sessionId)
          if (Array.isArray(list) && list.some((j) => j && j.owner === sessionId && (j.status === 'running' || j.status === 'stopping'))) return false
        }
      } catch {
        /* 同上 */
      }
      const last = lastEventAt.get(sessionId) ?? 0
      const elapsed = Date.now() - last
      if (elapsed < config.settleDelayMs) {
        schedule(config.settleDelayMs - elapsed + 60)
        return false
      }
      return true
    } catch (error) {
      log('isSettled error:', String(error?.message || error))
      return false
    }
  }

  function maybeNearNotify() {
    const threshold = config.nearThreshold
    if (!Number.isFinite(threshold) || threshold < 1) return
    let touched = false
    for (let i = 0; i < state.waiting.length; i += 1) {
      const t = state.waiting[i]
      if (t.paused || t.held === true || t.priority === 'green' || t.nearNotified === true) continue
      const ahead = aheadCount(state, t.ticket)
      if (ahead >= 1 && ahead <= threshold) {
        t.nearNotified = true
        touched = true
        safeNotify('near', { ticket: t.ticket, sessionId: t.sessionId, summary: t.summary, ahead })
      } else if (ahead > threshold && t.nearNotified === true) {
        // 前面又插了绿通/有人回来，位置变远：允许以后再提醒一次
        t.nearNotified = false
        touched = true
      }
    }
    if (touched) persist()
  }

  function estimateSeconds(ahead) {
    if (ahead <= 0) return 0
    const avg = averageSeconds(state, config.avgDefaultSeconds)
    return Math.max(1, Math.round(ahead * avg))
  }

  // ── 调度主循环 ──────────────────────────────────────────────────────

  /**
   * 把「本轮结束后暂停出诊」的 active 转入等待队列并保持暂停（held）：
   * 保留原号、排在本线路最后、不占坐诊位也不被叫号，直到「恢复出诊 / 继续推进」。
   */
  function parkActiveAsHeld(a, extra = {}) {
    if (!a || !actives().includes(a)) return null
    const now = Date.now()
    const entry = {
      ticket: a.ticket,
      line: lineOf(a),
      sessionId: a.sessionId,
      summary: a.summary,
      priority: a.priority,
      grade: gradeOf(a),
      enqueuedAt: a.enqueuedAt ?? a.startedAt,
      afterSessionId: null,
      gate: false,
      freezeArmed: true,
      held: true,
      heldAt: now,
      heldFromRunning: true,
    }
    if (a.autoResume === true || extra.autoResume === true) {
      entry.autoResume = true
      entry.interruptLabel = extra.interruptLabel || a.interruptLabel || ''
    }
    if (a.continuation) entry.continuation = { ...a.continuation }
    removeActive(a)
    state.waiting.push(entry)
    sortWaiting(state)
    return entry
  }

  async function checkActive(target = null) {
    const a = target ?? actives()[0]
    if (!a || !actives().includes(a)) return true
    if (a.status === 'preempted') {
      // 绿通抢占后立刻暂挂：不能等被抢占会话把回合/目标轮次收尾完，否则它收尾多久、
      // 队列就显示“暂无运行中的号”多久，后面的号全部停摆（2026-12-28 线上问题）。
      const reason = ['green', 'priority', 'grade'].includes(a.preemptedBy) ? a.preemptedBy : 'green'
      const parked = parkPreemptedActiveSafe(a.sessionId, reason)
      if (parked) {
        if (clinicClosed()) {
          log(`checkActive: clinic closed, preempted ${parked.ticket} -> suspended list`)
          pushMove('suspend', { from: parked.ticket, sessionId: parked.sessionId, summary: parked.summary, priority: parked.priority, grade: parked.grade, wasActive: true })
        } else {
          safeNotify('paused', {
            ticket: parked.ticket, sessionId: parked.sessionId, summary: parked.summary,
            resume: true, ahead: aheadCount(state, parked.ticket),
            reason: ['green', 'priority', 'grade'].includes(parked.pausedReason) ? parked.pausedReason : 'green',
            grade: gradeOf(parked), level: entryLevel(parked),
          })
        }
      }
      persist()
      emitChanged()
      return true
    }
    const settled = await isSettled(a.sessionId)
    if (!settled) return false
    if (a.status === 'calling' && Date.now() - a.startedAt < 700 && a.observedRunning !== true) {
      schedule(700 - (Date.now() - a.startedAt) + 30)
      return false
    }
    // 运行中被点了「暂停出诊」：不打断回合，等本轮结束（settled）后保留原号转入暂停出诊状态。
    if (a.holdAfterTurn === true) {
      const parked = parkActiveAsHeld(a)
      persist()
      emitChanged()
      if (parked) {
        log(`checkActive: ${parked.ticket} (${parked.sessionId}) holdAfterTurn -> held in waiting queue (kept ticket)`)
        safeNotify('paused', { ticket: parked.ticket, sessionId: parked.sessionId, summary: parked.summary, resume: false, ahead: aheadCount(state, parked.ticket), reason: 'hold', grade: gradeOf(parked), level: entryLevel(parked) })
      }
      schedule(20)
      return true
    }
    const row = finishActive(state, { outcome: 'completed', sessionId: a.sessionId, ticket: a.ticket })
    persist()
    emitChanged()
    if (row) {
      safeNotify('done', { ticket: row.ticket, line: lineOf(row), lineName: LINE_LABELS[lineOf(row)], sessionId: row.sessionId, summary: row.summary, nextTicket: state.waiting.find((t) => lineOf(t) === lineOf(row) && t.held !== true)?.ticket ?? null })
    }
    maybeNearNotify()
    return true
  }

  function parkPreemptedActiveSafe(sessionId, reason = 'green') {
    const a = findActive({ sessionId })
    if (!a || a.status !== 'preempted') return null
    const base = {
      ticket: a.ticket,
      line: lineOf(a),
      sessionId: a.sessionId,
      summary: a.summary,
      priority: a.priority,
      grade: gradeOf(a),
      enqueuedAt: a.enqueuedAt ?? a.startedAt,
    }
    if (clinicClosed()) {
      const item = makeSuspended(base, Date.now())
      removeActive(a)
      state.clinic.suspended.push(item)
      return item
    }
    const entry = {
      ...base,
      afterSessionId: null,
      gate: false,
      freezeArmed: true,
      paused: true,
      pausedAt: Date.now(),
      pausedReason: ['green', 'priority', 'grade'].includes(reason) ? reason : 'green',
    }
    removeActive(a)
    insertWaitingFront(state, entry)
    return entry
  }

  /** 叫号投递失败时把 active 原样放回等待队首：号码不变、暂挂/续跑/交接标记都保留。 */
  function requeueActiveToWaitingFront(active, wasPaused) {
    const a = active && actives().includes(active) ? active : null
    if (!a || !active || a.ticket !== active.ticket || a.sessionId !== active.sessionId) return false
    const entry = {
      ticket: a.ticket,
      line: lineOf(a),
      sessionId: a.sessionId,
      summary: a.summary,
      priority: a.priority,
      grade: gradeOf(a),
      enqueuedAt: a.enqueuedAt ?? a.startedAt,
      afterSessionId: null,
      gate: false,
      freezeArmed: true,
    }
    if (wasPaused === true || a.resumedFromPause === true) {
      entry.paused = true
      entry.pausedAt = Date.now()
      entry.pausedReason = ['green', 'priority', 'grade', 'restart', 'preempted'].includes(a.resumeReason) ? a.resumeReason : 'preempted'
    }
    if (a.autoResume === true) {
      entry.autoResume = true
      entry.interruptLabel = a.interruptLabel
    }
    if (a.continuation) entry.continuation = { ...a.continuation }
    if (a.manualAdvance === true) entry.manualAdvance = true
    if (a.holdAfterTurn === true) {
      entry.held = true
      entry.heldAt = Date.now()
      entry.heldFromRunning = true
    }
    removeActive(a)
    insertWaitingFront(state, entry)
    return true
  }

  async function callNext(line = LINE_OUTPATIENT) {
    const ln = normalizeLine(line)
    const next = state.waiting.find((t) => lineOf(t) === ln && t.held !== true)
    if (!next) return 'idle'
    const wasPaused = next.paused === true
    const active = takeNextAsActive(state, Date.now(), ln)
    persist()
    emitChanged()
    const { ticket, sessionId } = active
    try {
      const c = controller()
      if (!c || typeof c.prompt !== 'function') throw new Error('sessionController.prompt 不可用')
      const value = await c.prompt(
        { requestId: 'queue-' + randomUUID(), sessionId, mode: 'queue', content: [{ type: 'text', text: callText(active, wasPaused) }] },
        abortAfter(15000),
      )
      if (!value || value.accepted !== true) throw new Error('prompt 未被接受')
    } catch (error) {
      const message = String(error?.message || error)
      // 极端情况：prompt 已经送达、会话其实开始在跑了，只是回执形状不对或超时——按成功处理，别把运行中的票回滚冻结。
      const actuallyRunning = await isSessionLiveRunning(sessionId)
      if (!actuallyRunning) {
        const count = callRetries.get(sessionId)?.count ?? 0
        if (isTransientCallError(message) && count < CALL_RETRY_MAX) {
          const retryNo = count + 1
          callRetries.set(sessionId, { count: retryNo, ticket })
          const delay = CALL_RETRY_DELAYS[Math.min(retryNo - 1, CALL_RETRY_DELAYS.length - 1)]
          const restored = requeueActiveToWaitingFront(active, wasPaused)
          persist()
          emitChanged()
          log(`call ${ticket} (${sessionId}) failed: ${message}; ticket kept in queue, retry ${retryNo}/${CALL_RETRY_MAX} in ${delay}ms${restored ? '' : ' (rollback skipped)'}`)
          schedule(delay)
          return 'stop'
        }
        callRetries.delete(sessionId)
        log(`call ${ticket} (${sessionId}) failed: ${message}; retries exhausted (${CALL_RETRY_MAX})`)
        const failed = takeFailedActiveError(ticket, message, sessionId)
        persist()
        emitChanged()
        if (failed) safeNotify('error', { ticket, sessionId, summary: active.summary, error: message })
        schedule(30)
        return 'continue'
      }
      log(`call ${ticket} (${sessionId}) reported failure (${message}) but session is running; treating as called`)
    }
    callRetries.delete(sessionId)
    log(`called ${ticket} -> ${sessionId}${wasPaused ? ' (resume)' : ''}`)
    const notifyVars = { ticket, sessionId, summary: active.summary, grade: gradeOf(active), level: entryLevel(active), line: ln, lineName: LINE_LABELS[ln] }
    if (!wasPaused) safeNotify('called', { ...notifyVars, total: totalTickets(state), lineTotal: totalTickets(state, ln) })
    else safeNotify('paused', { ...notifyVars, resume: true, ahead: 0, reason: active.resumeReason ?? 'green' })
    maybeNearNotify()
    return 'called'
  }

  function takeFailedActiveError(ticket, message, sessionId = null) {
    const a = findActive({ ticket })
    if (!a || a.ticket !== ticket || (sessionId !== null && a.sessionId !== sessionId)) return null
    const row = {
      ticket: a.ticket, line: lineOf(a), sessionId: a.sessionId, summary: a.summary, priority: a.priority, grade: gradeOf(a),
      startedAt: a.startedAt, finishedAt: Date.now(), durationMs: 0, outcome: 'error', error: message.slice(0, 200),
    }
    state.history.push(row)
    if (state.history.length > 100) state.history = state.history.slice(-100)
    removeActive(a)
    return row
  }

  async function pump() {
    if (disposed) return
    if (!config.enabled) return
    // 启动就绪门禁：DSH 重启后插件会先于 sessionController / agents 加载。此时若照常取票叫号，
    // 会把整队票逐个投递失败并标 error 清空（2026-12-28 线上问题）。没就绪就原样等，不动任何票。
    if (!runtimeReady()) {
      if (!readinessLogged) {
        readinessLogged = true
        log(`runtime not ready (sessionController/agents not registered yet); holding ${totalTickets(state)} ticket(s), will retry`)
      }
      const wait = runtimeWaitMs
      runtimeWaitMs = Math.min(5000, runtimeWaitMs * 2)
      schedule(wait)
      return
    }
    if (readinessLogged) {
      readinessLogged = false
      log('runtime ready; resuming queue')
    }
    runtimeWaitMs = 400
    rollDay()
    if (!startupReconciled) {
      startupReconciled = true
      try {
        await reconcileOnStartup()
      } catch (error) {
        log('startup reconcile error:', String(error?.message || error))
      }
    }
    try {
      await reconcileReservations()
    } catch (error) {
      log('reservation reconcile error:', String(error?.message || error))
    }
    for (let guard = 0; guard < 2000; guard += 1) {
      if (!config.enabled) return
      // 1) 逐个结算/推进当前所有坐诊位（已结束的收尾入历史、被抢占的暂挂回等待、还在跑的继续占位）。
      let anyProgressed = false
      for (const a of [...actives()]) {
        if (!actives().includes(a)) continue
        const progressed = await checkActive(a)
        if (progressed === true) anyProgressed = true
      }
      if (clinicClosed()) {
        if (actives().length === 0) return
        if (anyProgressed) continue
        return
      }
      if (anyProgressed) continue
      // 2) 两条线路各算各的坐诊位：门诊 A 线沿用 doctorCount，住院 B 线用 inpatientDoctorCount。
      //    有线路满员只跳过该线路；其它线路有空位照常补位，互不阻塞。
      let progressed = false
      for (const line of [LINE_OUTPATIENT, LINE_INPATIENT]) {
        if (runningActivesOf(line).length >= limitFor(line)) continue
        const next = state.waiting.find((t) => lineOf(t) === line && t.held !== true)
        if (!next) continue
        if (next.gate && next.afterSessionId) {
          const settled = await isSettled(next.afterSessionId)
          if (!settled) continue
          next.gate = false
          persist()
          emitChanged()
        }
        // 挂号动作发生在发起它的那个回合里（运行中会话调用 queue_join/green/priority 等）。
        // 那个回合只是“登记回合”，绝不能当成任务已经开始执行：否则模型回一句“已挂好，到号后核查”
        // 就结束回合，checkActive 会把它算成 completed，任务正文从未执行（2026-12-29 A043 线上问题）。
        // 所以这里不再把“会话本来就在运行”的队头号直接登记为运行中：等登记回合结束、会话 settle
        // 并冻结后，再由下面的 callNext 发【排号叫号·到号】消息，用新回合执行真正的任务。
        // 3) 外部门控：仍有不在任何线路 active 里的顶层会话在跑（用户手动开的会话 / 未纳管的会话），先不叫新号。
        const busySid = await findRunningSession(actives().map((a) => a.sessionId))
        if (busySid) {
          running.set(busySid, true)
          continue
        }
        const res = await callNext(line)
        if (res === 'called' || res === 'continue') { progressed = true; break }
        if (res === 'stop') return
      }
      if (!progressed) return
      continue
    }
  }

  // ── 对外动作 ────────────────────────────────────────────────────────

  /**
   * 临时出诊：从等待队列里挑一个号，让一位“临时医生”先把它跑掉。
   *   - 不动坐诊医生、不增加坐诊位（doctorCount 不变，正式号仍按 limitFor 限流）；
   *   - 该号从等待队列摘出并置为 active（tempDoctor:true），与正在运行的正式号同时运行；
   *   - 临时号跑完即入历史结束，不补位、不新增医生；其余等待号顺序与叫号规则保持不变。
   * 派发失败（会话不存在 / prompt 拒收）时回滚到它原来在等待队列中的位置。
   */
  async function tempCall({ ticket = null, sessionId = null } = {}) {
    const prep = await serial(async () => {
      rollDay()
      if (!config.enabled) return { ok: false, code: 'disabled', message: '排号叫号插件已停用' }
      if (clinicClosed()) return clinicReject('临时出诊')
      const rawTicket = typeof ticket === 'string' ? ticket.trim() : ''
      const rawSession = typeof sessionId === 'string' ? sessionId.trim() : ''
      if (rawTicket === '' && rawSession === '') return { ok: false, code: 'invalid', message: '请指定要临时出诊的号码（ticket）或会话 ID（sessionId）' }
      let tid = ''
      if (rawTicket !== '') {
        tid = normalizeTicketInput(rawTicket, 'A')
        if (tid === '') return { ok: false, code: 'invalid', message: `号码格式不对：${rawTicket}（示例：A005 或 B003）` }
        // 只写数字时默认按门诊 A 号；队列里没有该 A 号但存在同序号 B 号时自动认作 B 号。
        if (/^\d+$/.test(rawTicket) && !findByTicket(state, tid)) {
          const bCand = normalizeTicketInput(rawTicket, 'B')
          if (bCand && findByTicket(state, bCand)) tid = bCand
        }
      }
      const taken = takeWaitingAsTempActive(state, { ticket: tid !== '' ? tid : null, sessionId: tid === '' ? rawSession : null, now: Date.now() })
      if (taken.ok !== true) return taken
      persist()
      emitChanged()
      return { ok: true, active: taken.active, original: taken.original, index: taken.index }
    })
    if (prep.ok !== true) return prep
    const { active, original, index } = prep
    const calledTicket = active.ticket
    const calledSessionId = active.sessionId
    let delivered = false
    let lastError = 'unknown error'
    for (let attempt = 1; attempt <= 3 && !delivered; attempt += 1) {
      try {
        const c = controller()
        if (!c || typeof c.prompt !== 'function') throw new Error('sessionController.prompt 不可用')
        const value = await c.prompt(
          { requestId: 'queue-temp-' + randomUUID(), sessionId: calledSessionId, mode: 'queue', content: [{ type: 'text', text: callText(active, false) }] },
          abortAfter(15000),
        )
        if (!value || value.accepted !== true) throw new Error('prompt 未被接受')
        delivered = true
      } catch (error) {
        lastError = String(error?.message || error)
        // 与正式叫号一致：prompt 回执异常但会话其实已经在跑，按成功处理，不回滚。
        if (await isSessionLiveRunning(calledSessionId)) { delivered = true; break }
        if (!isTransientCallError(lastError) || attempt === 3) break
        log(`temp-call ${calledTicket} (${calledSessionId}) attempt ${attempt} failed: ${lastError}; retrying`)
        await new Promise((resolve) => { const t = setTimeout(resolve, 400 * attempt); if (typeof t.unref === 'function') t.unref() })
      }
    }
    if (!delivered) {
      const rolledBack = await serial(async () => {
        if (!actives().includes(active)) return false
        restoreTempActive(state, { active, original, index })
        persist()
        emitChanged()
        return true
      })
      log(`temp-call ${calledTicket} (${calledSessionId}) failed: ${lastError}; ${rolledBack ? `restored to waiting at index ${index}` : 'rollback skipped'}`)
      return { ok: false, code: 'dispatch_failed', ticket: calledTicket, message: `临时出诊派发失败：${lastError}${rolledBack ? `；${calledTicket} 号已放回原队列位置` : ''}` }
    }
    log(`temp-call ${calledTicket} -> ${calledSessionId} (doctor slots untouched)`)
    schedule(20)
    const s = snap()
    const ln = lineOf(active)
    const docs = ln === LINE_INPATIENT ? s.inpatient.doctors : s.doctors
    return {
      ok: true,
      ticket: calledTicket,
      line: ln,
      lineName: LINE_LABELS[ln],
      sessionId: calledSessionId,
      summary: active.summary,
      priority: active.priority,
      grade: gradeOf(active),
      level: entryLevel(active),
      tempDoctor: true,
      doctors: docs,
      message: `临时出诊：${calledTicket} 号（${entryLevel(active)}）已由临时医生接手开始运行；原坐诊位 ${docs.running}/${docs.limit} 与排队顺序保持不变，该号完成后本次临时出诊即结束，不补位。`,
    }
  }

  /**
   * 满员时给新来的高优先级号挑选被抢占的运行号：只在坐诊位满员且对应抢占开关打开、
   * 且新号复合档位严格高于某个运行号时，挑其中档位最低（同档取最早开始）的那一个。
   */
  function pickPreemptVictim(entry) {
    if (!entry) return null
    const line = lineOf(entry)
    const runningNow = runningActivesOf(line)
    if (runningNow.length < limitFor(line)) return null
    const enabled = line === LINE_INPATIENT ? config.preemptOnPriority : (entry.priority === 'green' ? config.preemptOnGreen : config.preemptOnPriority)
    if (!enabled) return null
    const incomingRank = rankOf(entry)
    const candidates = runningNow.filter((a) => rankOf(a) < incomingRank)
    if (candidates.length === 0) return null
    candidates.sort((a, b) => (rankOf(a) - rankOf(b)) || ((Number(a.startedAt) || 0) - (Number(b.startedAt) || 0)))
    return candidates[0]
  }

  /**
   * 标记当前 active 为被抢占并触发会话取消：暂停原会话、记下原因，
   * 真正的暂挂入队由 checkActive() → parkPreemptedActiveSafe() 完成。
   * @returns {{ticket:string,sessionId:string,summary:string,priority:string,grade:string,level:string,reason:string}|null}
   */
  function markPreempted(reason, target = null) {
    const runningNow = runningActives().filter((x) => x.tempDoctor !== true)
    const a = target && actives().includes(target) && target.status !== 'preempted' ? target : (runningNow[0] ?? null)
    if (!a) return null
    const normalized = ['green', 'priority', 'grade'].includes(reason) ? reason : 'green'
    const info = {
      ticket: a.ticket, sessionId: a.sessionId, summary: a.summary,
      priority: a.priority, grade: gradeOf(a), level: entryLevel(a), reason: normalized,
      line: lineOf(a), lineName: LINE_LABELS[lineOf(a)],
    }
    a.status = 'preempted'
    a.preemptedBy = normalized
    persist()
    suppressAuto(a.sessionId)
    try {
      const c = controller()
      if (c && typeof c.cancel === 'function') c.cancel({ sessionId: a.sessionId })
      else log('controller.cancel 不可用，无法抢占当前运行号')
    } catch (error) {
      log('cancel for preempt failed:', String(error?.message || error))
    }
    return info
  }

  async function join({ sessionId, afterSessionId = null, summary = '', priority = 'normal', grade = 'ordinary', line = LINE_OUTPATIENT } = {}) {
    return serial(async () => {
      const now = Date.now()
      const ln = normalizeLine(line)
      const effectivePriority = ln === LINE_INPATIENT ? 'normal' : priority
      rollDay()
      if (clinicClosed()) return clinicReject(ln === LINE_INPATIENT ? '挂住院号' : '挂号')
      // 占位发号：先给当前正在运行的会话（含自己）预留号，新来的号排在它们后面。
      if (ln === LINE_OUTPATIENT) {
        try {
          await reserveRunningSessions(now)
        } catch (error) {
          log('reserveRunningSessions failed:', String(error?.message || error))
        }
        if (!findBySession(state, sessionId)) reserveTicket(state, { sessionId, now })
      }
      const r = addTicket(state, { sessionId, summary, priority: effectivePriority, grade, afterSessionId, now: Date.now(), line: ln })
      if (r.ok !== true) return r
      const entry = findByTicket(state, r.ticket)
      resetAutoAttempts(sessionId)
      overflowHandled.delete(sessionId)
      persist()
      try {
        const c = controller()
        if (c && typeof c.state === 'function') {
          const st = await c.state({ sessionId }, abortAfter(2000))
          if (st?.running !== true) {
            const entry = findBySession(state, sessionId)
            if (entry && !actives().includes(entry)) {
              entry.freezeArmed = true
              persist()
            }
          }
        }
      } catch {
        /* 会话不存在等情况：仍保留号，等叫号时再报错 */
      }
      emitChanged()
      maybeNearNotify()
      // 高等级号入队：有空坐诊位不抢占；满员且比某个运行号档位更高时，按开关抢占最低档的那个（绿通走 preemptOnGreen，其余走 preemptOnPriority）。
      let preempt = null
      const joinVictim = entry && !actives().includes(entry) ? pickPreemptVictim(entry) : null
      if (joinVictim) preempt = markPreempted(preemptReasonFor(entry), joinVictim)
      if (priority !== 'green') {
        safeNotify('enqueued', {
          ticket: r.ticket, sessionId, summary,
          position: r.position, ahead: r.ahead, total: r.total,
          estimateSeconds: estimateSeconds(r.ahead),
          grade: entry ? gradeOf(entry) : normalizeGrade(grade),
          level: entry ? entryLevel(entry) : levelLabel(effectivePriority, grade, ln),
          line: ln, lineName: LINE_LABELS[ln], lineTotal: r.lineTotal,
        })
      }
      if (preempt) {
        safeNotify('paused', { ...preempt, resume: false })
        emitChanged()
      }
      schedule(20)
      return {
        ...r,
        grade: entry ? gradeOf(entry) : normalizeGrade(grade),
        level: entry ? entryLevel(entry) : levelLabel(effectivePriority, grade, ln),
        line: ln, lineName: LINE_LABELS[ln], lineTotal: r.lineTotal,
        preemptTicket: preempt?.ticket ?? null,
        preempted: preempt,
      }
    })
  }

  async function green({ sessionId, summary = '', grade = undefined } = {}) {
    return serial(async () => {
      const now = Date.now()
      rollDay()
      if (clinicClosed()) return clinicReject('急诊绿通挂号')
      resetAutoAttempts(sessionId)
      overflowHandled.delete(sessionId)
      try {
        await reserveRunningSessions(now)
      } catch (error) {
        log('reserveRunningSessions failed:', String(error?.message || error))
      }
      if (!findBySession(state, sessionId)) reserveTicket(state, { sessionId, now })
      const r = promoteGreen(state, { sessionId, summary, grade, now: Date.now() })
      if (r.ok !== true) return r
      const promoted = findByTicket(state, r.ticket)
      const incomingRank = promoted ? rankOf(promoted) : ticketRank({ priority: 'green', grade })
      persist()
      let preempt = null
      const greenVictim = promoted && !actives().includes(promoted) ? pickPreemptVictim(promoted) : null
      if (greenVictim) preempt = markPreempted('green', greenVictim)
      emitChanged()
      maybeNearNotify()
      const level = promoted ? entryLevel(promoted) : (r.level ?? levelLabel('green', grade))
      safeNotify('green', {
        ticket: r.ticket, sessionId, summary,
        preemptTicket: preempt?.ticket ?? null,
        grade: promoted ? gradeOf(promoted) : normalizeGrade(grade),
        level,
      })
      if (preempt) safeNotify('paused', { ...preempt, resume: false })
      schedule(20)
      return {
        ...r,
        grade: promoted ? gradeOf(promoted) : normalizeGrade(grade),
        level,
        preemptTicket: preempt?.ticket ?? null,
        preempted: preempt,
      }
    })
  }

  /**
   * 优先插队：中间类别（急诊绿通 > 插队 > 挂号），同类别再按等级（特级 > 高级 > 普通）。
   * 正在运行的号复合档位更低且开启 preemptOnPriority 时抢占并暂挂它；抢占绿通走 preemptOnGreen。
   */
  async function priority({ sessionId, summary = '', grade = undefined } = {}) {
    return serial(async () => {
      const now = Date.now()
      rollDay()
      if (clinicClosed()) return clinicReject('优先插队挂号')
      resetAutoAttempts(sessionId)
      overflowHandled.delete(sessionId)
      try {
        await reserveRunningSessions(now)
      } catch (error) {
        log('reserveRunningSessions failed:', String(error?.message || error))
      }
      if (!findBySession(state, sessionId)) reserveTicket(state, { sessionId, now })
      const r = promotePriority(state, { sessionId, summary, grade, now: Date.now() })
      if (r.ok !== true) return r
      const promoted = findByTicket(state, r.ticket)
      const incomingRank = promoted ? rankOf(promoted) : ticketRank({ priority: 'priority', grade })
      persist()
      let preempt = null
      const priorityVictim = promoted && !actives().includes(promoted) ? pickPreemptVictim(promoted) : null
      if (priorityVictim) preempt = markPreempted(preemptReasonFor(promoted), priorityVictim)
      emitChanged()
      maybeNearNotify()
      const level = promoted ? entryLevel(promoted) : (r.level ?? levelLabel('priority', grade))
      safeNotify('priority', {
        ticket: r.ticket, sessionId, summary,
        preemptTicket: preempt?.ticket ?? null,
        grade: promoted ? gradeOf(promoted) : normalizeGrade(grade),
        level,
      })
      if (preempt) safeNotify('paused', { ...preempt, resume: false })
      schedule(20)
      return {
        ...r,
        grade: promoted ? gradeOf(promoted) : normalizeGrade(grade),
        level,
        preemptTicket: preempt?.ticket ?? null,
        preempted: preempt,
      }
    })
  }

  async function cancel({ sessionId = null, ticket = null } = {}) {
    return serial(async () => {
      let target = null
      if (ticket !== null) target = findByTicket(state, ticket)
      else if (sessionId !== null) target = findBySession(state, sessionId)
      if (!target) {
        const suspended = ticket !== null ? findSuspended({ ticket }) : findSuspended({ sessionId: sessionId ?? '' })
        if (suspended) {
          const list = state.clinic.suspended
          const idx = list.indexOf(suspended)
          if (idx >= 0) list.splice(idx, 1)
          persist()
          emitChanged()
          log(`cancel suspended ${suspended.ticket} (${suspended.sessionId})`)
          return { ok: true, ticket: suspended.ticket, wasActive: false, wasSuspended: true }
        }
        return { ok: false, code: 'not_found', message: '没有找到这个号（可能已完成或已取消）' }
      }
      if (actives().includes(target)) {
        const wasPreempted = target.status === 'preempted'
        const row = finishActive(state, { outcome: 'cancelled', sessionId: target.sessionId, ticket: target.ticket })
        persist()
        emitChanged()
        try {
          if (!wasPreempted) {
            suppressAuto(target.sessionId)
            const c = controller()
            if (c && typeof c.cancel === 'function') c.cancel({ sessionId: target.sessionId })
          }
        } catch (error) {
          log('cancel active failed:', String(error?.message || error))
        }
        maybeNearNotify()
        safeNotify('done', { ticket: row?.ticket ?? target.ticket, line: lineOf(target), lineName: LINE_LABELS[lineOf(target)], sessionId: target.sessionId, summary: target.summary, nextTicket: state.waiting.find((t) => lineOf(t) === lineOf(target))?.ticket ?? null })
        schedule(20)
        return { ok: true, ticket: target.ticket, wasActive: true }
      }
      removeFromWaiting(state, { ticket: target.ticket })
      persist()
      emitChanged()
      maybeNearNotify()
      schedule(20)
      return { ok: true, ticket: target.ticket, wasActive: false }
    })
  }

  /**
   * 重新挂号：让当前会话让出它原来的号（active 或 waiting 都作废），取一个新号排到队尾，
   * 等待叫号。调用方（queue_reenroll 工具）会 concludeTurn()，本回合在工具返回后结束；
   * 同时新等待条目立刻 freezeArmed=true，之后的任何 step 都会被 pre-step 守卫拒绝，
   * 直到队列再次叫到它。
   */
  async function reenroll({ sessionId, summary = '' } = {}) {
    return serial(async () => {
      const sid = String(sessionId ?? '').trim()
      if (sid === '') return { ok: false, code: 'invalid', message: '缺少会话 ID' }
      rollDay()
      if (clinicClosed()) return clinicReject('重新挂号')
      const suspended = findSuspended({ sessionId: sid })
      if (suspended) {
        if (lineOf(suspended) === LINE_INPATIENT) {
          return { ok: false, code: 'wrong_line', ticket: suspended.ticket, message: `你的住院号 ${suspended.ticket} 已停诊；恢复出诊后会重新发号，不支持重新挂号` }
        }
        return { ok: false, code: 'clinic_suspended', ticket: suspended.ticket, message: `你的 ${suspended.ticket} 号已停诊；恢复出诊后会按原档位重新发号，无需重复挂号` }
      }
      const held = findBySession(state, sid)
      if (held && lineOf(held) === LINE_INPATIENT) {
        return { ok: false, code: 'wrong_line', ticket: held.ticket, message: `当前是住院号 ${held.ticket}，不支持重新挂号；请说出院或转门诊` }
      }
      suppressAuto(sid, 60000)
      resetAutoAttempts(sid)
      overflowHandled.delete(sid)
      const now = Date.now()
      let old = null
      let wasActive = false
      const reenrollActive = findActive({ sessionId: sid })
      if (reenrollActive) {
        old = reenrollActive
        wasActive = true
        removeActive(reenrollActive)
      } else {
        const i = state.waiting.findIndex((t) => t.sessionId === sid)
        if (i >= 0) old = state.waiting.splice(i, 1)[0]
      }
      if (Array.isArray(state.reserved)) {
        const ri = state.reserved.findIndex((r) => r.sessionId === sid)
        if (ri >= 0) state.reserved.splice(ri, 1)
      }
      const text = cleanSummary(summary) || cleanSummary(old?.summary) || ''
      // 新号排到队尾；先给当前仍在运行的其他会话占位，再把新号发给自己。
      try {
        await reserveRunningSessions(now)
      } catch (error) {
        log('reserveRunningSessions failed:', String(error?.message || error))
      }
      let ticket = consumeReservedTicket(sid)
      if (ticket === '') {
        ticket = nextTicket(state, LINE_OUTPATIENT)
      }
      const entry = {
        ticket,
        line: LINE_OUTPATIENT,
        sessionId: sid,
        summary: text,
        priority: 'normal',
        grade: 'ordinary',
        enqueuedAt: now,
        afterSessionId: null,
        gate: false,
        freezeArmed: true,
      }
      state.waiting.push(entry)
      persist()
      emitChanged()
      const ahead = aheadCount(state, ticket)
      const position = ahead + 1
      const total = totalTickets(state)
      maybeNearNotify()
      safeNotify('enqueued', { ticket, sessionId: sid, summary: text, position, ahead, total, estimateSeconds: estimateSeconds(ahead), grade: 'ordinary', level: levelLabel('normal', 'ordinary') })
      log(`reenroll ${old?.ticket ?? '(none)'} -> ${ticket} (${sid})${wasActive ? ' [was active]' : ''}`)
      schedule(20)
      return { ok: true, ticket, oldTicket: old?.ticket ?? null, wasActive, position, ahead, total, summary: text }
    })
  }

  // ── 停诊 / 恢复出诊 / 改诊 ──────────────────────────────────────────

  /**
   * 停诊：所有等待中的号立刻转入停诊名单，不再被叫到；正在运行的号保留当前回合，
   * 跑完后正常收尾，之后不再叫新号。停诊期间 join/green/priority/reenroll/reschedule 一律拒绝。
   */
  async function stopClinic() {
    return serial(async () => {
      rollDay()
      if (clinicClosed()) {
        const suspendedCount = suspendedList().length
        const runningCount = runningActives().length
        return {
          ok: false,
          code: 'already_closed',
          suspendedCount,
          runningCount,
          empty: suspendedCount === 0 && runningCount === 0,
          message: `当前已经在停诊中（停诊名单 ${suspendedCount} 个号）`,
        }
      }
      const now = Date.now()
      state.clinic.closed = true
      state.clinic.closedAt = now
      const moved = []
      const waiting = state.waiting
      state.waiting = []
      for (const t of waiting) {
        const item = makeSuspended(t, now)
        state.clinic.suspended.push(item)
        pushMove('suspend', { from: item.ticket, sessionId: item.sessionId, summary: item.summary, priority: item.priority, grade: item.grade, at: now })
        moved.push({ ticket: item.ticket, sessionId: item.sessionId, summary: item.summary, priority: item.priority, grade: item.grade, level: entryLevel(item) })
      }
      for (const a of actives().filter((x) => x && x.status === 'preempted')) {
        removeActive(a)
        const item = makeSuspended(a, now)
        state.clinic.suspended.push(item)
        pushMove('suspend', { from: item.ticket, sessionId: item.sessionId, summary: item.summary, priority: item.priority, grade: item.grade, wasActive: true, at: now })
        moved.push({ ticket: item.ticket, sessionId: item.sessionId, summary: item.summary, priority: item.priority, grade: item.grade, level: entryLevel(item) })
      }
      const runningNow = runningActives().map((a) => ({
        ticket: a.ticket, line: lineOf(a), lineName: LINE_LABELS[lineOf(a)], sessionId: a.sessionId, summary: a.summary, priority: a.priority, grade: gradeOf(a), level: entryLevel(a), tempDoctor: a.tempDoctor === true,
      }))
      const active = runningNow.find((a) => a.line === LINE_OUTPATIENT && a.tempDoctor !== true) ?? runningNow.find((a) => a.tempDoctor !== true) ?? runningNow[0] ?? null
      const clearedReserved = Array.isArray(state.reserved) ? state.reserved.length : 0
      state.reserved = []
      persist()
      emitChanged()
      log(`clinic stop: suspended=${moved.length} active=${active?.ticket ?? '-'} clearedReserved=${clearedReserved}`)
      return {
        ok: true,
        closed: true,
        suspendedCount: moved.length,
        moved,
        active,
        actives: runningNow,
        clearedReserved,
        // empty=true：停诊成功但队列里既没有等待号也没有运行中的号（空队列停诊），
        // 调用方应提示「已停诊，当前没有号」，不要把它当成出错。
        empty: moved.length === 0 && runningNow.length === 0,
      }
    })
  }

  /**
   * 恢复出诊：停诊名单里的号保留原类别/等级，按原顺序作废旧号并从当前最大号+1 起重新发号，
   * 全部重新进入等待队列（等同重新挂号）；旧→新映射写入 state.moves。
   */
  async function resumeClinic() {
    return serial(async () => {
      rollDay()
      if (!clinicClosed() && suspendedList().length === 0) {
        return { ok: false, code: 'not_closed', empty: runningActives().length === 0, message: '当前没有停诊' }
      }
      const now = Date.now()
      // 兜底：状态文件异常时可能「未停诊但停诊名单仍有号」，此时同样允许恢复（自愈），
      // 并把无效条目（缺 sessionId）丢弃后在 dropped 中如实报告。
      const recovered = !clinicClosed()
      const seenSessions = new Set()
      const suspended = []
      let dropped = 0
      for (const item of [...suspendedList()]) {
        const sid = typeof item?.sessionId === 'string' ? item.sessionId.trim() : ''
        if (sid === '' || seenSessions.has(sid)) {
          dropped += 1
          continue
        }
        seenSessions.add(sid)
        suspended.push(item)
      }
      state.clinic.suspended = []
      state.clinic.closed = false
      state.clinic.closedAt = 0
      const assignments = []
      for (const item of suspended) {
        const line = lineOf(item)
        const ticket = nextTicket(state, line)
        const entry = reissuedEntry(item, ticket, now)
        state.waiting.push(entry)
        pushMove('reopen', { from: item.ticket, to: ticket, line, sessionId: item.sessionId, summary: item.summary, priority: item.priority, grade: item.grade, at: now })
        assignments.push({ from: item.ticket, to: ticket, line, lineName: LINE_LABELS[line], sessionId: item.sessionId, summary: item.summary, priority: entry.priority, grade: entry.grade, level: levelLabel(entry.priority, entry.grade, line) })
      }
      sortWaiting(state)
      persist()
      emitChanged()
      maybeNearNotify()
      const runningNow = runningActives().map((a) => ({
        ticket: a.ticket, line: lineOf(a), lineName: LINE_LABELS[lineOf(a)], sessionId: a.sessionId, summary: a.summary, priority: a.priority, grade: gradeOf(a), level: entryLevel(a), tempDoctor: a.tempDoctor === true,
      }))
      const active = runningNow.find((a) => a.line === LINE_OUTPATIENT && a.tempDoctor !== true) ?? runningNow.find((a) => a.tempDoctor !== true) ?? runningNow[0] ?? null
      log(`clinic resume: reissued=${assignments.length}${dropped > 0 ? ` dropped=${dropped}` : ''}${recovered ? ' [recovered: was not closed]' : ''}${assignments.length ? ' ' + assignments.map((x) => `${x.from}->${x.to}`).join(' ') : ''}`)
      schedule(20)
      return {
        ok: true,
        resumed: assignments.length,
        assignments,
        active,
        actives: runningNow,
        dropped,
        recovered,
        // empty=true：恢复出诊成功，但停诊名单为空（没有号需要重新发号，例如空队列停诊后再恢复）。
        empty: assignments.length === 0 && runningNow.length === 0,
      }
    })
  }

  /**
   * 改诊：作废旧号，保留原类别/等级，从当前最大号+1 取新号并在所属档位内排到最后。
   * 目标可以是运行中/等待/暂挂的号；默认改当前会话自己的号，传 ticket 可改指定号码。
   * 若目标正在运行，会按取消排队同样方式中止其当前回合并抑制自动续跑，新号随后按队列规则叫号。
   */
  async function reschedule({ sessionId = null, ticket = null, summary = '' } = {}) {
    return serial(async () => {
      rollDay()
      if (clinicClosed()) return clinicReject('改诊')
      const now = Date.now()
      const sid = typeof sessionId === 'string' ? sessionId.trim() : ''
      const wantTicket = typeof ticket === 'string' && ticket.trim() !== '' ? ticket.trim() : null
      if (sid === '' && wantTicket === null) return { ok: false, code: 'invalid', message: '缺少会话 ID 或号码' }
      let old = null
      let wasActive = false
      if (wantTicket !== null) {
        old = findByTicket(state, wantTicket)
        if (!old) {
          const suspended = findSuspended({ ticket: wantTicket })
          if (suspended) return { ok: false, code: 'clinic_suspended', ticket: suspended.ticket, message: `${suspended.ticket} 号已停诊；恢复出诊后会重新发号，不能改诊` }
          return { ok: false, code: 'not_found', message: `没有找到 ${wantTicket} 号（可能已完成、已取消或已作废）` }
        }
        wasActive = actives().includes(old)
      } else if (findActive({ sessionId: sid })) {
        old = findActive({ sessionId: sid })
        wasActive = true
      } else {
        old = state.waiting.find((t) => t.sessionId === sid) ?? null
        if (!old) {
          const suspended = findSuspended({ sessionId: sid })
          if (suspended) return { ok: false, code: 'clinic_suspended', ticket: suspended.ticket, message: `你的 ${suspended.ticket} 号已停诊；恢复出诊后会按原档位重新发号，不能改诊` }
          return { ok: false, code: 'not_found', message: '当前会话不在排队队列里，没有号可改诊' }
        }
      }
      const oldTicket = old.ticket
      const targetSid = old.sessionId
      const wasPaused = old.paused === true
      const line = lineOf(old)
      const nextPriority = line === LINE_INPATIENT ? 'normal' : (old.priority === 'green' ? 'green' : old.priority === 'priority' ? 'priority' : 'normal')
      const nextGrade = gradeOf(old)
      const text = cleanSummary(summary) || cleanSummary(old.summary) || ''
      if (wasActive) {
        removeActive(old)
        suppressAuto(targetSid, 60000)
        try {
          if (old.status !== 'preempted') {
            const c = controller()
            if (c && typeof c.cancel === 'function') c.cancel({ sessionId: targetSid })
            else log('controller.cancel unavailable while rescheduling active')
          }
        } catch (error) {
          log('reschedule cancel active failed:', String(error?.message || error))
        }
      } else {
        removeFromWaiting(state, { ticket: oldTicket })
      }
      if (Array.isArray(state.reserved)) {
        const ri = state.reserved.findIndex((r) => r.sessionId === targetSid)
        if (ri >= 0) state.reserved.splice(ri, 1)
      }
      const newTicket = nextTicket(state, line)
      const entry = {
        ticket: newTicket,
        line,
        sessionId: targetSid,
        summary: text,
        priority: nextPriority,
        grade: nextGrade,
        enqueuedAt: now,
        afterSessionId: null,
        gate: false,
        freezeArmed: true,
        rescheduledFrom: oldTicket,
      }
      if (old.autoResume === true) {
        entry.autoResume = true
        entry.interruptLabel = old.interruptLabel
      }
      if (old.continuation) entry.continuation = { ...old.continuation }
      insertWaitingBack(state, entry)
      pushMove('reschedule', { from: oldTicket, to: newTicket, line, sessionId: targetSid, summary: text, priority: nextPriority, grade: nextGrade, wasActive, at: now })
      persist()
      emitChanged()
      maybeNearNotify()
      const ahead = aheadCount(state, newTicket)
      const position = ahead + 1
      const total = totalTickets(state)
      const level = levelLabel(nextPriority, nextGrade, line)
      log(`reschedule ${oldTicket} -> ${newTicket} (${targetSid})${wasActive ? ' [was active]' : ''}${wasPaused ? ' [was paused]' : ''}`)
      safeNotify('enqueued', { ticket: newTicket, sessionId: targetSid, summary: text, position, ahead, total, line, lineName: LINE_LABELS[line], grade: nextGrade, level })
      schedule(20)
      return {
        ok: true, ticket: newTicket, oldTicket, sessionId: targetSid, wasActive, wasPaused,
        priority: nextPriority, grade: nextGrade, level, line, lineName: LINE_LABELS[line], position, ahead, total, lineTotal: totalTickets(state, line), summary: text,
      }
    })
  }

  /**
   * 改号（只重排号码与顺序，不换任务、不改档位）：
   * 源号可以是等待中的号，也可以是正在运行的号（暂挂、停诊、预留不可改）。
   * 目标号可以是同线同档且未暂挂的等待号，或该线路已发号范围内的空号：
   * - 目标为空号：源号直接填入，其他号不动；
   * - 目标为被占用的等待号：源号占目标号，目标及中间的编辑号按可用槽位依次顺延，
   *   遇到空号优先填入空档；暂挂、停诊、预留和其他运行号是固定占位，跳过不动。
   * 运行中的源号只改号码，不打断当前回合；本回合结束（turn/end）后自动暂停并转入等待队列，
   * 按新号码重新排队，等叫号后再开始下一回合。目标不能是运行号。
   * 源号与目标号都不允许是暂挂号；全部变更逐条记入 moves（type=renumber）。
   */
  async function renumber({ ticket = null, to = null } = {}) {
    return serial(async () => {
      rollDay()
      if (clinicClosed()) return clinicReject('改号')
      const now = Date.now()
      const sourceInput = normalizeTicketInput(ticket, '')
      if (sourceInput === '') {
        const raw = String(ticket ?? '').trim()
        return { ok: false, code: 'invalid', message: raw === '' ? '改号需要提供原号（例如 A010）。' : `无法识别原号「${raw}」；请使用 A010 或 B003 这样的完整号码。` }
      }
      const sourcePrefix = sourceInput[0]
      const targetInput = normalizeTicketInput(to, sourcePrefix)
      if (targetInput === '') {
        const raw = String(to ?? '').trim()
        return { ok: false, code: 'invalid', message: raw === '' ? `改号需要提供目标号（例如 ${sourcePrefix}002）。` : `无法识别目标号「${raw}」；请使用 ${sourcePrefix}002 这样的号码（或直接写数字序号）。` }
      }
      const waitingSource = state.waiting.find((t) => t.ticket === sourceInput) ?? null
      const activeCandidate = actives().find((a) => a && a.ticket === sourceInput) ?? null
      if (activeCandidate && activeCandidate.status === 'preempted') {
        return { ok: false, code: 'source_paused', ticket: sourceInput, message: `${sourceInput} 已被抢占暂挂，暂不参与改号；恢复运行后再改。` }
      }
      const activeSource = activeCandidate && activeCandidate.status !== 'preempted' ? activeCandidate : null
      const source = waitingSource ?? activeSource
      if (!source) {
        const suspended = findSuspended({ ticket: sourceInput })
        if (suspended) return { ok: false, code: 'clinic_suspended', ticket: sourceInput, message: `${sourceInput} 已停诊；恢复出诊后会重新发号，不能改号` }
        if ((state.reserved || []).some((r) => r.ticket === sourceInput)) {
          return { ok: false, code: 'source_reserved', ticket: sourceInput, message: `${sourceInput} 是给正在运行的会话预留的占位号，不能改号` }
        }
        return { ok: false, code: 'not_found', message: `没有找到 ${sourceInput} 号（可能已完成、已取消或已作废）` }
      }
      if (targetInput === sourceInput) {
        return { ok: false, code: 'same', ticket: sourceInput, message: `原号与目标号相同（${sourceInput}），无需改号。` }
      }
      const line = lineOf(source)
      if (ticketLine(targetInput) !== line) {
        const targetLine = targetInput[0] === 'B' ? LINE_INPATIENT : LINE_OUTPATIENT
        return { ok: false, code: 'cross_line', ticket: sourceInput, to: targetInput, message: `改号只能在同一条线路内进行：${sourceInput} 是${LINE_LABELS[line]}号，${targetInput} 是${LINE_LABELS[targetLine]}号；跨线请用转线/改诊。` }
      }
      const targetWaiting = state.waiting.find((t) => t.ticket === targetInput) ?? null
      const activeTarget = actives().find((a) => a && a.ticket === targetInput) ?? null
      if (activeTarget && activeTarget !== activeSource) {
        return { ok: false, code: 'target_running', ticket: sourceInput, to: targetInput, message: `目标 ${targetInput} 正在运行，不能作为改号目标；请选择同一档位下等待中的号码或已发号范围内的空号。` }
      }
      let target = targetWaiting
      if (!target) {
        const suspendedTarget = findSuspended({ ticket: targetInput })
        if (suspendedTarget) return { ok: false, code: 'target_suspended', ticket: sourceInput, to: targetInput, message: `目标 ${targetInput} 已停诊，停诊名单不参与改号；只能改成当前等待中的同档号码或已发号范围内的空号。` }
        if ((state.reserved || []).some((r) => r.ticket === targetInput)) {
          return { ok: false, code: 'target_reserved', ticket: sourceInput, to: targetInput, message: `目标 ${targetInput} 是预留占位号，不能作为改号目标；请选择当前等待中的同档号码或已发号范围内的空号。` }
        }
        const lineSeq = line === LINE_INPATIENT ? state.inpatientSeq : state.seq
        const maxIssued = Math.max(0, Math.floor(Number(lineSeq) || 0))
        if (parseTicketNumber(targetInput) > maxIssued) {
          return { ok: false, code: 'target_not_found', ticket: sourceInput, to: targetInput, message: `没有找到目标号 ${targetInput}（只能改成当前等待号，或该线路已发号到 ${ticketLabel(maxIssued, line)} 范围内的空号）。` }
        }
        target = null
      }
      if (source.paused === true) {
        return { ok: false, code: 'source_paused', ticket: sourceInput, message: `${sourceInput} 当前是暂挂号（被高优先级号抢占、等待自动恢复），暂挂号不参与改号；它的号码与恢复顺序保持不动。` }
      }
      if (target && target.paused === true) {
        return { ok: false, code: 'target_paused', ticket: sourceInput, to: targetInput, message: `目标 ${targetInput} 是暂挂号，暂挂号不参与改号；请选择同一档位下普通等待中的号码。` }
      }
      if (target && rankOf(source) !== rankOf(target)) {
        const sourcePriority = line === LINE_INPATIENT ? 'normal' : source.priority
        const targetPriority = line === LINE_INPATIENT ? 'normal' : target.priority
        return {
          ok: false, code: 'rank_mismatch', ticket: sourceInput, to: targetInput,
          message: `改号不改变优先级：${sourceInput} 是「${levelLabel(sourcePriority, gradeOf(source), line)}」，${targetInput} 是「${levelLabel(targetPriority, gradeOf(target), line)}」；只能改成同线路、同类别、同等级的等待号。`,
        }
      }

      // 固定占位：同一线路里，其他运行中 / 预留 / 停诊名单 / 暂挂的号不动，顺延时跳过它们。
      const editable = state.waiting.filter((t) => lineOf(t) === line && t.paused !== true)
      const fixedNums = new Set()
      for (const t of state.waiting) if (t.paused === true && lineOf(t) === line) fixedNums.add(parseTicketNumber(t.ticket))
      for (const a of actives()) if (a !== source && lineOf(a) === line) fixedNums.add(parseTicketNumber(a.ticket))
      for (const r of state.reserved || []) if (lineOf(r) === line) fixedNums.add(parseTicketNumber(r.ticket))
      for (const s of suspendedList()) if (lineOf(s) === line) fixedNums.add(parseTicketNumber(s.ticket))

      const M = parseTicketNumber(source.ticket)
      const N = parseTicketNumber(targetInput)
      const assignment = new Map()
      assignment.set(source, N)
      if (target) {
        const byNumber = (a, b) => parseTicketNumber(a.ticket) - parseTicketNumber(b.ticket)
        const slots = []
        if (N < M) {
          const between = editable
            .filter((t) => t !== source && parseTicketNumber(t.ticket) >= N && parseTicketNumber(t.ticket) < M)
            .sort(byNumber)
          for (let n = N + 1; slots.length < between.length && n <= M; n += 1) {
            if (!fixedNums.has(n)) slots.push(n)
          }
          if (slots.length !== between.length) return { ok: false, code: 'internal', message: '改号失败：队列号码状态不一致，请刷新后重试。' }
          between.forEach((t, i) => assignment.set(t, slots[i]))
        } else {
          const between = editable
            .filter((t) => t !== source && parseTicketNumber(t.ticket) > M && parseTicketNumber(t.ticket) <= N)
            .sort(byNumber)
          for (let n = M; slots.length < between.length && n <= N - 1; n += 1) {
            if (!fixedNums.has(n)) slots.push(n)
          }
          if (slots.length !== between.length) return { ok: false, code: 'internal', message: '改号失败：队列号码状态不一致，请刷新后重试。' }
          between.forEach((t, i) => assignment.set(t, slots[i]))
        }
      }

      const changes = []
      const sourceWasActive = activeSource !== null
      for (const entry of assignment.keys()) {
        const fromTicket = entry.ticket
        const toTicket = ticketLabel(assignment.get(entry), line)
        if (fromTicket === toTicket) continue
        entry.ticket = toTicket
        changes.push({ from: fromTicket, to: toTicket, sessionId: entry.sessionId, summary: entry.summary ?? '' })
        pushMove('renumber', {
          from: fromTicket, to: toTicket, line, sessionId: entry.sessionId, summary: entry.summary,
          priority: entry.priority, grade: gradeOf(entry), wasActive: entry === activeSource, at: now,
        })
      }
      if (activeSource !== null) {
        // 只在内存里挂起“本回合结束后重新排队”的意图；不打断当前回合，turn/end 时统一处理。
        activeSource.requeueAfterTurn = true
        activeSource.renumberedFrom = sourceInput
      }
      sortWaiting(state)
      persist()
      emitChanged()
      maybeNearNotify()
      const newTicket = targetInput
      const priority = line === LINE_INPATIENT ? 'normal' : (source.priority === 'green' ? 'green' : source.priority === 'priority' ? 'priority' : 'normal')
      const grade = gradeOf(source)
      const level = levelLabel(priority, grade, line)
      const ahead = aheadCount(state, newTicket)
      const position = sourceWasActive ? 0 : ahead + 1
      const total = totalTickets(state)
      log(`renumber ${sourceInput} -> ${newTicket} (${source.sessionId}) changes: ${changes.map((c) => `${c.from}->${c.to}`).join(', ')}`)
      schedule(20)
      return {
        ok: true, ticket: newTicket, oldTicket: sourceInput, sessionId: source.sessionId,
        priority, grade, level, line, lineName: LINE_LABELS[line],
        changes, position, ahead, total, lineTotal: totalTickets(state, line), summary: source.summary ?? '', wasActive: sourceWasActive,
        requeueAfterTurn: sourceWasActive,
      }
    })
  }

  // ── 转线（门诊 ⇄ 住院） / 出院 ─────────────────────────────────────

  /**
   * 统一挂号入口（控制面板「挂号」按钮用）：给一个还没有在队列里的会话直接挂号。
   * 门诊支持 挂号/插队/急诊绿通 三类与特级/高级/普通三档；住院仅 普通挂号 × 三档。
   * 已有号（含停诊名单）拒绝重复挂号，避免把已有号静默提档。
   */
  async function enroll({ sessionId = null, summary = '', line = LINE_OUTPATIENT, priority = 'normal', grade = 'ordinary' } = {}) {
    const sid = typeof sessionId === 'string' ? sessionId.trim() : ''
    if (sid === '') return { ok: false, code: 'invalid', message: '缺少会话 ID，无法挂号' }
    if (clinicClosed()) return clinicReject('挂号')
    const suspended = findSuspended({ sessionId: sid })
    if (suspended) {
      return { ok: false, code: 'clinic_suspended', ticket: suspended.ticket, message: `${suspended.ticket} 号已停诊；恢复出诊后会重新发号，不能重复挂号` }
    }
    const existing = findBySession(state, sid)
    if (existing) {
      return { ok: false, code: 'already', ticket: existing.ticket, message: `该会话已经有 ${existing.ticket} 号了；需要调整请用「操作」` }
    }
    const ln = normalizeLine(line)
    const pr = ln === LINE_INPATIENT ? 'normal' : normalizePriorityForRecovery(priority)
    const gr = normalizeGrade(grade)
    const text = cleanSummary(summary)
    if (pr === 'green') return green({ sessionId: sid, summary: text, grade: gr })
    if (pr === 'priority') return priority({ sessionId: sid, summary: text, grade: gr })
    return join({ sessionId: sid, summary: text, priority: 'normal', grade: gr, line: ln })
  }

  /** 解析「修改挂号」的目标条目；找不到时返回错误对象（含停诊名单提示）。 */
  function resolveChangeTarget({ sessionId = null, ticket = null } = {}) {
    const sid = typeof sessionId === 'string' ? sessionId.trim() : ''
    const rawTicket = typeof ticket === 'string' ? ticket.trim() : ''
    const wantTicket = rawTicket === '' ? null : normalizeTicketInput(rawTicket, '')
    if (rawTicket !== '' && wantTicket === null) {
      return { error: { ok: false, code: 'invalid', message: `无法识别号码「${rawTicket}」；请使用 A010 或 B003 这样的完整号码。` } }
    }
    if (wantTicket === null && sid === '') {
      return { error: { ok: false, code: 'invalid', message: '缺少目标号或会话 ID' } }
    }
    let target = wantTicket !== null ? findByTicket(state, wantTicket) : null
    if (!target && sid !== '') target = findBySession(state, sid)
    if (target) return { target }
    const suspended = findSuspended(wantTicket !== null ? { ticket: wantTicket } : { sessionId: sid })
    if (suspended) {
      return { error: { ok: false, code: 'clinic_suspended', ticket: suspended.ticket, message: `${suspended.ticket} 号已停诊；恢复出诊后会重新发号，暂不能修改挂号信息` } }
    }
    return { error: { ok: false, code: 'not_found', message: wantTicket !== null ? `没有找到 ${wantTicket} 号（可能已完成、已取消或已作废）` : '该会话当前不在队列里' } }
  }

  /**
   * 修改挂号信息（控制面板「操作」弹窗用）：改类别/等级/线路/任务说明，票号不变（跨线除外）。
   * - 同线路：等待号原地改优先级/等级/说明并重新排序；若升档满足条件会抢占较低档位运行号。
   *   运行中的号原地改档位/说明，不打断当前回合；完工仍按当前档位正常收尾。
   * - 跨线路：委托 transfer（旧号作废、目标线发新号；运行中会先中止当前回合并抑制自动续跑）。
   * - 停诊/暂挂中的号暂不做修改，避免破坏恢复/抢占逻辑；任务内容、号码保持不变。
   */
  async function change({ sessionId = null, ticket = null, line = undefined, priority = undefined, grade = undefined, summary = '' } = {}) {
    const resolved = resolveChangeTarget({ sessionId, ticket })
    if (resolved.error) return resolved.error
    const current = resolved.target
    const currentLine = lineOf(current)
    const requestedLine = line === undefined || line === null || line === '' ? currentLine : normalizeLine(line)
    if (requestedLine !== currentLine) {
      if (current.status === 'preempted' || current.paused === true) {
        return { ok: false, code: 'paused', ticket: current.ticket, message: `${current.ticket} 当前处于暂挂状态，暂不能跨线转号；请等它恢复运行后再操作` }
      }
      const nextGrade = grade === undefined || grade === null || grade === '' ? gradeOf(current) : normalizeGrade(grade)
      const nextPriority = priority === undefined || priority === null || priority === ''
        ? (requestedLine === LINE_INPATIENT ? 'normal' : (current.priority ?? 'normal'))
        : (requestedLine === LINE_INPATIENT ? 'normal' : normalizePriorityForRecovery(priority))
      const result = await transfer({ sessionId: current.sessionId, ticket: current.ticket, targetLine: requestedLine, grade: nextGrade, priority: nextPriority, summary })
      return result.ok === true ? { ...result, mode: 'transfer', changed: true, unchanged: false } : result
    }
    return serial(async () => {
      const now = Date.now()
      rollDay()
      if (clinicClosed()) return clinicReject('修改挂号')
      const latest = resolveChangeTarget({ sessionId, ticket })
      if (latest.error) return latest.error
      const target = latest.target
      if (lineOf(target) !== currentLine) {
        return { ok: false, code: 'changed', ticket: target.ticket, message: '改号或转线操作刚刚改变了该号的线路，请刷新后重试' }
      }
      if (target.status === 'preempted' || target.paused === true) {
        return { ok: false, code: 'paused', ticket: target.ticket, message: `${target.ticket} 当前处于暂挂状态，暂不能修改档位；请等它恢复运行后再操作` }
      }
      const ln = currentLine
      const wasActive = actives().includes(target)
      const oldPriority = ln === LINE_INPATIENT ? 'normal' : normalizePriorityForRecovery(target.priority)
      const oldGrade = gradeOf(target)
      const nextPriority = ln === LINE_INPATIENT ? 'normal' : (priority === undefined || priority === null || priority === '' ? oldPriority : normalizePriorityForRecovery(priority))
      const nextGrade = grade === undefined || grade === null || grade === '' ? oldGrade : normalizeGrade(grade)
      const nextSummary = cleanSummary(summary) || cleanSummary(target.summary) || ''
      const level = levelLabel(nextPriority, nextGrade, ln)
      if (nextPriority === oldPriority && nextGrade === oldGrade && nextSummary === (target.summary ?? '')) {
        const ahead = aheadCount(state, target.ticket)
        return {
          ok: true, changed: false, unchanged: true, ticket: target.ticket, oldTicket: target.ticket, line: ln, lineName: LINE_LABELS[ln], fromLine: ln, toLine: ln,
          sessionId: target.sessionId, summary: nextSummary, priority: nextPriority, grade: nextGrade, level, wasActive,
          position: wasActive ? 0 : ahead + 1, ahead, preemptTicket: null, preempted: null, mode: 'update',
        }
      }
      target.priority = nextPriority
      target.grade = nextGrade
      target.summary = nextSummary
      let preempt = null
      if (!wasActive) {
        sortWaiting(state)
        const victim = pickPreemptVictim(target)
        if (victim) preempt = markPreempted(preemptReasonFor(target), victim)
      }
      pushMove('change', {
        from: target.ticket, to: target.ticket, line: ln, sessionId: target.sessionId, summary: nextSummary,
        priority: nextPriority, grade: nextGrade, wasActive, at: now,
      })
      persist()
      emitChanged()
      maybeNearNotify()
      const ahead = aheadCount(state, target.ticket)
      const position = wasActive ? 0 : ahead + 1
      log(`change ${target.ticket} (${target.sessionId}) ${levelLabel(oldPriority, oldGrade, ln)} -> ${level}${wasActive ? ' [active]' : ''} summary="${nextSummary}"`)
      if (preempt) safeNotify('paused', { ...preempt, resume: false })
      if (!wasActive) {
        safeNotify('enqueued', {
          ticket: target.ticket, sessionId: target.sessionId, summary: nextSummary, position, ahead,
          total: totalTickets(state), lineTotal: totalTickets(state, ln), line: ln, lineName: LINE_LABELS[ln],
          grade: nextGrade, level,
        })
      }
      schedule(20)
      return {
        ok: true, changed: true, unchanged: false, mode: 'update', ticket: target.ticket, oldTicket: target.ticket,
        line: ln, lineName: LINE_LABELS[ln], fromLine: ln, toLine: ln, sessionId: target.sessionId,
        summary: nextSummary, priority: nextPriority, grade: nextGrade, level, wasActive, position, ahead,
        preemptTicket: preempt?.ticket ?? null, preempted: preempt,
      }
    })
  }

  /**
   * 转线：旧号作废，目标线发新号并重新排队。
   * 门诊→住院：原等级保留，未指定等级默认普通；住院→门诊：默认「挂号·普通」，可选指定类别/等级。
   * 运行中的号先撤销当前回合并抑制自动续跑，再进入目标线等待队列（目标线有空位会立即叫号）。
   */
  async function transfer({ sessionId = null, ticket = null, targetLine = LINE_INPATIENT, grade = undefined, priority = undefined, summary = '' } = {}) {
    return serial(async () => {
      const now = Date.now()
      rollDay()
      if (clinicClosed()) return clinicReject('转线')
      const sid = typeof sessionId === 'string' ? sessionId.trim() : ''
      const wantTicket = typeof ticket === 'string' && ticket.trim() !== '' ? ticket.trim() : null
      if (sid === '' && wantTicket === null) return { ok: false, code: 'invalid', message: '缺少会话 ID 或号码' }
      let old = null
      if (wantTicket !== null) {
        old = findByTicket(state, wantTicket)
        if (!old) return { ok: false, code: 'not_found', message: `没有找到 ${wantTicket} 号（可能已完成、已取消或已作废）` }
      } else {
        old = findActive({ sessionId: sid }) ?? state.waiting.find((t) => t.sessionId === sid) ?? null
        if (!old) {
          const suspended = findSuspended({ sessionId: sid })
          if (suspended) return { ok: false, code: 'clinic_suspended', ticket: suspended.ticket, message: `${suspended.ticket} 号已停诊；恢复出诊后会按原线重新发号，暂不能转线` }
          return { ok: false, code: 'not_found', message: '当前会话不在排队队列里，没有号可转线' }
        }
      }
      const fromLine = lineOf(old)
      const toLine = normalizeLine(targetLine)
      if (fromLine === toLine) {
        return { ok: false, code: 'same_line', ticket: old.ticket, message: `${old.ticket} 已经是${LINE_LABELS[fromLine]}号，无需转线` }
      }
      const oldTicket = old.ticket
      const targetSid = old.sessionId
      const wasActive = actives().includes(old)
      const targetPriority = toLine === LINE_INPATIENT ? 'normal' : normalizePriorityForRecovery(priority ?? 'normal')
      const targetGrade = normalizeGrade(grade === undefined ? 'ordinary' : grade)
      const text = cleanSummary(summary) || cleanSummary(old.summary) || ''
      if (wasActive) {
        removeActive(old)
        suppressAuto(targetSid, 60000)
        try {
          if (old.status !== 'preempted') {
            const c = controller()
            if (c && typeof c.cancel === 'function') c.cancel({ sessionId: targetSid })
            else log('controller.cancel unavailable while transferring active')
          }
        } catch (error) {
          log('transfer cancel active failed:', String(error?.message || error))
        }
      } else {
        removeFromWaiting(state, { ticket: oldTicket })
      }
      if (Array.isArray(state.reserved)) {
        const ri = state.reserved.findIndex((r) => r.sessionId === targetSid)
        if (ri >= 0) state.reserved.splice(ri, 1)
      }
      const newTicket = nextTicket(state, toLine)
      const entry = {
        ticket: newTicket,
        line: toLine,
        sessionId: targetSid,
        summary: text,
        priority: targetPriority,
        grade: targetGrade,
        enqueuedAt: now,
        afterSessionId: null,
        gate: false,
        freezeArmed: true,
        transferredFrom: oldTicket,
      }
      if (old.autoResume === true) {
        entry.autoResume = true
        entry.interruptLabel = old.interruptLabel
      }
      if (old.continuation) entry.continuation = { ...old.continuation }
      insertWaitingBack(state, entry)
      let preempt = null
      const victim = pickPreemptVictim(entry)
      if (victim) preempt = markPreempted(preemptReasonFor(entry), victim)
      pushMove('transfer', { from: oldTicket, to: newTicket, line: toLine, sessionId: targetSid, summary: text, priority: targetPriority, grade: targetGrade, wasActive, at: now })
      persist()
      emitChanged()
      maybeNearNotify()
      const ahead = aheadCount(state, newTicket)
      const position = ahead + 1
      const level = levelLabel(targetPriority, targetGrade, toLine)
      log(`transfer ${oldTicket} (${LINE_LABELS[fromLine]}) -> ${newTicket} (${LINE_LABELS[toLine]}) (${targetSid})${wasActive ? ' [was active]' : ''}`)
      safeNotify('enqueued', { ticket: newTicket, line: toLine, lineName: LINE_LABELS[toLine], sessionId: targetSid, summary: text, position, ahead, total: totalTickets(state), lineTotal: totalTickets(state, toLine), estimateSeconds: estimateSeconds(ahead), grade: targetGrade, level })
      if (preempt) safeNotify('paused', { ...preempt, resume: false })
      schedule(20)
      return {
        ok: true, ticket: newTicket, oldTicket, fromLine, toLine, line: toLine, lineName: LINE_LABELS[toLine],
        sessionId: targetSid, wasActive, priority: targetPriority, grade: targetGrade, level, position, ahead,
        total: totalTickets(state, toLine), summary: text, preemptTicket: preempt?.ticket ?? null, preempted: preempt,
      }
    })
  }

  /**
   * 出院：仅住院号可用，表示完成（outcome='discharged'）。等待中的 B 号直接标记出院移出；
   * 运行中的 B 号收尾当前回合并释放住院坐诊位；随后照常调度下一位（不动门诊线）。
   */
  async function discharge({ sessionId = null, ticket = null } = {}) {
    return serial(async () => {
      const now = Date.now()
      rollDay()
      const sid = typeof sessionId === 'string' ? sessionId.trim() : ''
      const wantTicket = typeof ticket === 'string' && ticket.trim() !== '' ? ticket.trim() : null
      if (sid === '' && wantTicket === null) return { ok: false, code: 'invalid', message: '缺少会话 ID 或号码' }
      let target = wantTicket !== null ? findByTicket(state, wantTicket) : findBySession(state, sid)
      if (!target) return { ok: false, code: 'not_found', message: '没有找到住院号（可能已出院、已完成或已取消）' }
      if (lineOf(target) !== LINE_INPATIENT) {
        return { ok: false, code: 'not_inpatient', ticket: target.ticket, message: `${target.ticket} 是门诊号，不能办理出院；门诊号请正常完成或取消` }
      }
      const wasActive = actives().includes(target)
      let row = null
      if (wasActive) {
        row = finishActive(state, { outcome: 'discharged', sessionId: target.sessionId, ticket: target.ticket })
        try {
          if (target.status !== 'preempted') {
            suppressAuto(target.sessionId, 60000)
            const c = controller()
            if (c && typeof c.cancel === 'function') c.cancel({ sessionId: target.sessionId })
          }
        } catch (error) {
          log('discharge cancel failed:', String(error?.message || error))
        }
      } else {
        removeFromWaiting(state, { ticket: target.ticket })
        row = {
          ticket: target.ticket, line: LINE_INPATIENT, sessionId: target.sessionId, summary: target.summary,
          priority: 'normal', grade: gradeOf(target), startedAt: target.enqueuedAt ?? now, finishedAt: now,
          durationMs: 0, outcome: 'discharged',
        }
        state.history.push(row)
        if (state.history.length > 100) state.history = state.history.slice(-100)
      }
      if (Array.isArray(state.reserved)) {
        const ri = state.reserved.findIndex((r) => r.sessionId === target.sessionId)
        if (ri >= 0 && lineOf(state.reserved[ri]) === LINE_INPATIENT) state.reserved.splice(ri, 1)
      }
      persist()
      emitChanged()
      maybeNearNotify()
      const nextTicket = state.waiting.find((t) => lineOf(t) === LINE_INPATIENT)?.ticket ?? null
      safeNotify('done', { ticket: target.ticket, line: LINE_INPATIENT, lineName: LINE_LABELS[LINE_INPATIENT], sessionId: target.sessionId, summary: target.summary, nextTicket })
      log(`discharge ${target.ticket} (${target.sessionId})${wasActive ? ' [was active]' : ''} -> ${row?.outcome ?? 'discharged'}`)
      schedule(20)
      return { ok: true, ticket: target.ticket, line: LINE_INPATIENT, lineName: LINE_LABELS[LINE_INPATIENT], sessionId: target.sessionId, summary: target.summary, wasActive, outcome: 'discharged', nextTicket }
    })
  }

  // ── 单会话出诊控制：暂停出诊 / 恢复出诊 / 继续推进 / 新建会话继续推进 ──────────

  function manualPausedEntry(sid) {
    return Array.isArray(state.manualPaused) ? state.manualPaused.find((p) => p && p.sessionId === sid) ?? null : null
  }

  function manualPausedAdd(sid, summary = '') {
    if (!Array.isArray(state.manualPaused)) state.manualPaused = []
    if (manualPausedEntry(sid)) return false
    state.manualPaused.push({ sessionId: sid, pausedAt: Date.now(), summary: cleanSummary(summary) || '' })
    if (state.manualPaused.length > 200) state.manualPaused = state.manualPaused.slice(-200)
    return true
  }

  function manualPausedRemove(sid) {
    if (!Array.isArray(state.manualPaused)) return false
    const i = state.manualPaused.findIndex((p) => p && p.sessionId === sid)
    if (i < 0) return false
    state.manualPaused.splice(i, 1)
    return true
  }

  function sessionKnown(sid) {
    try {
      const agents = agentsService()
      if (agents && typeof agents.get === 'function' && agents.get(sid)) return true
    } catch { /* ignore */ }
    try {
      const ss = sessionsService()
      if (ss && typeof ss.get === 'function' && ss.get(sid)) return true
    } catch { /* ignore */ }
    return false
  }

  /** 从会话历史里提炼原任务与最后进展（用于继续推进 / 新建会话继续推进的提示词）。 */
  function readSessionDigest(sid, fallbackTask = '') {
    let task = ''
    let progress = ''
    try {
      const ss = sessionsService()
      const sess = ss && typeof ss.get === 'function' ? ss.get(sid) : undefined
      const msgs = sess && typeof sess.deriveMessages === 'function' ? sess.deriveMessages() : []
      const sum = summarizeMessages(msgs)
      task = sum.task
      progress = sum.progress
    } catch (error) {
      log(`session digest failed ${sid}:`, String(error?.message || error))
    }
    if (!task) task = fallbackTask
    return { task, progress }
  }

  function sameSessionAdvancePrompt({ sid, task, progress }) {
    const lines = []
    lines.push('【排号叫号 · 继续推进】')
    lines.push(`用户要求你立即继续推进当前会话（${sid}）中尚未完成的任务。`)
    lines.push('')
    lines.push('原任务：')
    lines.push(task && String(task).trim() !== '' ? task : '（没有提取到原任务文本，请根据本会话上下文判断要继续做什么）')
    lines.push('')
    lines.push('中断前最后的进展 / 交代：')
    lines.push(progress && String(progress).trim() !== '' ? progress : '（没有提取到最后一条回复；请先检查当前状态（文件、命令输出、待办）确认已完成到哪一步）')
    lines.push('')
    lines.push('请先核对已完成的部分，从中断处接着做完；已经完成的不要重复，无法确认的地方用工具核实，不要臆造。完成后正常结束即可。')
    return lines.join('\n')
  }

  function newSessionAdvancePrompt({ fromSessionId, task, progress }) {
    const lines = []
    lines.push('【排号叫号 · 新建会话继续推进】')
    lines.push(`用户要求在原会话所在的工作区新建本会话，接替它继续推进尚未完成的任务。原会话：${fromSessionId || '（未知）'}。`)
    lines.push('')
    lines.push('原任务：')
    lines.push(task && String(task).trim() !== '' ? task : '（原会话里没有提取到任务文本，请根据工作区现状与下面的进展判断要继续做什么）')
    lines.push('')
    lines.push('中断前最后的进展 / 交代：')
    lines.push(progress && String(progress).trim() !== '' ? progress : '（没有提取到最后一条回复；请先检查工作区文件和 git 状态确认已完成到哪一步）')
    lines.push('')
    lines.push('注意：本会话是全新的上下文，原会话的中间步骤不在你的记忆里。请先核实工作区当前状态（文件、改动、测试输出），再从中断处继续；已经完成的部分不要重做，无法确认的地方用工具查证，不要臆造。完成后正常结束即可。')
    return lines.join('\n')
  }

  /** 解析会话 / 号码目标：先按号码找，再按会话 ID 找；找不到时返回 {sid, entry:null} 交给调用方按非挂号会话处理。 */
  function resolveSessionTarget({ ticket = null, sessionId = null } = {}) {
    const sidInput = typeof sessionId === 'string' ? sessionId.trim() : ''
    const tidInput = typeof ticket === 'string' ? normalizeTicketInput(ticket, '') : ''
    if (tidInput === '' && sidInput === '') {
      return { error: { ok: false, code: 'invalid', message: '缺少会话 ID 或号码（号码形如 A012 / B003）' } }
    }
    if (tidInput !== '') {
      const active = actives().find((a) => a.ticket === tidInput) ?? null
      if (active) return { sid: active.sessionId, ticket: active.ticket, entry: active, active: true, wasActive: true }
      const waiting = state.waiting.find((t) => t.ticket === tidInput) ?? null
      if (waiting) return { sid: waiting.sessionId, ticket: waiting.ticket, entry: waiting, active: false, wasActive: false }
      const suspended = findSuspended({ ticket: tidInput })
      if (suspended) return { error: { ok: false, code: 'clinic_suspended', ticket: suspended.ticket, message: `${suspended.ticket} 号已停诊；请先说“恢复出诊”再操作` } }
      if (sidInput === '') return { error: { ok: false, code: 'not_found', message: `没有找到 ${tidInput} 号（可能已完成、已取消或已作废）` } }
    }
    const sid = sidInput
    const active = actives().find((a) => a.sessionId === sid) ?? null
    if (active) return { sid, ticket: active.ticket, entry: active, active: true, wasActive: true }
    const waiting = state.waiting.find((t) => t.sessionId === sid) ?? null
    if (waiting) return { sid, ticket: waiting.ticket, entry: waiting, active: false, wasActive: false }
    const suspended = findSuspended({ sessionId: sid })
    if (suspended) return { error: { ok: false, code: 'clinic_suspended', ticket: suspended.ticket, message: `${suspended.ticket} 号已停诊；请先说“恢复出诊”再操作` } }
    return { sid, ticket: null, entry: null, active: false, wasActive: false }
  }

  /**
   * 暂停出诊（单个会话）：
   *   - 等待中的号：保留原号、排到本线路最后、不占坐诊位也不叫号（held）；
   *   - 运行中的号：不打断当前回合，标记 holdAfterTurn，本轮结束后转入 held（保留原号）；
   *   - 不在排号队列里的会话：加入 manualPaused 名单（落盘），若正在运行则中止当前回合并阻止自动续跑。
   */
  async function holdSession({ sessionId = null, ticket = null } = {}) {
    return serial(async () => {
      rollDay()
      const target = resolveSessionTarget({ ticket, sessionId })
      if (target.error) return target.error
      const { sid, entry, active } = target
      const now = Date.now()
      if (active) {
        if (entry.holdAfterTurn === true) {
          return { ok: true, already: true, ticket: entry.ticket, sessionId: sid, line: lineOf(entry), lineName: LINE_LABELS[lineOf(entry)], state: 'running', pending: true, held: false, message: `${entry.ticket} 号已标记为「本轮结束后暂停出诊」：当前回合会正常跑完，结束后保留原号停诊` }
        }
        if (entry.status === 'preempted') {
          // 已被抢占暂挂：直接转成暂停出诊的等待票
          const heldEntry = {
            ticket: entry.ticket, line: lineOf(entry), sessionId: sid, summary: entry.summary, priority: entry.priority, grade: gradeOf(entry),
            enqueuedAt: entry.enqueuedAt ?? entry.startedAt, afterSessionId: null, gate: false, freezeArmed: true,
            held: true, heldAt: now, heldFromRunning: true,
          }
          if (entry.autoResume === true) { heldEntry.autoResume = true; heldEntry.interruptLabel = entry.interruptLabel }
          if (entry.continuation) heldEntry.continuation = { ...entry.continuation }
          removeActive(entry)
          state.waiting.push(heldEntry)
          sortWaiting(state)
          persist()
          emitChanged()
          log(`hold ${heldEntry.ticket} (${sid}): preempted active -> held waiting (kept ticket)`)
          return { ok: true, ticket: heldEntry.ticket, sessionId: sid, line: heldEntry.line, lineName: LINE_LABELS[heldEntry.line], state: 'held', pending: false, held: true, message: `已暂停出诊：${heldEntry.ticket} 号保留原号停诊，不占坐诊位、不叫号；恢复出诊后按原号重新排队` }
        }
        entry.holdAfterTurn = true
        persist()
        emitChanged()
        log(`hold ${entry.ticket} (${sid}): will pause after current turn ends`)
        return { ok: true, ticket: entry.ticket, sessionId: sid, line: lineOf(entry), lineName: LINE_LABELS[lineOf(entry)], state: 'running', pending: true, held: false, message: `${entry.ticket} 号正在运行：已标记为「本轮结束后暂停出诊」，不会打断当前回合；本轮结束后保留原号停诊，等待恢复出诊` }
      }
      if (entry) {
        if (entry.held === true) {
          return { ok: true, already: true, ticket: entry.ticket, sessionId: sid, line: lineOf(entry), lineName: LINE_LABELS[lineOf(entry)], state: 'held', pending: false, held: true, message: `${entry.ticket} 号已经处于暂停出诊状态（保留原号），等待恢复出诊或继续推进` }
        }
        entry.held = true
        entry.heldAt = now
        entry.heldFromRunning = false
        entry.nearNotified = false
        sortWaiting(state)
        persist()
        emitChanged()
        log(`hold ${entry.ticket} (${sid}): waiting ticket paused (kept ticket number)`)
        return { ok: true, ticket: entry.ticket, sessionId: sid, line: lineOf(entry), lineName: LINE_LABELS[lineOf(entry)], state: 'held', pending: false, held: true, message: `已暂停出诊：${entry.ticket} 号保留原号停诊，不占坐诊位、不叫号；恢复出诊后按原号重新排队` }
      }
      // 不在排号队列里：按「非挂号会话」处理
      if (!sessionKnown(sid)) return { ok: false, code: 'not_found', message: '当前会话不在排队队列里，也没有找到这个会话' }
      const wasRunning = await isSessionLiveRunning(sid)
      manualPausedAdd(sid, '')
      suppressAuto(sid, 60000)
      if (wasRunning) {
        try {
          const c = controller()
          if (c && typeof c.cancel === 'function') c.cancel({ sessionId: sid })
          else log('controller.cancel unavailable while holding non-queue session')
        } catch (error) {
          log('hold cancel non-queue session failed:', String(error?.message || error))
        }
      }
      persist()
      emitChanged()
      log(`hold ${sid} (non-queue session): manual paused${wasRunning ? ', current turn cancelled' : ''}`)
      return { ok: true, manual: true, ticket: null, sessionId: sid, state: 'paused', pending: false, held: false, wasRunning, message: wasRunning ? '已暂停出诊：已中止当前回合；在「恢复出诊」或「继续推进」前不会自动续跑。' : '已暂停出诊：该会话当前没有运行；在「恢复出诊」或「继续推进」前不会自动续跑。' }
    })
  }

  /**
   * 恢复出诊（单个会话）：held 等待票清掉暂停标记回到等待队列（保留原号、原档位）；
   * 运行中带 holdAfterTurn 的取消标记；非挂号会话移出 manualPaused 名单。
   */
  async function unholdSession({ sessionId = null, ticket = null } = {}) {
    return serial(async () => {
      rollDay()
      const target = resolveSessionTarget({ ticket, sessionId })
      if (target.error) return target.error
      const { sid, entry, active } = target
      if (active) {
        if (entry.holdAfterTurn === true) {
          delete entry.holdAfterTurn
          persist()
          emitChanged()
          log(`unhold ${entry.ticket} (${sid}): canceled holdAfterTurn`)
          return { ok: true, ticket: entry.ticket, sessionId: sid, line: lineOf(entry), lineName: LINE_LABELS[lineOf(entry)], state: 'running', held: false, message: `已恢复出诊：${entry.ticket} 号取消「本轮结束后暂停出诊」，继续照常运行` }
        }
        return { ok: false, code: 'not_held', ticket: entry.ticket, message: `${entry.ticket} 号没有暂停出诊` }
      }
      if (entry) {
        if (entry.held !== true) {
          return { ok: false, code: 'not_held', ticket: entry.ticket, message: `${entry.ticket} 号没有暂停出诊` }
        }
        const wasFromRunning = entry.heldFromRunning === true
        delete entry.held
        delete entry.heldAt
        delete entry.heldFromRunning
        entry.nearNotified = false
        entry.freezeArmed = true
        sortWaiting(state)
        persist()
        emitChanged()
        maybeNearNotify()
        const ahead = aheadCount(state, entry.ticket)
        log(`unhold ${entry.ticket} (${sid}): back to waiting queue at position ${ahead + 1}${wasFromRunning ? ' (was held from running)' : ''}`)
        schedule(20)
        return { ok: true, ticket: entry.ticket, sessionId: sid, line: lineOf(entry), lineName: LINE_LABELS[lineOf(entry)], state: 'waiting', held: false, wasHeldFromRunning: wasFromRunning, position: ahead + 1, ahead, message: `已恢复出诊：${entry.ticket} 号已回到等待队列（保留原号、原档位），空出坐诊位后会立即叫号` }
      }
      if (manualPausedRemove(sid)) {
        persist()
        emitChanged()
        log(`unhold ${sid} (non-queue session): removed from manual pause list`)
        return { ok: true, manual: true, ticket: null, sessionId: sid, state: 'idle', held: false, message: '已恢复出诊：该会话恢复自动续跑资格（不会立刻发提示；需要它马上继续请用「继续推进」）' }
      }
      return { ok: false, code: 'not_paused', message: '这个会话没有暂停出诊' }
    })
  }

  /**
   * 继续推进（单个会话）：
   *   - 挂号等待 / 暂停出诊中的号：清掉暂停标记，排到本线路最前（manualAdvance），有空位立即叫号；
   *   - 非挂号会话：移除 manualPaused 名单并立即投递【排号叫号 · 继续推进】提示词。
   */
  async function advanceSession({ sessionId = null, ticket = null } = {}) {
    return serial(async () => {
      rollDay()
      if (!config.enabled) return { ok: false, code: 'disabled', message: '排号叫号插件已停用' }
      const target = resolveSessionTarget({ ticket, sessionId })
      if (target.error) return target.error
      const { sid, entry, active } = target
      if (active) {
        return { ok: false, code: 'already_running', ticket: entry.ticket, sessionId: sid, message: `${entry.ticket} 号正在运行中，无需继续推进` }
      }
      if (entry) {
        const line = lineOf(entry)
        const idx = state.waiting.findIndex((t) => t === entry)
        if (idx < 0) return { ok: false, code: 'not_found', message: '队列里没有找到这个号' }
        state.waiting.splice(idx, 1)
        delete entry.held
        delete entry.heldAt
        delete entry.heldFromRunning
        delete entry.paused
        delete entry.pausedAt
        delete entry.pausedReason
        entry.freezeArmed = true
        entry.nearNotified = false
        entry.manualAdvance = true
        state.waiting.unshift(entry)
        sortWaiting(state)
        persist()
        emitChanged()
        const ahead = aheadCount(state, entry.ticket)
        log(`advance ${entry.ticket} (${sid}) in line ${line}: moved to front of waiting queue (manualAdvance)`)
        schedule(20)
        return { ok: true, ticket: entry.ticket, sessionId: sid, line, lineName: LINE_LABELS[line], state: 'waiting', queued: true, position: ahead + 1, ahead, message: `已把 ${entry.ticket} 号排到队首：坐诊位空闲时会立即叫号继续推进` }
      }
      if (!sessionKnown(sid)) return { ok: false, code: 'not_found', message: '当前会话不在排队队列里，也没有找到这个会话' }
      if (await isSessionLiveRunning(sid)) {
        return { ok: false, code: 'already_running', sessionId: sid, message: '该会话正在运行中，无需继续推进' }
      }
      const mp = manualPausedEntry(sid)
      const fallback = cleanSummary(mp?.summary ?? '') || ''
      const digest = readSessionDigest(sid, fallback)
      const text = `${sameSessionAdvancePrompt({ sid, task: digest.task, progress: digest.progress })}\n${UNATTENDED_NOTE}`
      let dispatched = false
      let dispatchError = ''
      try {
        const c = controller()
        if (!c || typeof c.prompt !== 'function') throw new Error('sessionController.prompt 不可用')
        const value = await c.prompt(
          { requestId: 'queue-advance-' + randomUUID(), sessionId: sid, mode: 'queue', content: [{ type: 'text', text }] },
          abortAfter(15000),
        )
        if (value && value.accepted === true) dispatched = true
        else throw new Error('prompt 未被接受')
      } catch (error) {
        dispatchError = String(error?.message || error)
        try {
          if (await isSessionLiveRunning(sid)) dispatched = true
        } catch { /* ignore */ }
      }
      if (!dispatched) {
        log(`advance ${sid} (non-queue session) failed: ${dispatchError}`)
        return { ok: false, code: 'dispatch_failed', sessionId: sid, message: `继续推进失败：${dispatchError}` }
      }
      manualPausedRemove(sid)
      persist()
      emitChanged()
      log(`advance ${sid} (non-queue session): manual continue prompt sent`)
      return { ok: true, manual: true, ticket: null, sessionId: sid, state: 'running', queued: false, message: '已向该会话发送「继续推进」提示，它会接着把没做完的任务做完' }
    })
  }

  /** 用源会话所在工作区与预设新建一个会话，返回 {newSid} 或 {error}。 */
  async function createReplacementSession(srcSid) {
    const agents = agentsService()
    if (!agents || typeof agents.create !== 'function') return { error: 'agents.create 不可用，无法新建会话' }
    const ss = sessionsService()
    const srcSession = ss && typeof ss.get === 'function' ? ss.get(srcSid) : undefined
    const header = srcSession?.header ?? {}
    const cwd = typeof header.cwd === 'string' && header.cwd !== '' ? header.cwd : undefined
    let presetId = typeof header.agentPreset === 'string' && header.agentPreset !== '' ? header.agentPreset : undefined
    let presets = null
    try {
      presets = presetsService()
      if (presets && typeof presets.mount === 'function') {
        if (typeof presets.presetForSession === 'function' && srcSession) {
          const pid = presets.presetForSession(srcSession)
          if (typeof pid === 'string' && pid !== '') presetId = pid
        }
        if (typeof presets.resolve === 'function') {
          try {
            const resolved = await presets.resolve(presetId)
            if (resolved && typeof resolved.id === 'string' && resolved.id !== '') presetId = resolved.id
          } catch (error) {
            log('continue-new: resolve preset failed:', String(error?.message || error))
          }
        }
      } else {
        presets = null
      }
    } catch (error) {
      log('continue-new: preset service lookup failed:', String(error?.message || error))
      presets = null
    }
    const meta = {}
    if (cwd) meta.cwd = cwd
    if (typeof presetId === 'string' && presetId !== '') meta.agentPreset = presetId
    const options = { meta }
    if (presets && typeof presets.mount === 'function' && typeof presetId === 'string' && presetId !== '') {
      options.setup = async (agentCtx) => { await presets.mount(agentCtx, presetId) }
    }
    let handle
    try {
      handle = await agents.create(options)
    } catch (error) {
      return { error: `新建会话失败：${String(error?.message || error)}` }
    }
    const newSid = handle?.agent?.id ?? handle?.sessionId ?? handle?.id
    if (!newSid) return { error: '新建会话失败：agents.create 未返回会话 ID' }
    return { newSid, cwd }
  }

  /**
   * 新建会话继续推进：在同一工作区新建会话接替原会话继续未完成的任务。
   *   - 源会话是排队号：新会话按原线路/档位/优先级挂到队尾（continuation 交接包），轮到它时交接；
   *     源号自动暂停出诊（保留原号），避免原号与新会话重复执行；
   *   - 源会话不在队列里：新会话创建后立即投递【排号叫号 · 新建会话继续推进】提示词。
   */
  async function continueNewSession({ sessionId = null, ticket = null } = {}) {
    return serial(async () => {
      rollDay()
      if (!config.enabled) return { ok: false, code: 'disabled', message: '排号叫号插件已停用' }
      const target = resolveSessionTarget({ ticket, sessionId })
      if (target.error) return target.error
      const { sid, entry, active } = target
      if (!sessionKnown(sid)) return { ok: false, code: 'not_found', message: '找不到要接替的原会话' }
      if (await isSessionLiveRunning(sid)) {
        return { ok: false, code: 'already_running', ticket: target.ticket ?? null, sessionId: sid, message: '原会话正在运行：请先等它本轮结束，或先点「暂停出诊」再新建会话继续推进' }
      }
      const mp = manualPausedEntry(sid)
      const fallbackTask = cleanSummary(entry?.summary || mp?.summary || '') || ''
      const digest = readSessionDigest(sid, fallbackTask)
      const task = digest.task || fallbackTask
      const progress = digest.progress
      const created = await createReplacementSession(sid)
      if (created.error) return { ok: false, code: 'create_failed', sessionId: sid, message: created.error }
      const newSid = created.newSid
      const now = Date.now()
      // 源号若在排队：暂停它（保留原号），避免原号与新会话重复执行
      let sourceHeld = false
      if (active) {
        if (entry.holdAfterTurn !== true) entry.holdAfterTurn = true
        sourceHeld = true
      } else if (entry) {
        if (entry.held !== true) {
          entry.held = true
          entry.heldAt = now
          entry.heldFromRunning = false
          entry.nearNotified = false
          sortWaiting(state)
        }
        sourceHeld = true
      }
      if (mp) manualPausedRemove(sid)
      if (entry) {
        const line = lineOf(entry)
        const priority = line === LINE_INPATIENT ? 'normal' : normalizePriorityForRecovery(entry.priority)
        const grade = normalizeGrade(entry.grade ?? 'ordinary')
        const newTicket = nextTicket(state, line)
        const summary = cleanSummary(task ? `新会话续跑：${task.slice(0, 60)}` : '新会话续跑（手动继续推进）')
        const newEntry = {
          ticket: newTicket, line, sessionId: newSid, summary, priority, grade,
          enqueuedAt: now, afterSessionId: null, gate: false, freezeArmed: true,
          continuation: { fromSessionId: sid, reason: '手动继续推进', task, progress },
        }
        state.waiting.push(newEntry)
        sortWaiting(state)
        chainOf.set(newSid, chainKeyOf(sid))
        persist()
        emitChanged()
        maybeNearNotify()
        const ahead = aheadCount(state, newTicket)
        safeNotify('enqueued', { ticket: newTicket, sessionId: newSid, summary, position: ahead + 1, ahead, total: totalTickets(state), line, lineName: LINE_LABELS[line], estimateSeconds: estimateSeconds(ahead), grade, level: levelLabel(priority, grade, line) })
        log(`continue-new: new session ${newSid} (${newTicket}) replaces ${target.ticket ?? '(no ticket)'} (${sid}) in line ${line}`)
        schedule(20)
        return { ok: true, ticket: newTicket, newSessionId: newSid, fromSessionId: sid, sessionId: newSid, queued: true, line, lineName: LINE_LABELS[line], position: ahead + 1, ahead, sourceHeld, oldTicket: target.ticket ?? null, message: `已在同一工作区新建会话并挂号 ${newTicket}（原 ${target.ticket ?? '号'} 已暂停出诊、保留原号，不会重复执行）；轮到它时会把原任务与进展交接过去继续推进` }
      }
      // 非挂号会话：新会话创建后立即投递交接提示词
      const text = `${newSessionAdvancePrompt({ fromSessionId: sid, task, progress })}\n${UNATTENDED_NOTE}`
      let dispatched = false
      let dispatchError = ''
      try {
        const c = controller()
        if (!c || typeof c.prompt !== 'function') throw new Error('sessionController.prompt 不可用')
        const value = await c.prompt(
          { requestId: 'queue-continue-' + randomUUID(), sessionId: newSid, mode: 'queue', content: [{ type: 'text', text }] },
          abortAfter(15000),
        )
        if (value && value.accepted === true) dispatched = true
        else throw new Error('prompt 未被接受')
      } catch (error) {
        dispatchError = String(error?.message || error)
      }
      if (!dispatched) {
        log(`continue-new: new session ${newSid} created from ${sid} but prompt dispatch failed: ${dispatchError}`)
        persist()
        emitChanged()
        return { ok: false, code: 'dispatch_failed', newSessionId: newSid, fromSessionId: sid, sessionId: newSid, message: `新会话 ${newSid} 已创建，但推进提示投递失败：${dispatchError}。请到新会话里手动让它继续，或对该新会话点「继续推进」。` }
      }
      persist()
      emitChanged()
      log(`continue-new: new session ${newSid} created from ${sid} (non-queue) and prompted`)
      return { ok: true, ticket: null, newSessionId: newSid, fromSessionId: sid, sessionId: newSid, queued: false, sourceHeld: false, oldTicket: null, message: '已在同一工作区新建会话并已让它继续推进原任务（原会话保持不变）' }
    })
  }

  // ── 自动续跑（任务异常中断 / 太长中断） ──────────────────────────────

  function chainKeyOf(sid) {
    return chainOf.get(sid) ?? sid
  }

  /** 标记「接下来这个会话的 turn 结束（中止等）是我们自己引起的」，不计为任务中断。 */
  function suppressAuto(sid, ms = 120000) {
    if (sid) suppressedAuto.set(String(sid), Date.now() + Math.max(0, ms))
  }

  function isAutoSuppressed(sid) {
    const until = suppressedAuto.get(sid)
    if (!until) return false
    if (Date.now() > until) {
      suppressedAuto.delete(sid)
      return false
    }
    return true
  }

  function resetAutoAttempts(sid) {
    autoAttempts.delete(chainKeyOf(sid))
  }

  /**
   * 运行中的号被中断（非我们主动取消/抢占）时，把它从 active 摘下来记进历史（outcome=error），
   * 不要让它被 checkActive 当成「已完成」收尾。
   */
  function dropInterruptedActive(activeHere, cls, note = '') {
    if (!activeHere || !actives().includes(activeHere)) return
    const row = takeFailedActiveError(activeHere.ticket, `${cls.label}${note}`, activeHere.sessionId)
    persist()
    emitChanged()
    if (row) log(`auto-recover: active ${row.ticket} (${row.sessionId}) dropped after ${cls.label}${note}`)
  }

  /**
   * turn/end 的统一入口：判断这次结束是不是「任务没完成的中断」，是的话安排自动续跑。
   *   - 太长类中断（上下文窗口溢出 / 输出 max-tokens）：在原工作区新建会话，接替原任务并挂进队列；
   *   - 其他中断（error / interrupted / blocked / 非用户原因的 aborted）：原会话自己重新挂到队尾自动续跑；
   *   - completed / forked / 用户手动中止（aborted.user）：不算中断，不处理。
   */
  function autoRecoverOnTurnEnd(sid, reason) {
    if (disposed) return
    if (!config.enabled || !config.autoRecover) return
    const cls = classifyTurnEnd(reason)
    if (!cls.interruption) {
      if (reason?.kind === 'completed') resetAutoAttempts(sid)
      return
    }
    if (!isTopLevelSession(sid)) return
    const activeHere = findActive({ sessionId: sid })
    // 绿通抢占暂挂中的号由 pump 负责恢复（抢占时的 aborted 已被 suppressAuto 抑制）
    if (activeHere && activeHere.status === 'preempted') return
    // 运行中被点了「暂停出诊」的号被中断（出错/限流/溢出）：不自动续跑，保留原号转入暂停出诊，
    // 并带上 autoResume 交接包，等用户「恢复出诊 / 继续推进」后再接着做。
    if (activeHere && activeHere.holdAfterTurn === true) {
      const parked = parkActiveAsHeld(activeHere, { autoResume: true, interruptLabel: cls.label })
      if (parked) {
        persist()
        emitChanged()
        log(`auto-recover: ${parked.ticket} (${sid}) was held; interrupted (${cls.label}) -> parked as held waiting with autoResume`)
      }
      return
    }
    if (clinicClosed()) {
      // 停诊期间不自动续跑（不叫新号）；但正在运行的这个号若是被中断（出错/限流/上下文溢出），
      // 不能让它留在 active 里被 checkActive 当成「已完成」静默消失。兜底：把它转入停诊名单，
      // 恢复出诊时按原线路与档位重新发号，并带上 autoResume 交接包（恢复后接着把没做完的做完）。
      if (activeHere && !isAutoSuppressed(sid)) {
        const now = Date.now()
        removeActive(activeHere)
        const item = makeSuspended(activeHere, now)
        item.autoResume = true
        item.interruptLabel = cls.label
        state.clinic.suspended.push(item)
        pushMove('suspend', { from: item.ticket, sessionId: item.sessionId, summary: item.summary, priority: item.priority, grade: item.grade, wasActive: true, at: now })
        persist()
        emitChanged()
        log(`auto-recover: clinic closed, interrupted active ${item.ticket} (${sid}) parked into suspended list after ${cls.label}`)
      } else {
        log(`auto-recover skipped ${sid}: clinic closed`)
      }
      return
    }
    // 还没叫到号、只是排在等待里的会话（例如它自己的登记回合出错）：保留原号，不重复挂
    if (!activeHere && findBySession(state, sid)) return
    // 用户手动「暂停出诊」的非挂号会话：不自动续跑、也不委托 overflow-resume 续跑。
    if (!activeHere && manualPausedEntry(sid)) {
      log(`auto-recover skipped ${sid}: manually paused (${cls.label})`)
      return
    }
    if (isAutoSuppressed(sid)) {
      log(`auto-recover skipped ${sid}: suppressed (${cls.label})`)
      return
    }
    // 不在排号队列里的会话出错（上下文超长要新建会话、429/限流、网络抖动、未知错误等待重试）：
    // 优先交给 dsh-overflow-resume 统一接管（1.1.0+ 的 handleRecovery 覆盖所有错误码），
    // 由它在原会话原地续跑或新建会话接替，不再由排号重复安排一份 auto-recover——否则两边定时器
    // 同时到点，排号会把会话挂成队尾等待票（2027-01-01 真实案例 A044），429 冷却结束也续不上。
    // 旧版 overflow-resume 只有 handleOverflow（只认上下文超长）时仍按旧逻辑委托。
    // 已在排号里的会话（activeHere）由排号按排队顺序恢复，不委托。
    if (!activeHere) {
      try {
        const hook = globalThis[Symbol.for('duma520.dshOverflowResume')]
        let taken = false
        if (hook && typeof hook.handleRecovery === 'function') {
          taken = hook.handleRecovery(sid, reason, { topLevel: true, fromQueue: true }) === true
        } else if (cls.overflow && hook && typeof hook.handleOverflow === 'function') {
          taken = hook.handleOverflow(sid, reason, { topLevel: true, fromQueue: true }) === true
        }
        if (taken) {
          log(`auto-recover delegated ${sid} to overflow-resume (${cls.label})`)
          return
        }
      } catch (error) {
        log(`overflow-resume delegate failed ${sid}: ${String(error?.message || error)}`)
      }
    }
    if (cls.overflow) {
      if (config.autoNewSessionOnOverflow !== true) {
        log(`auto-recover skipped ${sid}: overflow but autoNewSessionOnOverflow=false (${cls.label})`)
        dropInterruptedActive(activeHere, cls, '（未开启新建会话续跑）')
        return
      }
      if (overflowHandled.has(sid)) {
        dropInterruptedActive(activeHere, cls, '（已新建过续跑会话）')
        return
      }
    }
    const key = chainKeyOf(sid)
    const used = autoAttempts.get(key)?.count ?? 0
    const max = Math.max(0, Math.floor(Number(config.autoRecoverMaxAttempts) || 0))
    if (used >= max) {
      if (used > 0) log(`auto-recover gave up ${sid}: attempts ${used}/${max} exhausted (${cls.label})`)
      dropInterruptedActive(activeHere, cls, '（自动续跑次数已达上限）')
      return
    }
    autoAttempts.set(key, { count: used + 1, lastAt: Date.now() })
    const attemptNo = used + 1
    // 429 / soft_rate 冷却提示（如 [wb-cn-cooldown] 最早可于 <ISO> 再试）不能按 autoRecoverDelayMs
    // 立刻重新挂号：冷却期内连续撞限流会把 autoRecoverMaxAttempts 次数烧光。优先向
    // overflow-resume 钩子要解析好的冷却等待；钩子不在或没解析到则退回原延迟（行为与旧版一致）。
    let cooldownMs = 0
    try {
      const hook = globalThis[Symbol.for('duma520.dshOverflowResume')]
      if (hook && typeof hook.cooldownWaitMs === 'function') {
        const v = Number(hook.cooldownWaitMs(reason))
        if (Number.isFinite(v) && v > 0) cooldownMs = v
      }
    } catch (error) {
      log(`auto-recover cooldown parse failed ${sid}: ${String(error?.message || error)}`)
    }
    const MAX_TIMER_DELAY_MS = 2147483647
    const delay = Math.max(0, Number(config.autoRecoverDelayMs) || 0, Math.min(cooldownMs, MAX_TIMER_DELAY_MS))
    const ctx = activeHere
      ? { line: lineOf(activeHere), priority: lineOf(activeHere) === LINE_INPATIENT ? 'normal' : (activeHere.priority ?? 'normal'), grade: gradeOf(activeHere) }
      : { line: LINE_OUTPATIENT, priority: 'normal', grade: 'ordinary' }
    if (activeHere) dropInterruptedActive(activeHere, cls)
    log(`auto-recover scheduled ${sid}: ${cls.label}${cls.overflow ? ' [new-session]' : ''} attempt ${attemptNo}/${max} in ${delay}ms${cooldownMs > 0 ? ` (cooldown ${cooldownMs}ms)` : ''}`)
    const timer = setTimeout(() => {
      void serial(async () => {
        try {
          await performAutoRecover(sid, cls, attemptNo, ctx)
        } catch (error) {
          log(`auto-recover error ${sid}:`, String(error?.stack || error))
        }
      })
    }, delay)
    if (typeof timer.unref === 'function') timer.unref()
  }

  async function performAutoRecover(sid, cls, attemptNo, ctx = null) {
    if (disposed || !config.enabled || !config.autoRecover) return
    if (clinicClosed()) {
      log(`auto-recover skipped ${sid}: clinic closed`)
      return
    }
    if (findBySession(state, sid)) return
    if (findActive({ sessionId: sid })) return
    if (findSuspended({ sessionId: sid })) return
    if (manualPausedEntry(sid)) return
    if (isAutoSuppressed(sid)) return
    const agents = agentsService()
    const live = agents && typeof agents.get === 'function' ? agents.get(sid) : undefined
    if (!live) {
      // 会话可能已经冷下来（例如重启后）：仍继续挂号，叫号时由 sessionController.prompt 负责恢复
      log(`auto-recover: ${sid} is not live right now, will still re-enqueue`)
    }
    if (await isSessionLiveRunning(sid)) {
      log(`auto-recover skipped ${sid}: session is running again`)
      return
    }
    if (cls.overflow) await createContinuationSession(sid, cls, attemptNo, ctx ?? {})
    else await autoEnrollSession(sid, cls, attemptNo, ctx ?? {})
  }

  /** 同一个会话重新挂号续跑（其他异常中断）。 */
  async function autoEnrollSession(sid, cls, attemptNo, ctx = {}) {
    if (clinicClosed()) {
      log(`auto-enroll skipped ${sid}: clinic closed`)
      return
    }
    rollDay()
    const now = Date.now()
    const line = normalizeLine(ctx.line)
    const priority = line === LINE_INPATIENT ? 'normal' : normalizePriorityForRecovery(ctx.priority)
    const grade = normalizeGrade(ctx.grade ?? 'ordinary')
    let taskSummary = ''
    try {
      const ss = sessionsService()
      const sess = ss && typeof ss.get === 'function' ? ss.get(sid) : undefined
      const msgs = sess && typeof sess.deriveMessages === 'function' ? sess.deriveMessages() : []
      taskSummary = summarizeMessages(msgs, { maxTask: 160, maxProgress: 0 }).task
    } catch (error) {
      log(`auto-enroll: deriveMessages failed ${sid}:`, String(error?.message || error))
    }
    if (findBySession(state, sid)) return
    let ticket = ''
    if (line === LINE_OUTPATIENT) {
      try {
        await reserveRunningSessions(now)
      } catch (error) {
        log('reserveRunningSessions failed:', String(error?.message || error))
      }
      ticket = consumeReservedTicket(sid)
    }
    if (ticket === '') ticket = nextTicket(state, line)
    const summary = cleanSummary(taskSummary ? `自动续跑：${taskSummary}` : `自动续跑（上次中断：${cls.label}）`)
    const entry = {
      ticket, line, sessionId: sid, summary, priority, grade,
      enqueuedAt: now, afterSessionId: null, gate: false, freezeArmed: true,
      autoResume: true, interruptLabel: cls.label,
    }
    state.waiting.push(entry)
    persist()
    emitChanged()
    const ahead = aheadCount(state, ticket)
    const position = ahead + 1
    const total = totalTickets(state)
    maybeNearNotify()
    safeNotify('enqueued', { ticket, sessionId: sid, summary, position, ahead, total, line, lineName: LINE_LABELS[line], estimateSeconds: estimateSeconds(ahead), grade, level: levelLabel(priority, grade, line) })
    log(`auto-enroll ${ticket} -> ${sid} [${cls.label}] attempt ${attemptNo}/${config.autoRecoverMaxAttempts}`)
    schedule(20)
  }

  /** 在原工作区新建会话，接替因为「太长」而中断的任务，并把它挂进队列。 */
  async function createContinuationSession(srcSid, cls, attemptNo, ctx = {}) {
    if (clinicClosed()) {
      log(`auto-continue skipped ${srcSid}: clinic closed`)
      return
    }
    if (overflowHandled.has(srcSid)) {
      log(`auto-continue skipped ${srcSid}: already continued`)
      return
    }
    const agents = agentsService()
    if (!agents || typeof agents.create !== 'function') {
      const n = continuationRetries.get(srcSid) ?? 0
      if (n < 10) {
        continuationRetries.set(srcSid, n + 1)
        const delay = Math.max(500, Number(config.autoRecoverDelayMs) || 0)
        log(`auto-continue deferred ${srcSid}: agents.create unavailable; retry ${n + 1}/10 in ${delay}ms`)
        const timer = setTimeout(() => {
          void serial(async () => {
            try {
              await performAutoRecover(srcSid, cls, attemptNo, ctx)
            } catch (error) {
              log(`auto-continue retry error ${srcSid}:`, String(error?.stack || error))
            }
          })
        }, delay)
        if (typeof timer.unref === 'function') timer.unref()
        return
      }
      log(`auto-continue skipped ${srcSid}: agents.create unavailable (retries exhausted)`)
      return
    }
    const ss = sessionsService()
    const srcSession = ss && typeof ss.get === 'function' ? ss.get(srcSid) : undefined
    const header = srcSession?.header ?? {}
    const cwd = typeof header.cwd === 'string' && header.cwd !== '' ? header.cwd : undefined
    let task = ''
    let progress = ''
    try {
      const msgs = srcSession && typeof srcSession.deriveMessages === 'function' ? srcSession.deriveMessages() : []
      const sum = summarizeMessages(msgs)
      task = sum.task
      progress = sum.progress
    } catch (error) {
      log(`auto-continue: deriveMessages failed ${srcSid}:`, String(error?.message || error))
    }
    let presetId = typeof header.agentPreset === 'string' && header.agentPreset !== '' ? header.agentPreset : undefined
    let presets = null
    try {
      presets = presetsService()
      if (presets && typeof presets.mount === 'function') {
        if (presets && typeof presets.presetForSession === 'function' && srcSession) {
          const pid = presets.presetForSession(srcSession)
          if (typeof pid === 'string' && pid !== '') presetId = pid
        }
        if (typeof presets.resolve === 'function') {
          try {
            const resolved = await presets.resolve(presetId)
            if (resolved && typeof resolved.id === 'string' && resolved.id !== '') presetId = resolved.id
          } catch (error) {
            log('auto-continue: resolve preset failed:', String(error?.message || error))
          }
        }
      } else {
        presets = null
      }
    } catch (error) {
      log('auto-continue: preset service lookup failed:', String(error?.message || error))
      presets = null
    }
    const meta = {}
    if (cwd) meta.cwd = cwd
    if (typeof presetId === 'string' && presetId !== '') meta.agentPreset = presetId
    const options = { meta }
    if (presets && typeof presets.mount === 'function' && typeof presetId === 'string' && presetId !== '') {
      options.setup = async (agentCtx) => { await presets.mount(agentCtx, presetId) }
    }
    let handle
    try {
      handle = await agents.create(options)
    } catch (error) {
      const message = String(error?.message || error)
      log(`auto-continue: agents.create failed ${srcSid}:`, message)
      safeNotify('error', { ticket: '-', sessionId: srcSid, summary: '新建续跑会话失败', error: message.slice(0, 200) })
      return
    }
    const newSid = handle?.agent?.id
    if (!newSid) {
      log('auto-continue: agents.create returned no session id')
      return
    }
    chainOf.set(newSid, chainKeyOf(srcSid))
    overflowHandled.add(srcSid)
    continuationRetries.delete(srcSid)
    rollDay()
    const now = Date.now()
    const line = normalizeLine(ctx?.line)
    const priority = line === LINE_INPATIENT ? 'normal' : normalizePriorityForRecovery(ctx?.priority)
    const grade = normalizeGrade(ctx?.grade ?? 'ordinary')
    if (findBySession(state, newSid)) return
    let ticket = ''
    if (line === LINE_OUTPATIENT) {
      try {
        await reserveRunningSessions(now)
      } catch (error) {
        log('reserveRunningSessions failed:', String(error?.message || error))
      }
      ticket = consumeReservedTicket(newSid)
    }
    if (ticket === '') ticket = nextTicket(state, line)
    const summary = cleanSummary(task ? `新会话续跑：${task.slice(0, 60)}` : '新会话续跑（上下文过长）')
    const entry = {
      ticket, line, sessionId: newSid, summary, priority, grade,
      enqueuedAt: now, afterSessionId: null, gate: false, freezeArmed: true,
      continuation: {
        fromSessionId: srcSid,
        reason: cls.label,
        task,
        progress,
      },
    }
    state.waiting.push(entry)
    persist()
    emitChanged()
    const ahead = aheadCount(state, ticket)
    const position = ahead + 1
    const total = totalTickets(state)
    maybeNearNotify()
    safeNotify('enqueued', { ticket, sessionId: newSid, summary, position, ahead, total, line, lineName: LINE_LABELS[line], estimateSeconds: estimateSeconds(ahead), grade, level: levelLabel(priority, grade, line) })
    log(`auto-continue: new session ${newSid} (${ticket}) from ${srcSid} [${cls.label}] attempt ${attemptNo}/${config.autoRecoverMaxAttempts} cwd=${cwd ?? '-'}`)
    schedule(20)
  }

  function updateConfig(patch) {
    return serial(async () => {
      config = paths.mergeConfig(config, patch)
      try {
        store.saveConfig(config)
      } catch (error) {
        log('saveConfig failed:', String(error?.message || error))
      }
      emitChanged()
      schedule(10)
      return { ...config }
    })
  }

  function reloadConfig() {
    return serial(async () => {
      try {
        config = store.loadConfig()
      } catch (error) {
        log('loadConfig failed:', String(error?.message || error))
      }
      emitChanged()
      schedule(10)
      return { ...config }
    })
  }

  function renderStatus(forSessionId = null) {
    const s = snap()
    const lines = []
    const suspendedCount = s.totals.suspended ?? 0
    const heldCount = s.totals.held ?? 0
    lines.push(`排号叫号：${config.enabled ? '运行中' : '已停用'}${s.clinicClosed ? ' ｜ 停诊中（不挂号、不叫新号）' : ''} ｜ 共 ${s.totals.total} 个号（运行 ${s.totals.active} · 等待 ${s.totals.waiting} · 优先 ${s.totals.priority ?? 0} · 暂挂 ${s.totals.paused} · 绿通 ${s.totals.green} · 占号 ${s.totals.reserved ?? 0}${suspendedCount ? ` · 停诊 ${suspendedCount}` : ''}${heldCount ? ` · 暂停出诊 ${heldCount}` : ''}）`)
    lines.push(`坐诊位：门诊（doctorCount=${doctorLimit()}）当前运行 ${s.doctors.running}/${s.doctors.limit} ｜ 住院（inpatientDoctorCount=${inpatientLimit()}）当前运行 ${s.inpatient.doctors.running}/${s.inpatient.doctors.limit}${(s.totals.temp ?? 0) > 0 ? ` ｜ 临时出诊 ${s.totals.temp} 个（不占坐诊位）` : ''}`)
    lines.push(`线路号量：门诊共 ${s.totals.total - s.inpatient.totals.total} 个号 ｜ 住院共 ${s.inpatient.totals.total} 个号（运行 ${s.inpatient.totals.active} · 等待 ${s.inpatient.totals.waiting} · 暂挂 ${s.inpatient.totals.paused} · 停诊 ${s.inpatient.totals.suspended}）`)
    if (s.rows.length === 0) {
      lines.push('队列里还没有号。')
    } else {
      for (const row of s.rows) {
        const level = row.level ?? levelLabel(row.priority, row.grade, row.line)
        const lineMark = row.line === LINE_INPATIENT ? '[住院] ' : ''
        const tag = row.state === 'suspended'
          ? '【已停诊 · 待恢复出诊后重发号】'
          : row.state === 'held'
          ? '【暂停出诊 · 保留原号】'
          : row.state === 'running'
          ? (row.tempDoctor === true ? '【正在运行 · 临时出诊（不占坐诊位）】' : row.holdAfterTurn === true ? '【正在运行 · 本轮结束后暂停出诊】' : '【正在运行】')
          : row.state === 'paused'
            ? (row.pausedReason === 'restart'
              ? '【暂挂 · 重启续跑】'
              : row.pausedReason === 'grade' ? '【暂挂 · 被更高等级号抢占】' : row.pausedReason === 'priority' ? '【暂挂 · 被优先插队抢占】' : '【暂挂 · 被急诊绿通抢占】')
            : row.priority === 'green' ? '【急诊绿通】' : row.priority === 'priority' ? '【优先插队】' : '【等待】'
        const wait = row.state === 'running'
          ? `已运行 ${fmtDuration(row.elapsedMs)}${s.clinicClosed ? '（跑完本轮后停止）' : ''}`
          : row.state === 'held'
            ? `已暂停 ${fmtDuration(row.heldAt ? Math.max(0, Date.now() - row.heldAt) : 0)}`
          : row.state === 'suspended'
            ? `已停诊 ${fmtDuration(row.suspendedMs ?? 0)}`
            : `已等待 ${fmtDuration(row.waitedMs ?? 0)}`
        const place = row.state === 'suspended' ? '停诊名单' : row.state === 'held' ? '暂停出诊' : row.tempDoctor === true ? '临时出诊' : `第${row.position}位`
        const moved = row.state === 'suspended' && row.reopenedFrom ? `（原号 ${row.reopenedFrom}）` : row.state === 'waiting' && row.rescheduledFrom ? `（改诊自 ${row.rescheduledFrom}）` : row.transferredFrom ? `（转线自 ${row.transferredFrom}）` : ''
        lines.push(`${lineMark}${place} ${row.ticket} ${level} ${tag} 会话 ${shortId(row.sessionId)}${row.summary ? ' · ' + row.summary : ''} · ${wait}${moved}`)
      }
    }
    if (s.clinicClosed) {
      const runningTickets = s.rows.filter((r) => r.state === 'running').map((r) => r.ticket).join('、')
      lines.push(s.totals.active > 0
        ? `当前停诊中：正在运行的 ${runningTickets} 会跑完本轮后正常收尾，之后不再叫新号；停诊期间不挂号。恢复出诊请说“恢复出诊”，停诊名单里的号会保留档位重新发号。`
        : `当前停诊中：不叫新号、不挂号；停诊名单还有 ${suspendedCount} 个号。恢复出诊请说“恢复出诊”，这些号会保留档位重新发号。`)
    }
    const manualPausedList = Array.isArray(s.manualPaused) ? s.manualPaused : []
    if (manualPausedList.length > 0) {
      lines.push(`暂停出诊（非挂号会话）：${manualPausedList.map((p) => shortId(p.sessionId)).join('、')} —— 已暂停自动续跑，恢复出诊或继续推进前不会自动重跑。`)
    }
    if (forSessionId) {
      const row = s.rows.find((r) => r.sessionId === forSessionId)
      if (row) {
        if (row.state === 'running') lines.push(row.tempDoctor === true ? `你的号：${row.ticket}（临时出诊 · 正在运行，不占坐诊位）` : row.holdAfterTurn === true ? `你的号：${row.ticket}（正在运行；已标记「本轮结束后暂停出诊」，不会打断当前回合，结束后保留原号停诊）` : `你的号：${row.ticket}（正在运行，第 ${row.position} 位）`)
        else if (row.state === 'held') lines.push(`你的号：${row.ticket}（已暂停出诊 · 保留原号；不占坐诊位、不叫号；恢复出诊或继续推进后回到等待队列）`)
        else if (row.state === 'suspended') {
          lines.push(`你的号：${row.ticket}（已停诊；恢复出诊后会保留原档位重新发号，并自动回到等待队列）`)
        }
        else if (row.state === 'paused') {
          lines.push(row.pausedReason === 'restart'
            ? `你的号：${row.ticket}（DSH 重启前叫到过、还没完成；已保留原号并回到队首，轮到时会自动续跑）`
            : `你的号：${row.ticket}（${row.level ?? levelLabel(row.priority, row.grade, row.line)}，被${row.pausedReason === 'priority' ? '优先插队' : row.pausedReason === 'grade' ? '更高等级号' : '绿通'}暂挂，结束后自动恢复）`)
        }
        else lines.push(`你的号：${row.ticket}（当前排第 ${row.position} 位，前面还有 ${row.ahead} 个号，预计等待${formatDuration(estimateSeconds(row.ahead))}）`)
      } else {
        const mp = manualPausedList.find((p) => p.sessionId === forSessionId)
        lines.push(mp ? '你的会话目前不在队列里（已暂停出诊；恢复出诊或继续推进后可继续）。' : '你的会话目前不在队列里。')
      }
    }
    lines.push(`平均每个号${formatDuration(s.avgSeconds)}；叫号提前提醒阈值：前面剩 ${config.nearThreshold} 位；绿通抢占：${config.preemptOnGreen ? '开' : '关'}；高等级/优先插队抢占较低档位运行号：${config.preemptOnPriority ? '开' : '关'}。`)
    lines.push(`自动续跑：${config.autoRecover ? '开' : '关'}（太长类中断→${config.autoNewSessionOnOverflow ? '原工作区新建会话续跑' : '不处理'}；最多 ${config.autoRecoverMaxAttempts} 次）`)
    return lines.join('\n')
  }

  // ── 事件 ────────────────────────────────────────────────────────────

  /**
   * 运行中的号改号后，当前回合正常跑完；收到 turn/end 时暂停并转入等待队列：
   * 保留新号码/档位/任务/原入队时间，按新票号重新排队；freezeArmed=true 阻止后续 step 自动续跑，
   * 直到队列重新叫号（callNext）才以新回合继续。不走 completed 历史，也不触发自动续跑。
   */
  function requeueAfterTurnActive(a, reason = '') {
    if (!a || !actives().includes(a)) return null
    const entry = {
      ticket: a.ticket,
      line: lineOf(a),
      sessionId: a.sessionId,
      summary: a.summary,
      priority: a.priority,
      grade: gradeOf(a),
      enqueuedAt: a.enqueuedAt ?? a.startedAt,
      afterSessionId: null,
      gate: false,
      freezeArmed: true,
    }
    if (typeof a.renumberedFrom === 'string' && /^[AB]\d+$/.test(a.renumberedFrom)) entry.renumberedFrom = a.renumberedFrom
    removeActive(a)
    insertWaitingBack(state, entry)
    sortWaiting(state)
    persist()
    emitChanged()
    maybeNearNotify()
    log(`renumber: active ${entry.ticket} (${entry.sessionId}) turn ended${reason ? ` (${reason})` : ''} -> paused and waiting for call again`)
    schedule(20)
    return entry
  }

  function onSessionEvent(session, event) {
    if (disposed) return
    const sid = session?.id
    if (!sid) return
    lastEventAt.set(sid, Date.now())
    const type = event?.type
    if (type === 'turn/end') {
      const renumbered = findActive({ sessionId: sid })
      if (renumbered && renumbered.requeueAfterTurn === true && renumbered.status !== 'preempted') {
        requeueAfterTurnActive(renumbered, event?.data?.reason)
        return
      }
      const w = state.waiting.find((t) => t.sessionId === sid)
      if (w && w.freezeArmed !== true) {
        w.freezeArmed = true
        persist()
        emitChanged()
      }
      autoRecoverOnTurnEnd(sid, event?.data?.reason)
      schedule(260)
      return
    }
    if (type === 'assistant/message') {
      const active = findActive({ sessionId: sid })
      if (active && active.observedRunning !== true) {
        active.observedRunning = true
      }
    }
    if (type === 'turn/start' || type === 'step/start' || type === 'user/message' || type === 'tool/call' || type === 'tool/result') {
      schedule(260)
    }
  }

  function onStatus(sessionId, isRunning) {
    if (disposed) return
    const sid = String(sessionId ?? '')
    if (sid === '') return
    running.set(sid, isRunning === true)
    lastEventAt.set(sid, Date.now())
    if (isRunning === true) {
      const active = findActive({ sessionId: sid })
      if (active) {
        if (active.status === 'calling') active.status = 'running'
        active.observedRunning = true
      }
    }
    schedule(220)
  }

  function onAgentStatus(payload) {
    const agent = payload?.agent ?? payload
    const sid = agent?.id ?? payload?.sessionId
    if (sid) onStatus(sid, payload?.status === 'running')
  }

  async function onPreStep(payload, next) {
    try {
      const sid = payload?.agent?.id
      if (sid && config.enabled && config.freezeWaiting) {
        const w = state.waiting.find((t) => t.sessionId === sid && t.freezeArmed === true)
        if (w) {
          log(`freeze: reject step for waiting ${w.ticket} (${sid})`)
          return { kind: 'reject' }
        }
        const suspended = findSuspended({ sessionId: sid })
        if (suspended) {
          log(`freeze: reject step for suspended ${suspended.ticket} (${sid})`)
          return { kind: 'reject' }
        }
      }
    } catch (error) {
      log('pre-step guard error:', String(error?.message || error))
    }
    return next()
  }

  async function tick() {
    if (disposed || !config.enabled) return
    const ids = new Set()
    for (const a of actives()) ids.add(a.sessionId)
    for (const t of state.waiting) {
      ids.add(t.sessionId)
      if (t.afterSessionId) ids.add(t.afterSessionId)
    }
    for (const t of suspendedList()) ids.add(t.sessionId)
    for (const r of (state.reserved ?? [])) ids.add(r.sessionId)
    for (const id of ids) {
      try {
        const c = controller()
        if (!c || typeof c.state !== 'function') continue
        const st = await c.state({ sessionId: id }, abortAfter(4000))
        running.set(id, st?.running === true)
      } catch {
        /* 会话可能已不存在 */
      }
    }
    schedule(20)
  }

  /** 会话是否在挂号系统里（active / waiting / reserved 任一命中）。 */
  function isManagedSession(sessionId) {
    const sid = String(sessionId ?? '').trim()
    if (sid === '') return false
    if (findActive({ sessionId: sid })) return true
    if (state.waiting.some((t) => t.sessionId === sid)) return true
    if (suspendedList().some((t) => t.sessionId === sid)) return true
    if (Array.isArray(state.reserved) && state.reserved.some((r) => r.sessionId === sid)) return true
    return false
  }

  /**
   * 无人值守：凡是进入挂号系统的会话遇到提问，自动按推荐/最稳妥选项回答。
   * 带 intent 的审批/计划评审不接管，交回 next()。
   */
  function onUserQuestionsRequest(request, next) {
    try {
      const agent = request?.agent
      const sid = String(agent?.session?.header?.id ?? agent?.id ?? request?.sessionId ?? '')
      if (sid !== '' && config.enabled && isManagedSession(sid)) {
        const answer = pickUnattendedAnswers(request?.questions)
        if (answer) {
          log(`unattended: auto-answered ${answer.answers.length} question(s) for ${shortId(sid)}`)
          return Promise.resolve(answer)
        }
      }
    } catch (error) {
      log('unattended hook error:', String(error?.message || error))
    }
    return typeof next === 'function' ? next() : Promise.resolve({ answers: [] })
  }

  // 供超窗续跑插件查询「这个会话是否正由排号系统管理」，避免同一轮 422 两边各建一个会话。
  const queueBridge = Object.freeze({
    version: 1,
    plugin: '@duma520/dsh-queue',
    ownsSession: (sessionId) => !disposed && config.enabled === true && isManagedSession(sessionId),
  })

  function dispose() {
    if (disposed) return
    disposed = true
    try {
      if (globalThis[Symbol.for('duma520.dshQueue')] === queueBridge) delete globalThis[Symbol.for('duma520.dshQueue')]
    } catch {
      /* ignore */
    }
    if (debounceTimer) clearTimeout(debounceTimer)
    if (tickTimer) clearInterval(tickTimer)
    debounceTimer = null
    tickTimer = null
    for (const off of offs) {
      try {
        if (typeof off === 'function') off()
      } catch {
        /* ignore */
      }
    }
    offs.length = 0
  }

  // 注册事件订阅（容错：某个事件在当前 DSH 版本不存在时不影响其余订阅）
  const offs = []
  const subscribe = (name, handler, opts) => {
    try {
      const off = opts ? ctx.on(name, handler, opts) : ctx.on(name, handler)
      if (typeof off === 'function') offs.push(off)
      else if (off && typeof off.dispose === 'function') offs.push(() => off.dispose())
    } catch (error) {
      log(`subscribe ${name} failed:`, String(error?.message || error))
    }
  }
  subscribe('session/event', onSessionEvent)
  subscribe('api-session/status', onStatus)
  subscribe('agent/status', onAgentStatus)
  subscribe('agent/pre-step', onPreStep)
  // 放在其他提问处理器之前：挂号系统里的会话优先被无人值守接管。
  subscribe('user-questions/request', onUserQuestionsRequest, { prepend: true })
  tickTimer = setInterval(() => { void tick() }, 20000)
  if (typeof tickTimer.unref === 'function') tickTimer.unref()
  schedule(60)
  try {
    globalThis[Symbol.for('duma520.dshQueue')] = queueBridge
  } catch {
    /* ignore */
  }

  return {
    getConfig: () => ({ ...config, notifyTriggers: { ...config.notifyTriggers } }),
    getState: () => state,
    snapshot: () => snap(),
    renderStatus,
    join,
    green,
    priority,
    cancel,
    reenroll,
    stop: stopClinic,
    resume: resumeClinic,
    tempCall,
    hold: holdSession,
    unhold: unholdSession,
    advance: advanceSession,
    continueNew: continueNewSession,
    reschedule,
    renumber,
    enroll,
    change,
    transfer,
    discharge,
    updateConfig,
    reloadConfig,
    evaluate,
    dispose,
    onChanged: (fn) => {
      emitter.on('changed', fn)
      return () => emitter.off('changed', fn)
    },
    /** 测试钩子：直接驱动内部事件处理器。 */
    _internals: { onSessionEvent, onStatus, onAgentStatus, onPreStep, onUserQuestionsRequest, isManagedSession, tick, isSettled, pump, maybeNearNotify, checkActive, parkPreemptedActiveSafe, findBySession, findByTicket, reserveRunningSessions, reconcileReservations, findRunningSession, reconcileOnStartup, reenroll, stopClinic, resumeClinic, reschedule, renumber, enroll, change, transfer, discharge, findSuspended, autoRecoverOnTurnEnd, performAutoRecover, createContinuationSession, autoEnrollSession, suppressAuto, resetAutoAttempts, autoAttempts, suppressedAuto, continuationPrompt, runtimeReady, rollDay, callRetries, tempCall, holdSession, unholdSession, advanceSession, continueNewSession, manualPausedEntry, manualPausedAdd, manualPausedRemove, readSessionDigest },
  }
}
