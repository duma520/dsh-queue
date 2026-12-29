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
  findBySession, findByTicket, aheadCount, totalTickets, snapshot, averageSeconds, normalizeState,
  reserveTicket, releaseReservation, ticketLabel, resetTicketsForNewDay,
  normalizeGrade, ticketRank, levelLabel, gradeLabel, priorityLabel,
} from './model.js'
import * as paths from './paths.js'
import { notify as defaultNotify } from './notify.js'
import { classifyTurnEnd, summarizeMessages, continuationPrompt, autoResumePrompt } from './recovery.js'
import { pickUnattendedAnswers, UNATTENDED_NOTE } from './unattended.js'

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

function fmtMinutes(seconds) {
  if (!Number.isFinite(seconds) || seconds <= 0) return '不到 1 分钟'
  return seconds >= 60 ? '约 ' + Math.round(seconds / 60) + ' 分钟' : '约 ' + Math.round(seconds) + ' 秒'
}

function shortId(id) {
  const s = String(id ?? '')
  return s.length > 22 ? s.slice(0, 8) + '…' + s.slice(-6) : s
}

/** 取条目等级（归一化）。 */
function gradeOf(entry) {
  return normalizeGrade(entry?.grade)
}

/** 复合档位：类别（急诊/插队/挂号）× 等级（特级/高级/普通）。 */
function rankOf(entry) {
  return ticketRank({ priority: entry?.priority, grade: gradeOf(entry) })
}

function entryLevel(entry) {
  return levelLabel(entry?.priority, entry?.grade)
}

/** 抢占原因：绿通 → green；插队或挂号高等级 → grade/priority。 */
function preemptReasonFor(entry) {
  if (entry?.priority === 'green') return 'green'
  if (entry?.priority === 'priority') return 'priority'
  return 'grade'
}

function callText(active, wasPaused) {
  const withNote = (text) => `${text}\n${UNATTENDED_NOTE}`
  // 新会话续跑（太长类中断后新建的会话）：把原任务与最后进展交接过去。
  if (active.continuation) return withNote(continuationPrompt(active))
  // 同会话自动续跑（其他异常中断后插件自己重新挂的号）。
  if (active.autoResume === true && !wasPaused) return withNote(autoResumePrompt(active))
  const summary = active.summary && active.summary.trim() !== '' ? active.summary.trim() : '（排队时没有填写任务说明）'
  const level = levelLabel(active.priority, active.grade)
  if (wasPaused) {
    const reason = active.resumeReason ?? 'preempted'
    if (reason === 'restart') {
      return withNote([
        `【排号叫号 · 重启续跑】${active.ticket} 号（${level}，原号码保留）恢复执行。`,
        `DSH 或插件刚刚重启过，你这个号之前已经被叫到、但还没完成；现在继续处理没做完的任务。`,
        `任务：${summary}`,
      ].join('\n'))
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
  return withNote([
    `【排号叫号 · 到号】${active.ticket} 号（${level}）请开始。`,
    `前一个会话已经结束，现在轮到本会话执行排队时登记的任务。`,
    `任务：${summary}`,
    `请直接开始执行；完成后正常结束即可，下一个排队会话会自动叫号。`,
  ].join('\n'))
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

  // ── 停诊 / 恢复出诊 / 改诊辅助 ───────────────────────────────────────
  const clinicClosed = () => state.clinic?.closed === true
  const suspendedList = () => (Array.isArray(state?.clinic?.suspended) ? state.clinic.suspended : [])
  const findSuspended = ({ ticket = null, sessionId = null } = {}) =>
    suspendedList().find((t) => (ticket !== null && t.ticket === ticket) || (sessionId !== null && t.sessionId === sessionId)) ?? null
  const clinicReject = (label) => ({ ok: false, code: 'clinic_closed', message: `当前停诊中，暂不受理${label}；请先说“恢复出诊”。` })

  function pushMove(type, { from = '', to = '', sessionId, summary, priority, grade, wasActive = false, at = Date.now() }) {
    if (!Array.isArray(state.moves)) state.moves = []
    state.moves.push({
      type,
      at,
      sessionId: String(sessionId ?? ''),
      summary: cleanSummary(summary),
      priority: priority === 'green' ? 'green' : priority === 'priority' ? 'priority' : 'normal',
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
      sessionId: entry.sessionId,
      summary: entry.summary,
      priority: entry.priority === 'green' ? 'green' : entry.priority === 'priority' ? 'priority' : 'normal',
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
      sessionId: item.sessionId,
      summary: item.summary,
      priority: item.priority === 'green' ? 'green' : item.priority === 'priority' ? 'priority' : 'normal',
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
      emitter.emit('changed', snapshot(state))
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

  /** 全局门控：找任意一个正在运行的顶层会话（可排除一个）。 */
  async function findRunningSession(exceptId = null) {
    const ids = await listRunningTopLevel()
    for (const id of ids) {
      if (exceptId !== null && id === exceptId) continue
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
    const a = state.active
    if (!a) return
    if (a.status === 'preempted') return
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
    if (liveRunning) return
    const now = Date.now()
    if (clinicClosed()) {
      const item = makeSuspended({ ...a, grade: gradeOf(a) }, now)
      if (!findSuspended({ ticket: item.ticket, sessionId: item.sessionId })) state.clinic.suspended.push(item)
      state.active = null
      pushMove('suspend', { from: item.ticket, sessionId: item.sessionId, summary: item.summary, priority: item.priority, grade: item.grade, wasActive: true, at: now })
      persist()
      emitChanged()
      log(`startup: clinic closed, active ${item.ticket} -> suspended list (${item.sessionId})`)
      return
    }
    const entry = {
      ticket: a.ticket,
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
    insertWaitingFront(state, entry)
    state.active = null
    persist()
    emitChanged()
    log(`startup: restart resume queued ${entry.ticket} -> ${entry.sessionId}`)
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
      if (t.paused || t.priority === 'green' || t.nearNotified === true) continue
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

  async function checkActive() {
    const a = state.active
    if (!a) return true
    if (a.status === 'preempted') {
      // 绿通抢占后立刻暂挂：不能等被抢占会话把回合/目标轮次收尾完，否则它收尾多久、
      // 队列就显示“暂无运行中的号”多久，后面的号全部停摆（2026-12-28 线上问题）。
      const reason = ['green', 'priority', 'grade'].includes(a.preemptedBy) ? a.preemptedBy : 'green'
      const parked = parkPreemptedActiveSafe(a.sessionId, reason)
      persist()
      if (parked) {
        emitChanged()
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
      return true
    }
    const settled = await isSettled(a.sessionId)
    if (!settled) return false
    if (a.status === 'calling' && Date.now() - a.startedAt < 700 && a.observedRunning !== true) {
      schedule(700 - (Date.now() - a.startedAt) + 30)
      return false
    }
    const row = finishActive(state, { outcome: 'completed' })
    persist()
    emitChanged()
    if (row) {
      safeNotify('done', { ticket: row.ticket, sessionId: row.sessionId, summary: row.summary, nextTicket: state.waiting[0]?.ticket ?? null })
    }
    maybeNearNotify()
    return true
  }

  function parkPreemptedActiveSafe(sessionId, reason = 'green') {
    // active 被标记 preempted 时，sessionId 仍然是它自己
    const a = state.active
    if (!a || a.sessionId !== sessionId) return null
    const base = {
      ticket: a.ticket,
      sessionId: a.sessionId,
      summary: a.summary,
      priority: a.priority,
      grade: gradeOf(a),
      enqueuedAt: a.enqueuedAt ?? a.startedAt,
    }
    if (clinicClosed()) {
      const item = makeSuspended(base, Date.now())
      state.clinic.suspended.push(item)
      state.active = null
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
    insertWaitingFront(state, entry)
    state.active = null
    return entry
  }

  /** 叫号投递失败时把 active 原样放回等待队首：号码不变、暂挂/续跑/交接标记都保留。 */
  function requeueActiveToWaitingFront(active, wasPaused) {
    const a = state.active
    if (!a || !active || a.ticket !== active.ticket || a.sessionId !== active.sessionId) return false
    const entry = {
      ticket: a.ticket,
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
    insertWaitingFront(state, entry)
    state.active = null
    return true
  }

  async function callNext() {
    const wasPaused = state.waiting[0].paused === true
    const active = takeNextAsActive(state, Date.now())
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
        const failed = takeFailedActiveError(ticket, message)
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
    const notifyVars = { ticket, sessionId, summary: active.summary, grade: gradeOf(active), level: entryLevel(active) }
    if (!wasPaused) safeNotify('called', { ...notifyVars, total: totalTickets(state) })
    else safeNotify('paused', { ...notifyVars, resume: true, ahead: 0, reason: active.resumeReason ?? 'green' })
    maybeNearNotify()
    return 'stop'
  }

  function takeFailedActiveError(ticket, message) {
    if (!state.active || state.active.ticket !== ticket) return null
    const a = state.active
    const row = {
      ticket: a.ticket, sessionId: a.sessionId, summary: a.summary, priority: a.priority, grade: gradeOf(a),
      startedAt: a.startedAt, finishedAt: Date.now(), durationMs: 0, outcome: 'error', error: message.slice(0, 200),
    }
    state.history.push(row)
    if (state.history.length > 100) state.history = state.history.slice(-100)
    state.active = null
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
    for (let guard = 0; guard < 200; guard += 1) {
      if (!config.enabled) return
      if (state.active) {
        const progressed = await checkActive()
        if (progressed !== true) return
        if (clinicClosed()) return
        continue
      }
      if (clinicClosed()) return
      const next = state.waiting[0]
      if (!next) return
      if (next.gate && next.afterSessionId) {
        const settled = await isSettled(next.afterSessionId)
        if (!settled) return
        next.gate = false
        persist()
        emitChanged()
      }
      // 队头号本身正在运行（典型：急诊绿通在正在运行的会话里发起，或被抢占会话还在收尾的时候）：
      // 它本就占着窗口，直接登记为“正在叫号/运行中”，不要被“有会话在运行”的门控挡回等待队列；
      // 等它这一轮结束再由 checkActive 正常完结、叫下一位。
      if (next.paused !== true && await isSessionLiveRunning(next.sessionId)) {
        const active = takeNextAsActive(state, Date.now())
        active.status = 'running'
        active.observedRunning = true
        persist()
        emitChanged()
        log(`called ${active.ticket} -> ${active.sessionId} (already running)`)
        safeNotify('called', { ticket: active.ticket, sessionId: active.sessionId, summary: active.summary, total: totalTickets(state), grade: gradeOf(active), level: entryLevel(active) })
        maybeNearNotify()
        return
      }
      // 全局门控：只要还有别的顶层会话正在运行（含本号自己的回合还没彻底结束），就先不叫号。
      const busySid = await findRunningSession()
      if (busySid) {
        running.set(busySid, true)
        return
      }
      const res = await callNext()
      if (res === 'continue') continue
      return
    }
  }

  // ── 对外动作 ────────────────────────────────────────────────────────

  /**
   * 标记当前 active 为被抢占并触发会话取消：暂停原会话、记下原因，
   * 真正的暂挂入队由 checkActive() → parkPreemptedActiveSafe() 完成。
   * @returns {{ticket:string,sessionId:string,summary:string,priority:string,grade:string,level:string,reason:string}|null}
   */
  function markPreempted(reason) {
    const a = state.active
    if (!a) return null
    const normalized = ['green', 'priority', 'grade'].includes(reason) ? reason : 'green'
    const info = {
      ticket: a.ticket, sessionId: a.sessionId, summary: a.summary,
      priority: a.priority, grade: gradeOf(a), level: entryLevel(a), reason: normalized,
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

  async function join({ sessionId, afterSessionId = null, summary = '', priority = 'normal', grade = 'ordinary' } = {}) {
    return serial(async () => {
      const now = Date.now()
      rollDay()
      if (clinicClosed()) return clinicReject('挂号')
      // 占位发号：先给当前正在运行的会话（含自己）预留号，新来的号排在它们后面。
      try {
        await reserveRunningSessions(now)
      } catch (error) {
        log('reserveRunningSessions failed:', String(error?.message || error))
      }
      if (!findBySession(state, sessionId)) reserveTicket(state, { sessionId, now })
      const r = addTicket(state, { sessionId, summary, priority, grade, afterSessionId, now: Date.now() })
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
            if (entry && entry !== state.active) {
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
      // 高等级号入队：如果比当前运行号的复合档位更高，按配置抢占并暂挂它（绿通走 preemptOnGreen，其余走高等级/插队开关 preemptOnPriority）。
      let preempt = null
      if (entry && state.active && state.active.ticket !== entry.ticket && state.active.status !== 'preempted') {
        const enabled = entry.priority === 'green' ? config.preemptOnGreen : config.preemptOnPriority
        if (enabled && rankOf(entry) > rankOf(state.active)) preempt = markPreempted(preemptReasonFor(entry))
      }
      if (priority !== 'green') {
        safeNotify('enqueued', {
          ticket: r.ticket, sessionId, summary,
          position: r.position, ahead: r.ahead, total: r.total,
          estimateSeconds: estimateSeconds(r.ahead),
          grade: entry ? gradeOf(entry) : normalizeGrade(grade),
          level: entry ? entryLevel(entry) : levelLabel(priority, grade),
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
        level: entry ? entryLevel(entry) : levelLabel(priority, grade),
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
      if (promoted && state.active && state.active.ticket !== r.ticket && state.active.status !== 'preempted' && config.preemptOnGreen && incomingRank > rankOf(state.active)) {
        preempt = markPreempted('green')
      }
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
      if (promoted && state.active && state.active.ticket !== r.ticket && state.active.status !== 'preempted') {
        const enabled = promoted.priority === 'green' ? config.preemptOnGreen : config.preemptOnPriority
        if (enabled && incomingRank > rankOf(state.active)) preempt = markPreempted(preemptReasonFor(promoted))
      }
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
      if (state.active === target) {
        const wasPreempted = target.status === 'preempted'
        const row = finishActive(state, { outcome: 'cancelled' })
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
        safeNotify('done', { ticket: row?.ticket ?? target.ticket, sessionId: target.sessionId, summary: target.summary, nextTicket: state.waiting[0]?.ticket ?? null })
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
        return { ok: false, code: 'clinic_suspended', ticket: suspended.ticket, message: `你的 ${suspended.ticket} 号已停诊；恢复出诊后会按原档位重新发号，无需重复挂号` }
      }
      suppressAuto(sid, 60000)
      resetAutoAttempts(sid)
      overflowHandled.delete(sid)
      const now = Date.now()
      let old = null
      let wasActive = false
      if (state.active && state.active.sessionId === sid) {
        old = state.active
        wasActive = true
        state.active = null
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
        state.seq += 1
        ticket = ticketLabel(state.seq)
      }
      const entry = {
        ticket,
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
        return { ok: false, code: 'already_closed', message: `当前已经在停诊中（停诊名单 ${suspendedList().length} 个号）` }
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
      if (state.active && state.active.status === 'preempted') {
        const a = state.active
        state.active = null
        const item = makeSuspended(a, now)
        state.clinic.suspended.push(item)
        pushMove('suspend', { from: item.ticket, sessionId: item.sessionId, summary: item.summary, priority: item.priority, grade: item.grade, wasActive: true, at: now })
        moved.push({ ticket: item.ticket, sessionId: item.sessionId, summary: item.summary, priority: item.priority, grade: item.grade, level: entryLevel(item) })
      }
      const active = state.active
        ? { ticket: state.active.ticket, sessionId: state.active.sessionId, summary: state.active.summary, priority: state.active.priority, grade: gradeOf(state.active), level: entryLevel(state.active) }
        : null
      const clearedReserved = Array.isArray(state.reserved) ? state.reserved.length : 0
      state.reserved = []
      persist()
      emitChanged()
      log(`clinic stop: suspended=${moved.length} active=${active?.ticket ?? '-'} clearedReserved=${clearedReserved}`)
      return { ok: true, closed: true, suspendedCount: moved.length, moved, active, clearedReserved }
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
        return { ok: false, code: 'not_closed', message: '当前没有停诊' }
      }
      const now = Date.now()
      const suspended = [...suspendedList()]
      state.clinic.suspended = []
      state.clinic.closed = false
      state.clinic.closedAt = 0
      const assignments = []
      for (const item of suspended) {
        state.seq += 1
        const ticket = ticketLabel(state.seq)
        const entry = reissuedEntry(item, ticket, now)
        state.waiting.push(entry)
        pushMove('reopen', { from: item.ticket, to: ticket, sessionId: item.sessionId, summary: item.summary, priority: item.priority, grade: item.grade, at: now })
        assignments.push({ from: item.ticket, to: ticket, sessionId: item.sessionId, summary: item.summary, priority: entry.priority, grade: entry.grade, level: levelLabel(entry.priority, entry.grade) })
      }
      sortWaiting(state)
      persist()
      emitChanged()
      maybeNearNotify()
      const active = state.active
        ? { ticket: state.active.ticket, sessionId: state.active.sessionId, summary: state.active.summary, priority: state.active.priority, grade: gradeOf(state.active), level: entryLevel(state.active) }
        : null
      log(`clinic resume: reissued=${assignments.length}${assignments.length ? ' ' + assignments.map((x) => `${x.from}->${x.to}`).join(' ') : ''}`)
      schedule(20)
      return { ok: true, resumed: assignments.length, assignments, active }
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
        wasActive = state.active === old
      } else if (state.active && state.active.sessionId === sid) {
        old = state.active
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
      const nextPriority = old.priority === 'green' ? 'green' : old.priority === 'priority' ? 'priority' : 'normal'
      const nextGrade = gradeOf(old)
      const text = cleanSummary(summary) || cleanSummary(old.summary) || ''
      if (wasActive) {
        state.active = null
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
      state.seq += 1
      const newTicket = ticketLabel(state.seq)
      const entry = {
        ticket: newTicket,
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
      pushMove('reschedule', { from: oldTicket, to: newTicket, sessionId: targetSid, summary: text, priority: nextPriority, grade: nextGrade, wasActive, at: now })
      persist()
      emitChanged()
      maybeNearNotify()
      const ahead = aheadCount(state, newTicket)
      const position = ahead + 1
      const total = totalTickets(state)
      const level = levelLabel(nextPriority, nextGrade)
      log(`reschedule ${oldTicket} -> ${newTicket} (${targetSid})${wasActive ? ' [was active]' : ''}${wasPaused ? ' [was paused]' : ''}`)
      safeNotify('enqueued', { ticket: newTicket, sessionId: targetSid, summary: text, position, ahead, total, estimateSeconds: estimateSeconds(ahead), grade: nextGrade, level })
      schedule(20)
      return {
        ok: true, ticket: newTicket, oldTicket, sessionId: targetSid, wasActive, wasPaused,
        priority: nextPriority, grade: nextGrade, level, position, ahead, total, summary: text,
      }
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
    if (!activeHere || state.active !== activeHere) return
    const row = takeFailedActiveError(activeHere.ticket, `${cls.label}${note}`)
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
    if (clinicClosed()) {
      log(`auto-recover skipped ${sid}: clinic closed`)
      return
    }
    const cls = classifyTurnEnd(reason)
    if (!cls.interruption) {
      if (reason?.kind === 'completed') resetAutoAttempts(sid)
      return
    }
    if (!isTopLevelSession(sid)) return
    const activeHere = state.active && state.active.sessionId === sid ? state.active : null
    // 绿通抢占暂挂中的号由 pump 负责恢复（抢占时的 aborted 已被 suppressAuto 抑制）
    if (activeHere && activeHere.status === 'preempted') return
    // 还没叫到号、只是排在等待里的会话（例如它自己的登记回合出错）：保留原号，不重复挂
    if (!activeHere && findBySession(state, sid)) return
    if (isAutoSuppressed(sid)) {
      log(`auto-recover skipped ${sid}: suppressed (${cls.label})`)
      return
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
    const delay = Math.max(0, Number(config.autoRecoverDelayMs) || 0)
    if (activeHere) dropInterruptedActive(activeHere, cls)
    log(`auto-recover scheduled ${sid}: ${cls.label}${cls.overflow ? ' [new-session]' : ''} attempt ${attemptNo}/${max} in ${delay}ms`)
    const timer = setTimeout(() => {
      void serial(async () => {
        try {
          await performAutoRecover(sid, cls, attemptNo)
        } catch (error) {
          log(`auto-recover error ${sid}:`, String(error?.stack || error))
        }
      })
    }, delay)
    if (typeof timer.unref === 'function') timer.unref()
  }

  async function performAutoRecover(sid, cls, attemptNo) {
    if (disposed || !config.enabled || !config.autoRecover) return
    if (clinicClosed()) {
      log(`auto-recover skipped ${sid}: clinic closed`)
      return
    }
    if (findBySession(state, sid)) return
    if (state.active && state.active.sessionId === sid) return
    if (findSuspended({ sessionId: sid })) return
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
    if (cls.overflow) await createContinuationSession(sid, cls, attemptNo)
    else await autoEnrollSession(sid, cls, attemptNo)
  }

  /** 同一个会话重新挂号续跑（其他异常中断）。 */
  async function autoEnrollSession(sid, cls, attemptNo) {
    if (clinicClosed()) {
      log(`auto-enroll skipped ${sid}: clinic closed`)
      return
    }
    rollDay()
    const now = Date.now()
    let taskSummary = ''
    try {
      const ss = sessionsService()
      const sess = ss && typeof ss.get === 'function' ? ss.get(sid) : undefined
      const msgs = sess && typeof sess.deriveMessages === 'function' ? sess.deriveMessages() : []
      taskSummary = summarizeMessages(msgs, { maxTask: 160, maxProgress: 0 }).task
    } catch (error) {
      log(`auto-enroll: deriveMessages failed ${sid}:`, String(error?.message || error))
    }
    try {
      await reserveRunningSessions(now)
    } catch (error) {
      log('reserveRunningSessions failed:', String(error?.message || error))
    }
    if (findBySession(state, sid)) return
    let ticket = consumeReservedTicket(sid)
    if (ticket === '') {
      state.seq += 1
      ticket = ticketLabel(state.seq)
    }
    const summary = cleanSummary(taskSummary ? `自动续跑：${taskSummary}` : `自动续跑（上次中断：${cls.label}）`)
    const entry = {
      ticket, sessionId: sid, summary, priority: 'normal', grade: 'ordinary',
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
    safeNotify('enqueued', { ticket, sessionId: sid, summary, position, ahead, total, estimateSeconds: estimateSeconds(ahead), grade: 'ordinary', level: levelLabel('normal', 'ordinary') })
    log(`auto-enroll ${ticket} -> ${sid} [${cls.label}] attempt ${attemptNo}/${config.autoRecoverMaxAttempts}`)
    schedule(20)
  }

  /** 在原工作区新建会话，接替因为「太长」而中断的任务，并把它挂进队列。 */
  async function createContinuationSession(srcSid, cls, attemptNo) {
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
              await performAutoRecover(srcSid, cls, attemptNo)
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
    try {
      await reserveRunningSessions(now)
    } catch (error) {
      log('reserveRunningSessions failed:', String(error?.message || error))
    }
    if (findBySession(state, newSid)) return
    let ticket = consumeReservedTicket(newSid)
    if (ticket === '') {
      state.seq += 1
      ticket = ticketLabel(state.seq)
    }
    const summary = cleanSummary(task ? `新会话续跑：${task.slice(0, 60)}` : '新会话续跑（上下文过长）')
    const entry = {
      ticket, sessionId: newSid, summary, priority: 'normal', grade: 'ordinary',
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
    safeNotify('enqueued', { ticket, sessionId: newSid, summary, position, ahead, total, estimateSeconds: estimateSeconds(ahead), grade: 'ordinary', level: levelLabel('normal', 'ordinary') })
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
    const s = snapshot(state)
    const lines = []
    const suspendedCount = s.totals.suspended ?? 0
    lines.push(`排号叫号：${config.enabled ? '运行中' : '已停用'}${s.clinicClosed ? ' ｜ 停诊中（不挂号、不叫新号）' : ''} ｜ 共 ${s.totals.total} 个号（运行 ${s.totals.active} · 等待 ${s.totals.waiting} · 优先 ${s.totals.priority ?? 0} · 暂挂 ${s.totals.paused} · 绿通 ${s.totals.green} · 占号 ${s.totals.reserved ?? 0}${suspendedCount ? ` · 停诊 ${suspendedCount}` : ''}）`)
    if (s.rows.length === 0) {
      lines.push('队列里还没有号。')
    } else {
      for (const row of s.rows) {
        const level = row.level ?? levelLabel(row.priority, row.grade)
        const tag = row.state === 'suspended'
          ? '【已停诊 · 待恢复出诊后重发号】'
          : row.state === 'running'
          ? '【正在运行】'
          : row.state === 'paused'
            ? (row.pausedReason === 'restart'
              ? '【暂挂 · 重启续跑】'
              : row.pausedReason === 'grade' ? '【暂挂 · 被更高等级号抢占】' : row.pausedReason === 'priority' ? '【暂挂 · 被优先插队抢占】' : '【暂挂 · 被急诊绿通抢占】')
            : row.priority === 'green' ? '【急诊绿通】' : row.priority === 'priority' ? '【优先插队】' : '【等待】'
        const wait = row.state === 'running'
          ? `已运行 ${fmtDuration(row.elapsedMs)}${s.clinicClosed ? '（跑完本轮后停止）' : ''}`
          : row.state === 'suspended'
            ? `已停诊 ${fmtDuration(row.suspendedMs ?? 0)}`
            : `已等待 ${fmtDuration(row.waitedMs ?? 0)}`
        const place = row.state === 'suspended' ? '停诊名单' : `第${row.position}位`
        const moved = row.state === 'suspended' && row.reopenedFrom ? `（原号 ${row.reopenedFrom}）` : row.state === 'waiting' && row.rescheduledFrom ? `（改诊自 ${row.rescheduledFrom}）` : ''
        lines.push(`${place} ${row.ticket} ${level} ${tag} 会话 ${shortId(row.sessionId)}${row.summary ? ' · ' + row.summary : ''} · ${wait}${moved}`)
      }
    }
    if (s.clinicClosed) {
      lines.push(s.totals.active > 0
        ? `当前停诊中：正在运行的 ${s.rows.find((r) => r.state === 'running')?.ticket ?? ''} 会跑完本轮后正常收尾，之后不再叫新号；停诊期间不挂号。恢复出诊请说“恢复出诊”，停诊名单里的号会保留档位重新发号。`
        : `当前停诊中：不叫新号、不挂号；停诊名单还有 ${suspendedCount} 个号。恢复出诊请说“恢复出诊”，这些号会保留档位重新发号。`)
    }
    if (forSessionId) {
      const row = s.rows.find((r) => r.sessionId === forSessionId)
      if (row) {
        if (row.state === 'running') lines.push(`你的号：${row.ticket}（正在运行，第 ${row.position} 位）`)
        else if (row.state === 'suspended') {
          lines.push(`你的号：${row.ticket}（已停诊；恢复出诊后会保留原档位重新发号，并自动回到等待队列）`)
        }
        else if (row.state === 'paused') {
          lines.push(row.pausedReason === 'restart'
            ? `你的号：${row.ticket}（DSH 重启前叫到过、还没完成；已保留原号并回到队首，轮到时会自动续跑）`
            : `你的号：${row.ticket}（${row.level ?? levelLabel(row.priority, row.grade)}，被${row.pausedReason === 'priority' ? '优先插队' : row.pausedReason === 'grade' ? '更高等级号' : '绿通'}暂挂，结束后自动恢复）`)
        }
        else lines.push(`你的号：${row.ticket}（当前排第 ${row.position} 位，前面还有 ${row.ahead} 个号，预计等待${fmtMinutes(estimateSeconds(row.ahead))}）`)
      } else {
        lines.push('你的会话目前不在队列里。')
      }
    }
    lines.push(`平均每个号约 ${fmtMinutes(s.avgSeconds)}；叫号提前提醒阈值：前面剩 ${config.nearThreshold} 位；绿通抢占：${config.preemptOnGreen ? '开' : '关'}；高等级/优先插队抢占较低档位运行号：${config.preemptOnPriority ? '开' : '关'}。`)
    lines.push(`自动续跑：${config.autoRecover ? '开' : '关'}（太长类中断→${config.autoNewSessionOnOverflow ? '原工作区新建会话续跑' : '不处理'}；最多 ${config.autoRecoverMaxAttempts} 次）`)
    return lines.join('\n')
  }

  // ── 事件 ────────────────────────────────────────────────────────────

  function onSessionEvent(session, event) {
    if (disposed) return
    const sid = session?.id
    if (!sid) return
    lastEventAt.set(sid, Date.now())
    const type = event?.type
    if (type === 'turn/end') {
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
      if (state.active && state.active.sessionId === sid && state.active.observedRunning !== true) {
        state.active.observedRunning = true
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
    if (isRunning === true && state.active && state.active.sessionId === sid) {
      if (state.active.status === 'calling') state.active.status = 'running'
      state.active.observedRunning = true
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
    if (state.active) ids.add(state.active.sessionId)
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
    if (state.active && state.active.sessionId === sid) return true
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

  function dispose() {
    if (disposed) return
    disposed = true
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

  return {
    getConfig: () => ({ ...config, notifyTriggers: { ...config.notifyTriggers } }),
    getState: () => state,
    snapshot: () => snapshot(state),
    renderStatus,
    join,
    green,
    priority,
    cancel,
    reenroll,
    stop: stopClinic,
    resume: resumeClinic,
    reschedule,
    updateConfig,
    reloadConfig,
    evaluate,
    dispose,
    onChanged: (fn) => {
      emitter.on('changed', fn)
      return () => emitter.off('changed', fn)
    },
    /** 测试钩子：直接驱动内部事件处理器。 */
    _internals: { onSessionEvent, onStatus, onAgentStatus, onPreStep, onUserQuestionsRequest, isManagedSession, tick, isSettled, pump, maybeNearNotify, checkActive, parkPreemptedActiveSafe, findBySession, findByTicket, reserveRunningSessions, reconcileReservations, findRunningSession, reconcileOnStartup, reenroll, stopClinic, resumeClinic, reschedule, findSuspended, autoRecoverOnTurnEnd, performAutoRecover, createContinuationSession, autoEnrollSession, suppressAuto, resetAutoAttempts, autoAttempts, suppressedAuto, continuationPrompt, runtimeReady, rollDay, callRetries },
  }
}
