/**
 * scaffold/test_queue.mjs —— @duma520/dsh-queue 离线回归（不连 DSH，也不发真通知）。
 *
 * 运行：node scaffold/test_queue.mjs
 * 覆盖：取号/派号、按上一个会话ID排队（链式）、门控（上一个不在队列里）、
 *       等待冻结（agent/pre-step reject）、到号投递、绿通抢占与暂挂恢复、
 *       即将到号提醒、通知触发开关、状态持久化与重载恢复。
 */
import assert from 'node:assert/strict'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { pathToFileURL } from 'node:url'

const here = path.dirname(new URL(import.meta.url).pathname.replace(/^\/([A-Za-z]:)/, '$1'))
const root = path.resolve(here, '..')
const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'dsh-queue-test-'))
process.env.DSH_QUEUE_DIR = tmp

const load = (rel) => import(pathToFileURL(path.join(root, rel)).href)
const model = await load('lib/model.js')
const paths = await load('lib/paths.js')
const { createQueueService } = await load('lib/service.js')
const recovery = await load('lib/recovery.js')

const sleep = (ms) => new Promise((r) => setTimeout(r, ms))
async function waitFor(predicate, timeout = 4000, label = 'condition') {
  const start = Date.now()
  while (Date.now() - start < timeout) {
    if (await predicate()) return true
    await sleep(25)
  }
  throw new Error('timeout waiting for ' + label)
}

// ── 假环境 ─────────────────────────────────────────────────────────────
function makeEnv(sessions) {
  const handlers = new Map()
  const calls = []
  const live = new Map()
  for (const [id, opts] of Object.entries(sessions ?? {})) {
    live.set(id, { live: opts.live !== false, running: opts.running === true, queue: [], pendingInput: [] })
  }
  const ctx = {
    on(name, fn) {
      if (!handlers.has(name)) handlers.set(name, [])
      handlers.get(name).push(fn)
      return () => {
        const list = handlers.get(name) ?? []
        const i = list.indexOf(fn)
        if (i >= 0) list.splice(i, 1)
      }
    },
    agents: {
      get: (id) => (live.get(id)?.live ? { id } : undefined),
      list: () => [...live.entries()].filter(([, v]) => v.live).map(([id]) => ({ id })),
    },
    goals: { get: () => undefined },
    sessionController: {
      async state({ sessionId }) {
        const s = live.get(sessionId)
        if (!s || !s.live) throw new Error('no session ' + sessionId)
        return { cursor: 0, active: s.running, running: s.running, queue: s.queue, pendingInput: s.pendingInput }
      },
      async prompt(req, _signal) {
        calls.push({ type: 'prompt', sessionId: req.sessionId, text: req.content?.[0]?.text ?? '', mode: req.mode, requestId: req.requestId })
        const s = live.get(req.sessionId)
        if (!s || !s.live) throw new Error('session not found: ' + req.sessionId)
        s.running = true
        return { accepted: true }
      },
      cancel({ sessionId }) {
        calls.push({ type: 'cancel', sessionId })
        const s = live.get(sessionId)
        if (s) s.running = false
        return {}
      },
    },
  }
  const emit = (name, ...args) => {
    for (const fn of [...(handlers.get(name) ?? [])]) fn(...args)
  }
  const env = {
    ctx,
    calls,
    live,
    handlers,
    emit,
    /** 模拟某会话一次回合结束：running=false + api-session/status(false) + session/event(turn/end) */
    finish(sessionId, reasonKind = 'completed') {
      const s = live.get(sessionId)
      if (s) s.running = false
      emit('api-session/status', sessionId, false)
      const reason = typeof reasonKind === 'string' ? { kind: reasonKind } : reasonKind
      emit('session/event', { id: sessionId }, { type: 'turn/end', data: { reason } })
    },
    /** 模拟会话开始一个回合 */
    startTurn(sessionId) {
      const s = live.get(sessionId)
      if (s) s.running = true
      emit('api-session/status', sessionId, true)
      emit('session/event', { id: sessionId }, { type: 'turn/start' })
    },
    preStep(sessionId) {
      const fn = (handlers.get('agent/pre-step') ?? [])[0]
      assert.ok(fn, 'agent/pre-step 未订阅')
      let nextCalled = false
      const next = async () => {
        nextCalled = true
        return { kind: 'enter', messages: [] }
      }
      return Promise.resolve(fn({ agent: { id: sessionId }, messages: [], turn: 1, step: 1 }, next)).then((result) => ({ result, nextCalled }))
    },
  }
  return env
}

function freshStore() {
  fs.rmSync(path.join(tmp, 'state.json'), { force: true })
  fs.rmSync(path.join(tmp, 'config.json'), { force: true })
  paths.saveConfig(paths.mergeConfig({
    enabled: true, notifyEnabled: true, notifyTriggers: { done: true }, nearThreshold: 1,
    preemptOnGreen: true, freezeWaiting: true, settleDelayMs: 200, avgDefaultSeconds: 60,
    autoRecover: true, autoNewSessionOnOverflow: true, autoRecoverMaxAttempts: 3, autoRecoverDelayMs: 60,
  }, null))
}

function makeService(env) {
  const notes = []
  const svc = createQueueService(env.ctx, { notifier: (cfg, kind, vars) => { notes.push({ kind, vars }); return Promise.resolve({ ok: true }) } })
  return { svc, notes }
}

const results = []
async function check(name, fn) {
  if (process.env.QTEST_FILTER && !name.includes(process.env.QTEST_FILTER)) return
  try {
    await fn()
    results.push({ name, ok: true })
    console.log('  ✓ ' + name)
  } catch (error) {
    results.push({ name, ok: false, error })
    console.log('  ✗ ' + name + '\n      ' + String(error?.stack || error).split('\n').join('\n      '))
  }
}

// ── 1. 纯模型 ───────────────────────────────────────────────────────────
await check('模型：派号从 A001 递增、按上一个会话ID等待但不压过同档更早的号、绿通插到队首', async () => {
  const s = model.createState()
  const r1 = model.addTicket(s, { sessionId: 's1', summary: '任务一' })
  assert.equal(r1.ticket, 'A001')
  assert.equal(r1.position, 1)
  const r2 = model.addTicket(s, { sessionId: 's2', summary: '任务二' })
  assert.equal(r2.ticket, 'A002')
  assert.equal(r2.position, 2)
  const r3 = model.addTicket(s, { sessionId: 's3', summary: '等 s1 结束', afterSessionId: 's1' })
  assert.equal(r3.ticket, 'A003')
  assert.equal(r3.position, 3)
  assert.deepEqual(s.waiting.map((t) => t.sessionId), ['s1', 's2', 's3'], '同档按票号排：A001→A002→A003，后取的号不越过同档先取的号')
  const g = model.promoteGreen(s, { sessionId: 's4', summary: '急件' })
  assert.equal(g.ok, true)
  assert.equal(s.waiting[0].sessionId, 's4')
  assert.equal(g.preemptTicket, null)
  const again = model.addTicket(s, { sessionId: 's2' })
  assert.equal(again.ok, false)
  assert.equal(again.code, 'already')
})

await check('模型：normalizeState 恢复号码、seq 与去重', async () => {
  const s = model.createState()
  model.addTicket(s, { sessionId: 'a' })
  model.addTicket(s, { sessionId: 'b' })
  model.promoteGreen(s, { sessionId: 'c' })
  const restored = model.normalizeState(JSON.parse(JSON.stringify(s)))
  assert.equal(restored.seq, 3)
  assert.deepEqual(restored.waiting.map((t) => t.ticket), ['A003', 'A001', 'A002'])
})

// ── 2. 串行叫号 ─────────────────────────────────────────────────────────
await check('调度：A001 叫号 → 完成后才叫 A002 → 再叫 A003（按链条）', async () => {
  freshStore()
  const env = makeEnv({ s1: {}, s2: {}, s3: {} })
  const { svc, notes } = makeService(env)
  try {
    const r1 = await svc.join({ sessionId: 's1', summary: '任务一' })
    assert.equal(r1.ok, true)
    assert.equal(r1.ticket, 'A001')
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's1'), 2000, 'A001 叫号')
    const p1 = env.calls.find((c) => c.type === 'prompt' && c.sessionId === 's1')
    assert.match(p1.text, /A001/)
    assert.match(p1.text, /任务一/)
    assert.equal(p1.mode, 'queue')

    const r2 = await svc.join({ sessionId: 's2', afterSessionId: 's1', summary: '任务二' })
    assert.equal(r2.ticket, 'A002')
    assert.equal(r2.position, 2)
    assert.equal(r2.ahead, 1)
    // 即将到号提醒：A002 前面只剩 1 个
    assert.ok(notes.some((n) => n.kind === 'near' && n.vars.ticket === 'A002'), '应触发 near 提醒')
    // 取号成功通知
    assert.ok(notes.some((n) => n.kind === 'enqueued' && n.vars.ticket === 'A002'))
    // 叫号通知
    assert.ok(notes.some((n) => n.kind === 'called' && n.vars.ticket === 'A001'))

    const r3 = await svc.join({ sessionId: 's3', afterSessionId: 's2', summary: '任务三' })
    assert.equal(r3.ticket, 'A003')
    assert.equal(r3.position, 3)
    assert.ok(!env.calls.some((c) => c.type === 'prompt' && c.sessionId !== 's1'), 'A002/A003 不应被提前叫号')
    await sleep(300)
    assert.equal(env.calls.filter((c) => c.type === 'prompt').length, 1, '同一时刻只跑一个号')

    env.finish('s1')
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's2'), 2000, 'A002 叫号')
    await sleep(150)
    assert.ok(!env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's3'), 'A003 不应在 A002 完成前叫号')
    assert.ok(notes.some((n) => n.kind === 'done' && n.vars.ticket === 'A001'), 'A001 完成应触发 done 通知')

    env.finish('s2')
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's3'), 2000, 'A003 叫号')
    env.finish('s3')
    await waitFor(() => svc.snapshot().totals.total === 0, 2000, '队列清空')
  } finally {
    svc.dispose()
  }
})

// ── 3. 等待冻结 ─────────────────────────────────────────────────────────
await check('冻结：等待中的会话被 pre-step 拒绝，运行中的不受影响', async () => {
  freshStore()
  const env = makeEnv({ s1: {}, s2: {} })
  const { svc } = makeService(env)
  try {
    await svc.join({ sessionId: 's1', summary: '先跑' })
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's1'), 2000, 'A001 叫号')
    // 模拟 s2 正在执行“登记排队”的那个回合（工具调用发生在回合中，registry 时 running=true）
    env.live.get('s2').running = true
    await svc.join({ sessionId: 's2', afterSessionId: 's1', summary: '等' })
    // 登记回合还没结束：此时不冻结（让登记回合正常收尾）
    let r = await env.preStep('s2')
    assert.equal(r.nextCalled, true, '登记回合的 pre-step 不应被拒绝')
    env.finish('s2')
    await sleep(120)
    r = await env.preStep('s2')
    assert.equal(r.nextCalled, false)
    assert.deepEqual(r.result, { kind: 'reject' })
    r = await env.preStep('s1')
    assert.equal(r.nextCalled, true, '运行中的会话不应被拒绝')
    env.finish('s1')
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's2'), 2000, 'A002 叫号')
  } finally {
    svc.dispose()
  }
})

// ── 4. 绿通抢占与恢复 ───────────────────────────────────────────────────
await check('绿通：抢占当前运行号（cancel+暂挂），绿通完成立即恢复被暂挂号，再继续后面的号', async () => {
  freshStore()
  const env = makeEnv({ s1: {}, s2: {}, s3: {} })
  const { svc, notes } = makeService(env)
  try {
    await svc.join({ sessionId: 's1', summary: '长任务' })
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's1'), 2000, 'A001 叫号')
    const r2 = await svc.join({ sessionId: 's2', afterSessionId: 's1', summary: '等长任务' })
    assert.equal(r2.ticket, 'A002')

    const g = await svc.green({ sessionId: 's3', summary: '急件' })
    assert.equal(g.ok, true)
    assert.equal(g.ticket, 'A003')
    assert.equal(g.preemptTicket, 'A001')
    assert.ok(env.calls.some((c) => c.type === 'cancel' && c.sessionId === 's1'), '应取消正在运行的 A001 当前回合')
    assert.ok(notes.some((n) => n.kind === 'green' && n.vars.ticket === 'A003'))
    assert.ok(notes.some((n) => n.kind === 'paused' && n.vars.ticket === 'A001' && n.vars.resume === false))

    // A001 还没停下来（cancel 后仍需等它 settle）：此时不能叫 A003
    env.live.get('s1').running = true
    await sleep(200)
    assert.ok(!env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's3'), '被抢占会话没停稳前不能叫绿通')

    // A001 停稳（被 cancel 打断）→ 暂挂 → 叫 A003
    env.finish('s1', 'aborted')
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's3'), 2500, 'A003 绿通叫号')
    const snap = svc.snapshot()
    assert.equal(snap.rows[0].sessionId, 's3')
    assert.equal(snap.rows[0].state, 'running')
    assert.ok(snap.rows.some((r) => r.sessionId === 's1' && r.state === 'paused'), 'A001 应显示为暂挂')

    // A003 完成 → 恢复 A001（paused 号）
    env.finish('s3')
    await waitFor(() => env.calls.filter((c) => c.type === 'prompt' && c.sessionId === 's1').length === 2, 2500, 'A001 恢复执行')
    const resumeCall = env.calls.filter((c) => c.type === 'prompt' && c.sessionId === 's1')[1]
    assert.match(resumeCall.text, /恢复/)
    assert.ok(notes.some((n) => n.kind === 'paused' && n.vars.ticket === 'A001' && n.vars.resume === true))
    await sleep(150)
    assert.ok(!env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's2'), 'A002 还在后面')

    // A001 恢复后完成 → A002
    env.finish('s1')
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's2'), 2500, 'A002 叫号')
    env.finish('s2')
    await waitFor(() => svc.snapshot().totals.total === 0, 2000, '队列清空')
  } finally {
    svc.dispose()
  }
})

// ── 5. 外部门控 ─────────────────────────────────────────────────────────
await check('门控：上一个会话不在队列里时，等它闲下来才叫号', async () => {
  freshStore()
  const env = makeEnv({ ext: { running: true }, s1: {} })
  const { svc } = makeService(env)
  try {
    const r = await svc.join({ sessionId: 's1', afterSessionId: 'ext', summary: '等外部会话' })
    assert.equal(r.ok, true)
    assert.equal(r.gate, true)
    await sleep(350)
    assert.ok(!env.calls.some((c) => c.type === 'prompt'), '外部会话还在跑时不应叫号')
    env.finish('ext')
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's1'), 2500, '外部会话结束后叫号')
    env.finish('s1')
  } finally {
    svc.dispose()
  }
})

// ── 6. 取消 ─────────────────────────────────────────────────────────────
await check('取消：等待中的取消后队列前进；运行中的取消会取消回合', async () => {
  freshStore()
  const env = makeEnv({ s1: {}, s2: {} })
  const { svc } = makeService(env)
  try {
    await svc.join({ sessionId: 's1', summary: '一' })
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's1'), 2000, 'A001 叫号')
    const r2 = await svc.join({ sessionId: 's2', afterSessionId: 's1', summary: '二' })
    const c1 = await svc.cancel({ sessionId: 's1' })
    assert.equal(c1.ok, true)
    assert.equal(c1.wasActive, true)
    assert.ok(env.calls.some((c) => c.type === 'cancel' && c.sessionId === 's1'))
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's2'), 2500, '取消后 A002 叫号')
    const c2 = await svc.cancel({ sessionId: 's2' })
    assert.equal(c2.ok, true)
    const c3 = await svc.cancel({ sessionId: 's2' })
    assert.equal(c3.ok, false)
    assert.equal(c3.code, 'not_found')
  } finally {
    svc.dispose()
  }
})

// ── 7. 通知触发开关 ─────────────────────────────────────────────────────
await check('通知：关闭 done 触发后不再发 done 通知；notifyEnabled=false 全静音', async () => {
  freshStore()
  const env = makeEnv({ s1: {} })
  const { svc, notes } = makeService(env)
  try {
    await svc.updateConfig({ notifyTriggers: { done: false } })
    const before = notes.length
    await svc.join({ sessionId: 's1', summary: '静音测试' })
    await waitFor(() => env.calls.some((c) => c.type === 'prompt'), 2000, '叫号')
    env.finish('s1')
    await waitFor(() => svc.snapshot().totals.total === 0, 2000, '完成')
    assert.ok(!notes.slice(before).some((n) => n.kind === 'done'), 'done 通知应被关闭')
    const afterDone = notes.length
    await svc.updateConfig({ notifyEnabled: false })
    await svc.join({ sessionId: 's1b', summary: '全静音' })
    await sleep(50)
    assert.equal(notes.length, afterDone, 'notifyEnabled=false 时不应再发任何通知')
  } finally {
    svc.dispose()
  }
})

// ── 8. 持久化 ───────────────────────────────────────────────────────────
await check('持久化：状态写入 state.json，重新加载后号码/队列/active 保留', async () => {
  freshStore()
  const env = makeEnv({ s1: {}, s2: {} })
  const first = makeService(env)
  let r1
  let r2
  try {
    r1 = await first.svc.join({ sessionId: 's1', summary: '持久一' })
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's1'), 2000, 'A001 叫号')
    r2 = await first.svc.join({ sessionId: 's2', afterSessionId: 's1', summary: '持久二' })
    const raw = JSON.parse(fs.readFileSync(path.join(tmp, 'state.json'), 'utf8'))
    assert.equal(raw.seq, 2)
    assert.equal(raw.actives[0].ticket, 'A001')
    assert.equal(raw.active, undefined, '新状态不再落盘单数 active，旧字段只在读取时兼容迁移')
    assert.equal(raw.waiting[0].ticket, 'A002')
    const cfgRaw = JSON.parse(fs.readFileSync(path.join(tmp, 'config.json'), 'utf8'))
    assert.equal(cfgRaw.settleDelayMs, 200)
  } finally {
    first.svc.dispose()
  }
  // 重启：重新 loadState/loadConfig
  const second = makeService(env)
  try {
    const snap = second.svc.snapshot()
    assert.equal(snap.totals.total, 2)
    assert.equal(snap.rows[0].ticket, 'A001')
    assert.equal(snap.rows[1].ticket, 'A002')
    assert.equal(second.svc.getConfig().settleDelayMs, 200)
  } finally {
    second.svc.dispose()
  }
})

// ── 9. 排号失败 ─────────────────────────────────────────────────────────
await check('失败：叫号时会话不存在 → 记录 error、发 error 通知并跳过到下一个号', async () => {
  freshStore()
  const env = makeEnv({ s1: {}, s2: {} })
  const { svc, notes } = makeService(env)
  try {
    const r1 = await svc.join({ sessionId: 'ghost', summary: '幽灵会话' })
    assert.equal(r1.ticket, 'A001')
    await waitFor(() => notes.some((n) => n.kind === 'error' && n.vars.ticket === 'A001'), 2500, 'error 通知')
    const r2 = await svc.join({ sessionId: 's2', summary: '正常任务' })
    assert.equal(r2.ticket, 'A002')
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's2'), 2500, 'A002 叫号')
    const row = svc.snapshot().history.find((h) => h.ticket === 'A001')
    assert.ok(row && row.outcome === 'error')
    env.finish('s2')
  } finally {
    svc.dispose()
  }
})

// ── 10. 自动续跑：中断分类 ─────────────────────────────────────────────
await check('自动续跑：中断分类（完成/用户中止不算，错误/中断/环境关闭算，太长类＝overflow）', async () => {
  const c = recovery.classifyTurnEnd
  assert.equal(c({ kind: 'completed' }).interruption, false)
  assert.equal(c({ kind: 'forked' }).interruption, false)
  assert.equal(c({ kind: 'aborted', reason: { kind: 'user' } }).interruption, false)
  assert.equal(c({ kind: 'interrupted' }).interruption, true)
  assert.equal(c({ kind: 'blocked' }).interruption, true)
  assert.equal(c({ kind: 'aborted', reason: { kind: 'disposed' } }).interruption, true)
  const err = c({ kind: 'error', error: { code: 'E_RATE_LIMIT', message: '429 rate limit' } })
  assert.equal(err.interruption, true)
  assert.equal(err.overflow, false)
  const ov = c({ kind: 'error', error: { code: 'CONTEXT_WINDOW_EXCEEDED', message: 'prompt is too long' } })
  assert.equal(ov.interruption, true)
  assert.equal(ov.overflow, true)
  const ov2 = c({ kind: 'error', error: { code: 'HTTP_400', message: 'This model\'s maximum context length is 131072 tokens' } })
  assert.equal(ov2.overflow, true)
  const mt = c({ kind: 'max-tokens' })
  assert.equal(mt.interruption, true)
  assert.equal(mt.overflow, true)
  // 摘要与提示词
  const sum = recovery.summarizeMessages([
    { role: 'user', content: '帮我写一个排序函数并补测试' },
    { role: 'assistant', content: [{ type: 'text', text: '已完成排序函数，测试还没写' }] },
  ], { maxTask: 500, maxProgress: 500 })
  assert.ok(sum.task.includes('帮我写一个排序函数'))
  assert.ok(sum.progress.includes('测试还没写'))
  const p = recovery.continuationPrompt({ ticket: 'A009', continuation: { fromSessionId: 'old-1', reason: ov.label, task: sum.task, progress: sum.progress } })
  assert.ok(p.includes('新会话续跑') && p.includes('old-1') && p.includes('测试还没写') && p.includes('A009'))
  const r = recovery.autoResumePrompt({ ticket: 'A010', summary: '写排序函数', interruptLabel: err.label })
  assert.ok(r.includes('自动续跑') && r.includes('A010') && r.includes('E_RATE_LIMIT') && r.includes('写排序函数'))
})

// ── 11. 模型：重启恢复保留续跑字段、单一 A 号段不换号 ───────────────────
await check('模型：重启恢复保留 autoResume/continuation/interruptLabel，A 号单一序列不重排', async () => {
  const st = model.normalizeState({
    version: 1, seq: 7, waiting: [{
      ticket: 'A007', sessionId: 's7', autoResume: true, interruptLabel: '被中断',
      continuation: { fromSessionId: 'old', reason: '上下文太长（超出上下文窗口）', task: 't', progress: 'p' },
    }],
  })
  assert.equal(st.waiting[0].ticket, 'A007')
  assert.equal(st.waiting[0].autoResume, true)
  assert.equal(st.waiting[0].interruptLabel, '被中断')
  assert.deepEqual(st.waiting[0].continuation, { fromSessionId: 'old', reason: '上下文太长（超出上下文窗口）', task: 't', progress: 'p' })
  const st2 = model.normalizeState({ version: 1, seq: 5, active: { ticket: 'A005', sessionId: 'x', status: 'running' }, waiting: [] })
  assert.equal(st2.active.ticket, 'A005')
  assert.equal(st2.seq, 5)
})

// ── 12. 占号：在跑的会话先占号 ──────────────────────────────────────────
await check('占号：没挂号的正在运行会话先占到 A001，新排队会话取 A002 且只排自己', async () => {
  freshStore()
  const env = makeEnv({ s1: { running: true }, s2: {} })
  const { svc } = makeService(env)
  try {
    const r = await svc.join({ sessionId: 's2', summary: '后到' })
    assert.equal(r.ticket, 'A002')
    const st = svc.getState()
    assert.equal(st.reserved[0].ticket, 'A001')
    assert.equal(st.reserved[0].sessionId, 's1')
    assert.equal(st.waiting[0].ticket, 'A002')
    assert.equal(st.waiting.length, 1)
    env.finish('s1')
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's2' && c.text.includes('A002')), 2500, 'A002 叫号')
  } finally {
    svc.dispose()
  }
})

// ── 13. 重新挂号 ────────────────────────────────────────────────────────
await check('重新挂号：作废原号重新取号排到队尾，原回合结束后按新号再叫号', async () => {
  freshStore()
  const env = makeEnv({ s1: {}, s2: {} })
  const { svc } = makeService(env)
  try {
    await svc.join({ sessionId: 's1', summary: '任务一' })
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's1'), 2000, 'A001 叫号')
    await svc.join({ sessionId: 's2', summary: '任务二' })
    const r = await svc.reenroll({ sessionId: 's1', summary: '任务一（重挂）' })
    assert.equal(r.ok, true)
    assert.equal(r.oldTicket, 'A001')
    assert.equal(r.wasActive, true)
    assert.equal(r.ticket, 'A003')
    assert.equal(svc.getState().active, null)
    assert.deepEqual(svc.getState().waiting.map((w) => w.ticket), ['A002', 'A003'])
    env.finish('s1')
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's2' && c.text.includes('A002')), 2500, 'A002 叫号')
    env.finish('s2')
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's1' && c.text.includes('A003')), 2500, 'A003 叫号')
    const snap = svc.snapshot()
    assert.ok(snap.rows.some((x) => x.ticket === 'A003' && x.sessionId === 's1'))
    env.finish('s1')
  } finally {
    svc.dispose()
  }
})

// ── 14. 自动续跑：运行中会话出错 ────────────────────────────────────────
await check('自动续跑：运行中的号出错中断 → 记 error 进历史、原会话自动重新挂号续跑', async () => {
  freshStore()
  const env = makeEnv({ s1: {} })
  const { svc, notes } = makeService(env)
  try {
    await svc.join({ sessionId: 's1', summary: '任务一' })
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's1'), 2000, 'A001 叫号')
    env.startTurn('s1')
    env.finish('s1', { kind: 'error', error: { code: 'E_RATE_LIMIT', message: '429 rate limit' } })
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's1' && c.text.includes('自动续跑')), 3000, '自动续跑叫号')
    const st = svc.getState()
    assert.equal(st.active.ticket, 'A002')
    assert.equal(st.active.autoResume, true)
    assert.equal(st.active.sessionId, 's1')
    assert.ok(st.history.some((h) => h.ticket === 'A001' && h.outcome === 'error'))
    assert.ok(notes.some((n) => n.kind === 'enqueued' && n.vars.ticket === 'A002'))
    env.finish('s1')
    await waitFor(() => svc.getState().active === null && svc.getState().waiting.length === 0, 2500, '完成后清空')
  } finally {
    svc.dispose()
  }
})

// ── 15. 自动续跑：达到次数上限后放弃 ────────────────────────────────────
await check('自动续跑：同一任务链达到 autoRecoverMaxAttempts 次后不再续跑（放弃并把当前号记为 error）', async () => {
  freshStore()
  const env = makeEnv({ s1: {} })
  const { svc } = makeService(env)
  try {
    const promptCount = () => env.calls.filter((c) => c.type === 'prompt' && c.sessionId === 's1').length
    env.startTurn('s1')
    env.finish('s1', { kind: 'interrupted' })
    for (let i = 1; i <= 3; i += 1) {
      await waitFor(() => promptCount() >= i, 3000, `第 ${i} 次自动续跑叫号`)
      const st = svc.getState()
      assert.equal(st.active.ticket, `A00${i}`)
      env.finish('s1', { kind: 'interrupted' })
      await sleep(120)
    }
    await sleep(500)
    assert.equal(promptCount(), 3, '第 4 次不应再叫号')
    const st = svc.getState()
    assert.equal(st.active, null)
    assert.equal(st.waiting.length, 0)
    assert.equal(st.seq, 3)
    assert.ok(st.history.some((h) => h.ticket === 'A003' && h.outcome === 'error' && String(h.error).includes('上限')))
  } finally {
    svc.dispose()
  }
})

// ── 16. 自动续跑：上下文/输出太长 → 原工作区新建会话接替 ────────────────
await check('自动续跑：上下文过长中断 → 在原工作区/同 preset 新建会话接替并挂队，叫号带原任务与进展', async () => {
  freshStore()
  const env = makeEnv({ s1: {} })
  const created = []
  const setups = []
  env.ctx.sessions = {
    get: (id) => {
      if (id !== 's1') return undefined
      return {
        header: { cwd: '/workspace/work', agentPreset: 'preset-a' },
        deriveMessages: () => [
          { role: 'user', content: '帮我写一个排序函数并补测试' },
          { role: 'assistant', content: [{ type: 'text', text: '已完成前半部分，测试待补' }] },
        ],
      }
    },
  }
  env.ctx.agentPresets = {
    presetForSession: () => 'preset-a',
    resolve: async (id) => ({ id: id ?? 'default' }),
    mount: async (agentCtx, id) => { setups.push(id) },
  }
  env.ctx.agents.create = async (options) => {
    created.push(options)
    const id = 'new-1'
    env.live.set(id, { live: true, running: false, queue: [], pendingInput: [] })
    return { agent: { id }, dispose: async () => {} }
  }
  const { svc, notes } = makeService(env)
  try {
    env.startTurn('s1')
    env.finish('s1', { kind: 'error', error: { code: 'CONTEXT_WINDOW_EXCEEDED', message: 'prompt is too long' } })
    await waitFor(() => created.length === 1, 3000, '新建续跑会话')
    const options = created[0]
    assert.equal(options.meta.cwd, '/workspace/work')
    assert.equal(options.meta.agentPreset, 'preset-a')
    assert.equal(typeof options.setup, 'function')
    await options.setup({})
    assert.deepEqual(setups, ['preset-a'])
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 'new-1' && c.text.includes('新会话续跑')), 3000, '新会话叫号')
    const call = env.calls.find((c) => c.type === 'prompt' && c.sessionId === 'new-1')
    assert.ok(call.text.includes('帮我写一个排序函数并补测试'))
    assert.ok(call.text.includes('测试待补'))
    assert.ok(call.text.includes('s1'))
    const st = svc.getState()
    assert.equal(st.active.ticket, 'A001')
    assert.equal(st.active.sessionId, 'new-1')
    assert.equal(st.active.continuation.fromSessionId, 's1')
    assert.ok(notes.some((n) => n.kind === 'enqueued' && n.vars.ticket === 'A001'))
    assert.equal(env.calls.filter((c) => c.type === 'prompt' && c.sessionId === 's1').length, 0, '旧会话不应再被叫号')
    env.finish('new-1')
    await waitFor(() => svc.getState().active === null && svc.getState().waiting.length === 0, 2500, '新会话完成后清空')
  } finally {
    svc.dispose()
  }
})

// ── 17. 用户手动中止不触发自动续跑 ──────────────────────────────────────
await check('自动续跑：用户手动中止（aborted.user）不触发自动续跑，正常记完成', async () => {
  freshStore()
  const env = makeEnv({ s1: {}, s2: {} })
  const { svc } = makeService(env)
  try {
    await svc.join({ sessionId: 's1', summary: '任务一' })
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's1'), 2000, 'A001 叫号')
    env.startTurn('s1')
    env.finish('s1', { kind: 'aborted', reason: { kind: 'user' } })
    await sleep(900)
    const st = svc.getState()
    assert.equal(st.active, null)
    assert.equal(st.waiting.length, 0)
    assert.ok(st.history.some((h) => h.ticket === 'A001' && h.outcome === 'completed'))
    assert.equal(env.calls.filter((c) => c.type === 'prompt').length, 1, '不应自动重新叫号')
  } finally {
    svc.dispose()
  }
})

// ── 18. 急诊绿通：在正在运行的会话里发起（线上“暂无运行中的号”停摆回归） ──
await check('急诊绿通：在正在运行的会话里发起 → 被抢占号立刻暂挂；登记回合结束 settle 后再叫号，不在登记回合抢跑', async () => {
  freshStore()
  const env = makeEnv({ s1: {}, s2: {}, s3: {} })
  // 模拟真实 cancel：被抢占会话收到取消后不会瞬时就绪（还在收尾）
  env.ctx.sessionController.cancel = ({ sessionId }) => {
    env.calls.push({ type: 'cancel', sessionId })
    return {}
  }
  const { svc, notes } = makeService(env)
  try {
    // A001 = s1 正常运行
    await svc.join({ sessionId: 's1', summary: '长任务一' })
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's1'), 2000, 'A001 叫号')
    env.startTurn('s1')
    // 本会话 s2 正在运行（用户正在对话，登记回合还没结束），它挂号 → A002 等待
    env.live.get('s2').running = true
    await svc.join({ sessionId: 's2', summary: '急诊会话' })
    await svc.join({ sessionId: 's3', summary: '普通排队' })
    assert.equal(svc.getState().active.ticket, 'A001')

    // 本会话发起绿通
    const r = await svc.green({ sessionId: 's2' })
    assert.equal(r.ok, true)
    assert.equal(r.ticket, 'A002')
    assert.ok(env.calls.some((c) => c.type === 'cancel' && c.sessionId === 's1'), '应取消被抢占的 A001')
    // 被抢占号立刻暂挂；绿通号排在最前，但登记回合未结束前不得被叫号、不得标成运行中
    await waitFor(() => svc.getState().waiting.some((t) => t.ticket === 'A001' && t.paused === true), 3000, 'A001 立刻暂挂')
    await sleep(200)
    let raw = svc.getState()
    const snap0 = model.snapshot(raw)
    assert.equal(raw.waiting[0].ticket, 'A002', '绿通号排在队首')
    assert.equal(raw.waiting[1].ticket, 'A001', '被暂挂的 A001 紧随绿通号之后')
    assert.equal(snap0.rows.find((t) => t.ticket === 'A001')?.state, 'paused', '被抢占的 A001 应立刻显示为暂挂')
    assert.ok(!raw.actives.some((a) => a.ticket === 'A002'), '登记回合未结束前不得把绿通号标成运行中')
    assert.equal(env.calls.filter((c) => c.type === 'prompt' && c.sessionId === 's2').length, 0, '登记回合未结束前不得 prompt 本会话')
    assert.ok(!notes.some((n) => n.kind === 'called' && n.vars.ticket === 'A002'), '登记回合未结束前不得发 called 通知')

    // 被抢占的 s1 收尾停稳，但 s2 的登记回合还在跑：仍不得叫号
    env.finish('s1', { kind: 'aborted', reason: { kind: 'user' } })
    await sleep(200)
    assert.equal(env.calls.filter((c) => c.type === 'prompt' && c.sessionId === 's2').length, 0, 's2 登记回合未结束时不得叫号')

    // s2 登记回合结束 → 等待叫号期间被冻结 → 新回合被 prompt 叫起执行任务
    env.finish('s2')
    const ps = await env.preStep('s2')
    assert.equal(ps.nextCalled, false, '登记回合结束、等待叫号期间会话被冻结，不能自己继续跑')
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's2' && c.text.includes('A002')), 3000, 's2 登记回合结束后被叫号')
    assert.match(env.calls.find((c) => c.type === 'prompt' && c.sessionId === 's2').text, /排号叫号/)
    assert.ok(notes.some((n) => n.kind === 'called' && n.vars.ticket === 'A002'))
    raw = svc.getState()
    assert.equal(raw.active.ticket, 'A002')
    assert.equal(raw.active.sessionId, 's2')
    // s2 接住叫号实际开跑（新回合）→ 结束 → A001 应带“恢复”文案被叫回
    env.startTurn('s2')
    env.finish('s2')
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's1' && c.text.includes('恢复')), 3000, 'A001 恢复叫号')
    const st2 = svc.getState()
    assert.equal(st2.active.ticket, 'A001')
    assert.equal(st2.active.resumedFromPause, true)
  } finally {
    svc.dispose()
  }
})

await check('自挂号：运行中的会话自己挂号 → 登记回合只是取号，不标运行中、不记 completed；回合结束冻结后被叫号，新回合执行完才 completed', async () => {
  freshStore()
  const env = makeEnv({ s1: {} })
  const { svc, notes } = makeService(env)
  try {
    // 模拟线上 A043：用户在本会话里说“挂号，任务：核查 X”，工具在运行中的登记回合里被调用
    env.live.get('s1').running = true
    const r = await svc.join({ sessionId: 's1', summary: '核查 X' })
    assert.equal(r.ok, true)
    assert.equal(r.ticket, 'A001')

    // 登记回合还没结束：不标 active、不 prompt、不记 completed，登记回合本身不被冻结
    await sleep(250)
    let st = svc.getState()
    assert.equal(st.actives.length, 0, '登记回合内不得把自挂号标成运行中')
    assert.equal(st.waiting.length, 1)
    assert.equal(st.waiting[0].ticket, 'A001')
    assert.equal(st.history.length, 0, '登记回合内不得记 completed')
    assert.equal(env.calls.filter((c) => c.type === 'prompt').length, 0, '登记回合内不得向本会话投递叫号 prompt')
    assert.equal((await env.preStep('s1')).nextCalled, true, '登记回合的 pre-step 不应被拒绝')
    assert.ok(!notes.some((n) => n.kind === 'called'), '登记回合内不得发 called 通知')

    // 模型只回复“已挂好”就结束登记回合（线上只跑了 16 秒的那一步）
    env.finish('s1')
    const ps = await env.preStep('s1')
    assert.equal(ps.nextCalled, false, '登记回合结束、等待叫号期间会话被冻结')
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's1' && c.text.includes('A001')), 3000, '自挂号会话被叫号')
    const call = env.calls.find((c) => c.type === 'prompt' && c.sessionId === 's1')
    assert.match(call.text, /排号叫号/)
    assert.match(call.text, /核查 X/, '叫号消息必须带原任务 summary')
    assert.match(call.text, /无人值守/, '叫号消息必须声明无人值守模式')
    assert.ok(notes.some((n) => n.kind === 'called' && n.vars.ticket === 'A001'))
    st = svc.getState()
    assert.equal(st.history.length, 0, '叫号刚开始，不能提前记 completed')
    assert.equal(st.active.ticket, 'A001')

    // 叫号后的新回合真正执行任务：跑着的时候不能被算完成
    env.startTurn('s1')
    await sleep(900)
    assert.equal(svc.getState().history.length, 0, '新回合执行期间不得被算 completed')
    assert.equal(svc.getState().active?.ticket, 'A001')

    env.finish('s1')
    await waitFor(() => svc.getState().history.some((h) => h.ticket === 'A001' && h.outcome === 'completed'), 3000, '新回合结束后记 completed')
    const row = svc.getState().history.find((h) => h.ticket === 'A001')
    assert.ok(row.finishedAt >= row.startedAt, 'completed 时间必须晚于叫号开始时间')
    assert.equal(svc.getState().actives.length, 0)
    assert.equal(svc.getState().waiting.length, 0)
  } finally {
    svc.dispose()
  }
})

await check('自挂号：多坐诊位有空位时也不在登记回合抢跑，登记回合结束 settle 后才叫号', async () => {
  freshStore()
  const env = makeEnv({ s1: {}, s2: {} })
  const { svc } = makeService(env)
  try {
    await svc.updateConfig({ doctorCount: 2 })
    // s1 正常叫号运行，占一个坐诊位；doctorCount=2 还有一个空位
    await svc.join({ sessionId: 's1', summary: '长任务' })
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's1'), 2000, 'A001 叫号')
    env.startTurn('s1')

    // s2 在运行中（登记回合）自己挂号：还有空坐诊位，但也不能在登记回合里抢跑
    env.live.get('s2').running = true
    const r = await svc.join({ sessionId: 's2', summary: '核查任务' })
    assert.equal(r.ok, true)
    assert.equal(r.ticket, 'A002')
    await sleep(300)
    let st = svc.getState()
    assert.equal(st.actives.length, 1, '空坐诊位不得把登记中的自挂号会话标成运行中')
    assert.equal(st.actives[0].ticket, 'A001')
    assert.equal(env.calls.filter((c) => c.type === 'prompt' && c.sessionId === 's2').length, 0, '登记回合未结束前不得 prompt s2')

    env.finish('s2')
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's2' && c.text.includes('A002')), 3000, 's2 被叫号')
    st = svc.getState()
    assert.equal(st.actives.length, 2, '登记回合结束后才补位成为第二个运行号')
    assert.ok(st.actives.some((a) => a.ticket === 'A002'))
  } finally {
    svc.dispose()
  }
})

await check('自挂号：满员时运行中会话发优先插队 → 立刻抢占并暂挂最低档运行号；登记回合结束 settle 后叫号', async () => {
  freshStore()
  const env = makeEnv({ s1: {}, s2: {} })
  const { svc } = makeService(env)
  try {
    await svc.join({ sessionId: 's1', summary: '长任务' })
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's1'), 2000, 'A001 叫号')
    env.startTurn('s1')

    env.live.get('s2').running = true
    const r = await svc.priority({ sessionId: 's2', summary: '插队任务' })
    assert.equal(r.ok, true)
    assert.equal(r.ticket, 'A002')
    assert.equal(r.preemptTicket, 'A001')
    await waitFor(() => svc.getState().waiting.some((t) => t.ticket === 'A001' && t.paused === true), 3000, 'A001 立刻暂挂')
    await sleep(200)
    let st = svc.getState()
    assert.equal(st.waiting[0].ticket, 'A002', '插队号排在队首')
    assert.ok(!st.actives.some((a) => a.ticket === 'A002'), '登记回合未结束前不得标运行中')
    assert.equal(env.calls.filter((c) => c.type === 'prompt' && c.sessionId === 's2').length, 0, '登记回合未结束前不得 prompt s2')

    env.finish('s1', 'aborted')
    await sleep(150)
    assert.equal(env.calls.filter((c) => c.type === 'prompt' && c.sessionId === 's2').length, 0, 's2 登记回合未结束前仍不得叫号')
    env.finish('s2')
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's2' && c.text.includes('A002')), 3000, 's2 被叫号')
    st = svc.getState()
    assert.equal(st.active.ticket, 'A002')
  } finally {
    svc.dispose()
  }
})

// ── 19. 过零点号码重置 ──────────────────────────────────────────────────
await check('模型：过零点号码重置 —— active 恒为 A001、其余按原顺序重排，seq 归到在队总数', async () => {
  const day1 = new Date(2026, 11, 27, 23, 55, 0).getTime()
  const day2 = new Date(2026, 11, 28, 0, 0, 1).getTime()
  const s = model.createState()
  s.ticketDay = model.dayKey(day1)
  model.addTicket(s, { sessionId: 's1', now: day1 })
  model.addTicket(s, { sessionId: 's2', now: day1 })
  model.addTicket(s, { sessionId: 's3', now: day1 })
  model.addTicket(s, { sessionId: 's4', now: day1 })
  model.takeNextAsActive(s, day1)
  model.promoteGreen(s, { sessionId: 's4', now: day1 })
  model.reserveTicket(s, { sessionId: 's5', now: day1 })
  assert.equal(s.active.ticket, 'A001')
  assert.deepEqual(s.waiting.map((t) => t.ticket), ['A004', 'A002', 'A003'])
  assert.equal(s.reserved[0].ticket, 'A005')
  assert.equal(s.seq, 5)

  // 同一天内调用：幂等，返回 null
  assert.equal(model.resetTicketsForNewDay(s, day1), null)

  // 跨到次日：只换号码不换顺序
  const reset = model.resetTicketsForNewDay(s, day2)
  assert.ok(reset)
  assert.equal(reset.day, '2026-12-28')
  assert.equal(reset.previousDay, '2026-12-27')
  assert.equal(reset.assigned, 5)
  assert.equal(s.active.sessionId, 's1')
  assert.equal(s.active.ticket, 'A001')
  // 顺序：active → 占号（当前正在外部运行的会话）→ 等待数组；只换号不换位
  assert.deepEqual(s.waiting.map((t) => [t.sessionId, t.ticket]), [['s4', 'A003'], ['s2', 'A004'], ['s3', 'A005']])
  assert.deepEqual(s.reserved.map((r) => [r.sessionId, r.ticket]), [['s5', 'A002']])
  assert.equal(s.seq, 5)
  // 次日在队尾新取的号接着递增
  const r6 = model.addTicket(s, { sessionId: 's6', now: day2 })
  assert.equal(r6.ticket, 'A006')
  // 同一天再次调用不重排
  assert.equal(model.resetTicketsForNewDay(s, day2), null)

  // 队列空着跨日：seq 归零，新号从 A001 开始
  const empty = model.createState()
  empty.ticketDay = model.dayKey(day1)
  empty.seq = 88
  const resetEmpty = model.resetTicketsForNewDay(empty, day2)
  assert.equal(resetEmpty.assigned, 0)
  assert.equal(empty.seq, 0)
  assert.equal(model.addTicket(empty, { sessionId: 'n1', now: day2 }).ticket, 'A001')

  // 老状态没有 ticketDay：normalize 按「今天」补齐，不立刻重排
  const legacy = model.createState()
  legacy.seq = 3
  legacy.waiting.push({ ticket: 'A002', sessionId: 'x', summary: '', priority: 'normal', enqueuedAt: day1, afterSessionId: null, gate: false, freezeArmed: false })
  const normalized = model.normalizeState(JSON.parse(JSON.stringify(legacy)), day2)
  assert.equal(normalized.ticketDay, model.dayKey(day2))
  assert.equal(normalized.waiting[0].ticket, 'A002')
})

await check('模型：号码重置后 aheadCount / 展示顺序仍按新号连续', async () => {
  const day1 = new Date(2026, 11, 27, 23, 50, 0).getTime()
  const day2 = new Date(2026, 11, 28, 0, 0, 5).getTime()
  const s = model.createState()
  s.ticketDay = model.dayKey(day1)
  model.addTicket(s, { sessionId: 's1', now: day1 })
  model.addTicket(s, { sessionId: 's2', now: day1 })
  model.addTicket(s, { sessionId: 's3', now: day1 })
  model.takeNextAsActive(s, day1)
  model.promoteGreen(s, { sessionId: 's3', now: day1 })
  model.resetTicketsForNewDay(s, day2)
  assert.deepEqual(s.waiting.map((t) => t.ticket), ['A002', 'A003'])
  assert.equal(model.aheadCount(s, 'A002'), 1)
  assert.equal(model.aheadCount(s, 'A003'), 2)
  const snap = model.snapshot(s, day2)
  assert.deepEqual(snap.rows.map((r) => [r.ticket, r.position]), [['A001', 1], ['A002', 2], ['A003', 3]])
})

await check('调度：服务跨日自动重置 —— 运行中的号 A001、排队顺序不变，新取的号接着排', async () => {
  freshStore()
  const env = makeEnv({ s1: {}, s2: {}, s3: {}, s4: {} })
  const { svc } = makeService(env)
  try {
    await svc.join({ sessionId: 's1', summary: '长任务一' })
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's1'), 2000, 'A001 叫号')
    await svc.join({ sessionId: 's2', summary: '排队二' })
    const r3 = await svc.join({ sessionId: 's3', summary: '排队三' })
    assert.equal(r3.ticket, 'A003')
    // 取消中间的 A002，制造号码空档（旧号码 A001 / A003）
    const c = await svc.cancel({ sessionId: 's2' })
    assert.equal(c.ok, true)
    assert.equal(svc.getState().active.ticket, 'A001')
    assert.deepEqual(svc.getState().waiting.map((t) => [t.sessionId, t.ticket]), [['s3', 'A003']])
    // 模拟时间跨到新的一天：下一次调度入口会触发重置
    svc.getState().ticketDay = '2026-12-27'
    await svc.evaluate()
    const st = svc.getState()
    assert.equal(st.ticketDay, model.dayKey(Date.now()))
    assert.equal(st.active.sessionId, 's1')
    assert.equal(st.active.ticket, 'A001')
    assert.deepEqual(st.waiting.map((t) => [t.sessionId, t.ticket]), [['s3', 'A002']])
    assert.equal(st.seq, 2)
    // 在队尾新取号：A003（接着总数递增，不跳号，空档被抹平）
    const r4 = await svc.join({ sessionId: 's4', summary: '新的一天' })
    assert.equal(r4.ticket, 'A003')
    // 重置后的新号码在叫号文案里生效
    env.finish('s1')
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's3' && c.text.includes('A002')), 3000, '绿通 A002 叫号')
  } finally {
    svc.dispose()
  }
})

await check('调度：队列清空后跨日，新取的号从 A001 重新开始（不再无限累加）', async () => {
  freshStore()
  const env = makeEnv({ a: {}, b: {}, c: {} })
  const { svc } = makeService(env)
  try {
    await svc.join({ sessionId: 'a', summary: '旧号一' })
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 'a'), 2000, 'A001 叫号')
    env.finish('a')
    await waitFor(() => svc.getState().active === null && svc.getState().waiting.length === 0, 2500, '队列清空')
    assert.equal(svc.getState().seq, 1)
    svc.getState().ticketDay = '2026-12-27'
    const r = await svc.join({ sessionId: 'b', summary: '新的一天一号' })
    assert.equal(r.ticket, 'A001')
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 'b'), 2000, '新一天 A001 叫号')
  } finally {
    svc.dispose()
  }
})

// ── 20. 重启就绪门禁 / 叫号失败回滚重试 ────────────────────────────────
await check('重启就绪：sessionController 未注册时不叫号、不标 error、清空队列；注册后原号正常叫号', async () => {
  freshStore()
  const env = makeEnv({ s1: {} })
  const saved = env.ctx.sessionController
  env.ctx.sessionController = undefined
  const { svc, notes } = makeService(env)
  try {
    const r = await svc.join({ sessionId: 's1', summary: '重启后要续上的任务' })
    assert.equal(r.ok, true)
    await sleep(400)
    const st = svc.getState()
    assert.equal(st.active, null, '运行时未就绪，不应把票取出当 active')
    assert.equal(st.waiting.length, 1)
    assert.equal(st.waiting[0].ticket, 'A001')
    assert.equal(st.history.length, 0, '不应产生 error 历史')
    assert.equal(env.calls.filter((c) => c.type === 'prompt').length, 0, '未就绪时不应投递 prompt')
    assert.ok(!notes.some((n) => n.kind === 'error'), '不应发 error 通知')
    // 运行时注册完成
    env.ctx.sessionController = saved
    await svc.evaluate()
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's1'), 2000, '就绪后叫号')
    const st2 = svc.getState()
    assert.equal(st2.active.ticket, 'A001')
    assert.equal(st2.active.sessionId, 's1')
    assert.equal(st2.history.length, 0)
    assert.ok(notes.some((n) => n.kind === 'called' && n.vars.ticket === 'A001'))
  } finally {
    svc.dispose()
  }
})

await check('重启就绪：prompt 暂不可用（未被接受）→ 票原号回滚到队首不记 error，退避重试成功后正常叫号', async () => {
  freshStore()
  const env = makeEnv({ s1: {}, s2: {} })
  const origPrompt = env.ctx.sessionController.prompt
  let promptAttempts = 0
  env.ctx.sessionController.prompt = async (req) => {
    promptAttempts += 1
    if (promptAttempts === 1) {
      env.calls.push({ type: 'prompt', sessionId: req.sessionId })
      return { accepted: false }
    }
    return origPrompt.call(env.ctx.sessionController, req)
  }
  const { svc, notes } = makeService(env)
  try {
    await svc.join({ sessionId: 's1', summary: '任务一' })
    await waitFor(() => promptAttempts >= 1, 2000, '第一次叫号尝试')
    const mid = svc.getState()
    assert.equal(mid.active, null, '投递失败的票应回滚等待队列')
    assert.equal(mid.waiting.length, 1)
    assert.equal(mid.waiting[0].ticket, 'A001')
    assert.equal(mid.waiting[0].paused, undefined, '原本未暂挂的回滚后也不应被标暂挂')
    assert.equal(mid.history.length, 0, '暂不可用不应记 error')
    assert.ok(!notes.some((n) => n.kind === 'error'), '暂不可用不应发 error 通知')
    // 重试成功（退避 1.5s）
    await waitFor(() => promptAttempts >= 2 && svc.getState().active?.sessionId === 's1', 4000, '退避重试成功')
    assert.equal(svc.getState().active.ticket, 'A001')
    assert.equal(svc.getState().history.length, 0)
    assert.ok(notes.some((n) => n.kind === 'called' && n.vars.ticket === 'A001'))
    env.finish('s1')
    await waitFor(() => svc.getState().active === null && svc.getState().waiting.length === 0, 2500, '正常收尾')
    assert.ok(svc.getState().history.some((h) => h.ticket === 'A001' && h.outcome === 'completed'))
  } finally {
    svc.dispose()
  }
})

await check('重启就绪：暂挂（重启续跑）的票叫号失败回滚时保留暂挂原因与原号', async () => {
  freshStore()
  const env = makeEnv({ s1: {} })
  const origPrompt = env.ctx.sessionController.prompt
  let attempts = 0
  env.ctx.sessionController.prompt = async (req) => {
    attempts += 1
    if (attempts === 1) throw new Error('sessionController.prompt 不可用')
    return origPrompt.call(env.ctx.sessionController, req)
  }
  // 预置：重启后 s1 是「暂挂 · 重启续跑」的队首票
  paths.saveState({
    version: 1, seq: 7, ticketDay: model.dayKey(Date.now()),
    active: null,
    waiting: [{ ticket: 'A007', sessionId: 's1', summary: '重启前的任务', priority: 'normal', enqueuedAt: Date.now(), afterSessionId: null, gate: false, freezeArmed: true, paused: true, pausedAt: Date.now(), pausedReason: 'restart' }],
    reserved: [], history: [],
  })
  const { svc } = makeService(env)
  try {
    await waitFor(() => attempts >= 1 && svc.getState().waiting.length === 1 && svc.getState().active === null, 2500, '第一次失败并回滚')
    const w = svc.getState().waiting[0]
    assert.equal(w.ticket, 'A007')
    assert.equal(w.paused, true)
    assert.equal(w.pausedReason, 'restart')
    assert.equal(w.freezeArmed, true)
    await waitFor(() => attempts >= 2 && svc.getState().active?.sessionId === 's1', 4000, '重试成功')
    const call = env.calls.find((c) => c.type === 'prompt' && c.sessionId === 's1' && c.text?.includes('重启续跑'))
    assert.ok(call, '恢复后仍应是「重启续跑」文案')
    assert.ok(call.text.includes('A007'))
  } finally {
    svc.dispose()
  }
})

// ── 21. bili 超窗 422 识别 + 队列提示词过滤 ─────────────────────────────
const biliOversizeError = {
  code: 'PI_AI_ERROR',
  message: '422: ' + JSON.stringify({
    type: 'server_error',
    code: 'bili_gate_oversize_refusal_fallback',
    message: 'billion-context refused this request locally: the bili proxy did not come up (spawn failed or is still starting past the wait budget), so this body would go to the provider uncompressed — but its core text alone (est ~1,353,791 tok; 1,353,791 tok optimistic floor, which already exceeds the window on its own) exceeds the model context window (1,000,000); the provider rejects it and every retry re-sends the same oversized history, so the turn cannot succeed while the proxy stays down (#4516/#5613). bili keeps retrying the proxy automatically — retry shortly; if this conversation has outgrown the window, start a fresh session.',
    retryable: true,
  }),
}

await check('自动续跑：bili 超窗 422（code=PI_AI_ERROR）识别为上下文太长 → 新建会话，真实任务不被队列提示词顶掉', async () => {
  const cls = recovery.classifyTurnEnd({ kind: 'error', error: biliOversizeError })
  assert.equal(cls.interruption, true)
  assert.equal(cls.overflow, true)
  assert.match(cls.label, /上下文太长/)
  // 旧正则漏掉的写法：the model context window（无 's）
  assert.equal(recovery.isContextOverflowFailure({ code: 'PI_AI_ERROR', message: 'request exceeds the model context window (1,000,000)' }), true)
  // 普通网络错误不应误判为 overflow
  assert.equal(recovery.isContextOverflowFailure({ code: 'PI_AI_ERROR', message: 'fetch failed: socket hang up' }), false)
  assert.equal(recovery.isContextOverflowFailure({ code: 'PI_AI_ERROR', message: '502 bad gateway' }), false)

  freshStore()
  const env = makeEnv({ s1: {} })
  const created = []
  env.ctx.sessions = {
    get: (id) => {
      if (id !== 's1') return undefined
      return {
        header: { cwd: '/workspace/work2', agentPreset: 'preset-b' },
        deriveMessages: () => [
          { role: 'user', content: '帮我把挂号系统的问题修好' },
          { role: 'assistant', content: [{ type: 'text', text: '已经改了一半，还差回归测试' }] },
          { role: 'user', content: '【排号叫号 · 自动续跑】A015 号。本会话上一次运行因「出错」没有完成\n任务：自动续跑：旧的自动摘要' },
          { role: 'user', content: '过零点后号码要重置，按原顺序排\n<system-reminder>\nTime sampled: 2026-12-28\n</system-reminder>' },
        ],
      }
    },
  }
  env.ctx.agentPresets = {
    presetForSession: () => 'preset-b',
    resolve: async (id) => ({ id: id ?? 'default' }),
    mount: async () => {},
  }
  env.ctx.agents.create = async (options) => {
    created.push(options)
    env.live.set('new-bili', { live: true, running: false, queue: [], pendingInput: [] })
    return { agent: { id: 'new-bili' }, dispose: async () => {} }
  }
  const { svc } = makeService(env)
  try {
    env.startTurn('s1')
    env.finish('s1', { kind: 'error', error: biliOversizeError })
    await waitFor(() => created.length === 1, 3000, 'bili 超窗后新建续跑会话')
    assert.equal(created[0].meta.cwd, '/workspace/work2', '必须在原工作区新建')
    assert.equal(created[0].meta.agentPreset, 'preset-b')
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 'new-bili'), 3000, '新会话叫号')
    const call = env.calls.find((c) => c.type === 'prompt' && c.sessionId === 'new-bili')
    assert.ok(call.text.includes('帮我把挂号系统的问题修好'), '应带真实任务')
    assert.ok(call.text.includes('过零点后号码要重置'), '应带最近一条真实用户消息')
    assert.ok(call.text.includes('还差回归测试'), '应带最后进展')
    assert.ok(!call.text.includes('旧的自动摘要'), '不应把队列自己发的【排号叫号】提示词当任务')
    assert.ok(!call.text.includes('Time sampled'), '应剥掉 system-reminder 块')
    assert.ok(!call.text.includes('自动续跑】A015'), '不应把旧叫号文案带进新任务')
    assert.equal(env.calls.filter((c) => c.type === 'prompt' && c.sessionId === 's1').length, 0, '旧会话不再被叫号')
  } finally {
    svc.dispose()
  }
})

await check('续跑摘要：多条真实用户消息按时间顺序保留，跳过队列提示词与 system-reminder，超长截断不丢最近一条', async () => {
  const messages = [
    { role: 'user', content: '第一件事：修挂号面板' },
    { role: 'assistant', content: '进展一' },
    { role: 'user', content: '【排号叫号 · 到号】A001 号请开始。\n任务：xxx' },
    { role: 'user', content: '第二件事：加过零点重置\n<system-reminder>noise</system-reminder>' },
    { role: 'user', content: '【排号叫号 · 新会话续跑】A003 号。\n原任务：xxx' },
    { role: 'assistant', content: [{ type: 'text', text: '最后进展二' }] },
    { role: 'user', content: 'The Harness was restarted while you were working in this session.' },
  ]
  const sum = recovery.summarizeMessages(messages, { maxTask: 1000, maxProgress: 1000 })
  assert.ok(sum.task.includes('第一件事：修挂号面板'))
  assert.ok(sum.task.includes('第二件事：加过零点重置'))
  assert.ok(sum.task.indexOf('第一件事') < sum.task.indexOf('第二件事'), '按时间顺序保留')
  assert.ok(!sum.task.includes('【排号叫号'))
  assert.ok(!sum.task.includes('system-reminder'))
  assert.ok(!sum.task.includes('noise'))
  assert.ok(!sum.task.includes('The Harness was restarted'))
  assert.equal(sum.progress, '最后进展二')
  // 全是被过滤的自动消息：task 为空（交给续跑提示词里的兜底文案）
  const onlyAuto = recovery.summarizeMessages([{ role: 'user', content: '【排号叫号 · 自动续跑】A015 号。' }])
  assert.equal(onlyAuto.task, '')
  // maxProgress=0：不提炼进展
  assert.equal(recovery.summarizeMessages(messages, { maxTask: 160, maxProgress: 0 }).progress, '')
})

await check('续跑摘要：过滤子智能体/后台任务/定时提醒通知；旧版被污染的交接在叫号时兜底清洗', async () => {
  const messages = [
    { role: 'user', content: '帮我把挂号插件 0.5.0 收尾' },
    { role: 'assistant', content: '已完成 0.5.0 备份，下一步重启核对' },
    { role: 'user', content: '[SCHEDULE REMINDER] This is a scheduled message from the user schedule_id_json: "schedule-1" reminder_prompt_json: "本会话刚才因为 DSH 重启被中断了。"' },
    { role: 'user', content: 'background job pwsh-abc123 (pwsh: Get-ChildItem ...) finished [status: completed, exit code: 0]. Output: ...' },
    { role: 'user', content: 'Background subagent busy-ui finished and will do no further work unless you send it more. Its closing message: 已完成，结论先行：...' },
    { role: 'user', content: 'Agent verifier-933 sent a message: verifier-933 进度（候选 Release）' },
    { role: 'user', content: '<skill_content name="rust-porting"> skill body </skill_content>' },
  ]
  const sum = recovery.summarizeMessages(messages)
  assert.equal(sum.task, '帮我把挂号插件 0.5.0 收尾')
  assert.ok(!sum.task.includes('SCHEDULE REMINDER'))
  assert.ok(!sum.task.includes('Background subagent'))
  assert.ok(!sum.task.includes('background job'))
  assert.ok(!sum.task.includes('Agent verifier'))
  assert.ok(!sum.task.includes('skill_content'))
  assert.equal(sum.progress, '已完成 0.5.0 备份，下一步重启核对')
  // 旧版本已把自动通知写进 continuation.task 的历史票：叫号时兜底清空，不把 busy-ui 的报告当原任务
  const polluted = recovery.continuationPrompt({
    ticket: 'A012',
    continuation: {
      fromSessionId: 'session-old',
      reason: '上下文太长（超出上下文窗口）',
      task: 'Background subagent busy-ui finished and will do no further work unless you send it more. Its closing message: 已完成 busy-workspace 修复',
      progress: '代码检查、39 项队列回归已通过，下一步重启 DSH 加载新版插件',
    },
  })
  assert.ok(!polluted.includes('Background subagent'))
  assert.ok(!polluted.includes('busy-workspace'))
  assert.ok(polluted.includes('没有提取到任务文本'))
  assert.ok(polluted.includes('下一步重启 DSH 加载新版插件'))
})

// ── 22. 优先插队（中间优先级） ─────────────────────────────────────────
await check('模型：三档优先级排序，promotePriority 保留原号并把等待号提到优先档最前', async () => {
  const s = model.createState()
  model.addTicket(s, { sessionId: 'n1' })
  model.addTicket(s, { sessionId: 'n2' })
  model.addTicket(s, { sessionId: 'p1', priority: 'priority' })
  model.addTicket(s, { sessionId: 'g1', priority: 'green' })
  assert.deepEqual(s.waiting.map((t) => t.sessionId), ['g1', 'p1', 'n1', 'n2'])
  const promoted = model.promotePriority(s, { sessionId: 'n2' })
  assert.equal(promoted.ok, true)
  assert.equal(promoted.wasWaiting, true)
  assert.equal(promoted.ticket, 'A002')
  assert.equal(s.waiting.find((t) => t.sessionId === 'n2').ticket, 'A002', '保留原号码')
  assert.deepEqual(s.waiting.map((t) => t.sessionId), ['g1', 'n2', 'p1', 'n1'])
  const added = model.promotePriority(s, { sessionId: 'p3' })
  assert.equal(added.ok, true)
  assert.equal(added.ticket, 'A005')
  assert.deepEqual(s.waiting.map((t) => t.sessionId), ['g1', 'n2', 'p1', 'p3', 'n1'], '新优先号排在已有优先号之后、普通号之前')
  const stillGreen = model.promotePriority(s, { sessionId: 'g1' })
  assert.equal(stillGreen.ok, false)
  assert.equal(stillGreen.code, 'already_green', '不能把绿通降级为优先')
  model.takeNextAsActive(s)
  const after = model.addTicket(s, { sessionId: 'n3', afterSessionId: 'g1' })
  assert.equal(after.ok, true)
  assert.deepEqual(s.waiting.map((t) => t.sessionId), ['n2', 'p1', 'p3', 'n1', 'n3'], '普通号即使排在绿通后面也不能越过优先号；同档按票号 n1(A001) 在 n3(A006) 前')
  const restored = model.normalizeState(JSON.parse(JSON.stringify(s)))
  assert.equal(restored.waiting.find((t) => t.sessionId === 'p3').priority, 'priority')
  assert.deepEqual(restored.waiting.map((t) => t.sessionId), ['n2', 'p1', 'p3', 'n1', 'n3'], '重载后同档普通号仍按票号：n1(A001) 在 n3(A006) 前')
})

await check('优先插队：抢占普通运行号（cancel+暂挂），优先档跑完恢复被暂挂号，再继续其他普通号', async () => {
  freshStore()
  const env = makeEnv({ s1: {}, s2: {}, s3: {} })
  const { svc, notes } = makeService(env)
  try {
    await svc.join({ sessionId: 's1', summary: '普通长任务' })
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's1'), 2000, 's1 叫号')
    await svc.join({ sessionId: 's2', afterSessionId: 's1', summary: '等普通' })

    const r = await svc.priority({ sessionId: 's3', summary: '优先任务' })
    assert.equal(r.ok, true)
    assert.equal(r.ticket, 'A003')
    assert.equal(r.preemptTicket, 'A001')
    assert.equal(r.preempted?.ticket, 'A001')
    assert.ok(env.calls.some((c) => c.type === 'cancel' && c.sessionId === 's1'), '应取消正在运行的普通号 A001 当前回合')
    assert.ok(notes.some((n) => n.kind === 'priority' && n.vars.ticket === 'A003'))
    assert.ok(notes.some((n) => n.kind === 'paused' && n.vars.ticket === 'A001' && n.vars.resume === false && n.vars.reason === 'priority'))

    // 被抢占普通号还没停稳：此时不能叫优先号
    env.live.get('s1').running = true
    await sleep(200)
    assert.ok(!env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's3'), '被抢占会话没停稳前不能叫优先号')

    env.finish('s1', 'aborted')
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's3'), 2500, 's3 优先叫号')
    const snap = svc.snapshot()
    assert.equal(snap.rows[0].sessionId, 's3')
    assert.equal(snap.rows[0].priority, 'priority')
    assert.equal(snap.rows[0].state, 'running')
    assert.ok(snap.rows.some((r) => r.sessionId === 's1' && r.state === 'paused' && r.pausedReason === 'priority'), 'A001 应显示为被优先插队暂挂')

    env.finish('s3')
    await waitFor(() => env.calls.filter((c) => c.type === 'prompt' && c.sessionId === 's1').length === 2, 2500, 'A001 恢复执行')
    const resumeCall = env.calls.filter((c) => c.type === 'prompt' && c.sessionId === 's1')[1]
    assert.match(resumeCall.text, /优先插队已经结束/)
    assert.ok(notes.some((n) => n.kind === 'paused' && n.vars.ticket === 'A001' && n.vars.resume === true && n.vars.reason === 'priority'))
    await sleep(150)
    assert.ok(!env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's2'), 'A002 仍在后面')

    env.finish('s1')
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's2'), 2500, 'A002 叫号')
    env.finish('s2')
    await waitFor(() => svc.snapshot().totals.total === 0, 2000, '队列清空')
  } finally {
    svc.dispose()
  }
})

await check('优先插队：不抢占急诊绿通，绿通结束后优先号先于被暂挂的普通号执行', async () => {
  freshStore()
  const env = makeEnv({ s1: {}, s2: {}, s3: {} })
  const { svc } = makeService(env)
  try {
    await svc.join({ sessionId: 's1', summary: '普通长任务' })
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's1'), 2000, 's1 叫号')
    const g = await svc.green({ sessionId: 's2', summary: '绿通' })
    assert.equal(g.preemptTicket, 'A001')
    env.finish('s1', 'aborted')
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's2'), 2500, '绿通 s2 叫号')
    const cancelsBefore = env.calls.filter((c) => c.type === 'cancel' && c.sessionId === 's2').length

    const p = await svc.priority({ sessionId: 's3', summary: '优先' })
    assert.equal(p.ok, true)
    assert.equal(p.preempted, null)
    assert.equal(p.preemptTicket, null)
    assert.equal(env.calls.filter((c) => c.type === 'cancel' && c.sessionId === 's2').length, cancelsBefore, '不得取消正在运行的绿通')
    const raw = svc.getState()
    assert.equal(raw.active.sessionId, 's2')
    assert.notEqual(raw.active.status, 'preempted')
    assert.equal(raw.active.priority, 'green')
    assert.deepEqual(raw.waiting.map((t) => t.sessionId), ['s3', 's1'], '优先号排在绿通之后、被暂挂普通号之前')

    env.finish('s2')
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's3'), 2500, '优先 s3 叫号')
    assert.ok(!env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's1' && c.text.includes('优先插队已经结束')), '优先号未完成前不恢复普通号')
    env.finish('s3')
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's1' && c.text.includes('恢复')), 2500, '普通号 s1 恢复')
    env.finish('s1')
    await waitFor(() => svc.snapshot().totals.total === 0, 2000, '队列清空')
  } finally {
    svc.dispose()
  }
})

await check('优先插队：不抢占同档优先运行号', async () => {
  freshStore()
  const env = makeEnv({ s1: {}, p1: {}, q1: {} })
  const { svc } = makeService(env)
  try {
    await svc.join({ sessionId: 's1', summary: '普通' })
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's1'), 2000, 's1 叫号')
    const first = await svc.priority({ sessionId: 'p1', summary: '优先一' })
    assert.equal(first.preemptTicket, 'A001')
    env.finish('s1', 'aborted')
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 'p1'), 2500, 'p1 叫号')
    const cancelsBefore = env.calls.filter((c) => c.type === 'cancel' && c.sessionId === 'p1').length

    const second = await svc.priority({ sessionId: 'q1', summary: '优先二' })
    assert.equal(second.ok, true)
    assert.equal(second.preempted, null)
    assert.equal(second.preemptTicket, null)
    assert.equal(env.calls.filter((c) => c.type === 'cancel' && c.sessionId === 'p1').length, cancelsBefore, '不得取消同档优先号')
    assert.equal(svc.getState().active.sessionId, 'p1')
    assert.deepEqual(svc.getState().waiting.map((t) => t.sessionId), ['q1', 's1'])

    env.finish('p1')
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 'q1'), 2500, 'q1 叫号')
    env.finish('q1')
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's1' && c.text.includes('恢复')), 2500, 's1 恢复')
    env.finish('s1')
    await waitFor(() => svc.snapshot().totals.total === 0, 2000, '队列清空')
  } finally {
    svc.dispose()
  }
})

await check('优先插队：preemptOnPriority=false 时不抢占普通号，等它结束再跑优先号', async () => {
  freshStore()
  const env = makeEnv({ s1: {}, s2: {} })
  const { svc } = makeService(env)
  try {
    await svc.updateConfig({ preemptOnPriority: false })
    await svc.join({ sessionId: 's1', summary: '普通' })
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's1'), 2000, 's1 叫号')
    const r = await svc.priority({ sessionId: 's2', summary: '优先' })
    assert.equal(r.ok, true)
    assert.equal(r.preempted, null)
    assert.equal(r.preemptTicket, null)
    assert.ok(!env.calls.some((c) => c.type === 'cancel' && c.sessionId === 's1'))
    assert.equal(svc.getState().active.sessionId, 's1')
    env.finish('s1')
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's2'), 2500, 's2 优先叫号')
    env.finish('s2')
    await waitFor(() => svc.snapshot().totals.total === 0, 2000, '队列清空')
  } finally {
    svc.dispose()
  }
})

await check('优先插队：配置默认开启、可持久化关闭，通知与状态文案带优先标签', async () => {
  const cfg = paths.defaultConfig()
  assert.equal(cfg.preemptOnPriority, true)
  assert.equal(cfg.notifyTriggers.priority, true)
  assert.ok(paths.NOTIFY_TRIGGER_KEYS.includes('priority'))
  assert.equal(paths.mergeConfig({ preemptOnPriority: false }, null).preemptOnPriority, false)
  assert.equal(paths.mergeConfig(cfg, { preemptOnPriority: false }).preemptOnPriority, false)
  assert.equal(paths.mergeConfig({ preemptOnPriority: 'nope' }, null).preemptOnPriority, true)
  const notifyMod = await load('lib/notify.js')
  const msg = notifyMod.buildMessage('priority', { ticket: 'A009', summary: '插入任务', sessionId: 's3', preemptTicket: 'A001' })
  assert.match(msg.title, /优先插队 A009/)
  assert.match(msg.text, /A001 已被暂挂/)
  const paused = notifyMod.buildMessage('paused', { ticket: 'A001', summary: '普通任务', sessionId: 's1', resume: false, reason: 'priority' })
  assert.match(paused.title, /优先插队/)
  assert.match(paused.text, /优先插队/)
})

await check('优先级排序：新绿通永远第一，被抢占的旧绿通紧跟抢占者，被抢占的优先号排在所有等待优先号之前', async () => {
  const now = Date.now()
  // 场景 A：绿通 G0 运行中，G1 在等；新绿通 G2 抢占 G0。
  let s = model.createState()
  model.addTicket(s, { sessionId: 'g0', summary: '绿通0', priority: 'green', now })
  model.takeNextAsActive(s, now)
  assert.equal(s.active.sessionId, 'g0')
  model.addTicket(s, { sessionId: 'g1', summary: '绿通1', priority: 'green', now })
  assert.deepEqual(s.waiting.map((t) => t.sessionId), ['g1'])
  model.promoteGreen(s, { sessionId: 'g2', summary: '绿通2', now })
  s.active.status = 'preempted'
  s.active.preemptedBy = 'green'
  assert.equal(s.active.status, 'preempted')
  assert.equal(s.active.preemptedBy, 'green')
  model.parkPreemptedActive(s, now, 'green')
  assert.deepEqual(s.waiting.map((t) => t.sessionId), ['g2', 'g0', 'g1'], '新绿通先跑，被抢占旧绿通紧跟其后，再是其他绿通')
  assert.equal(s.waiting[1].paused, true)
  assert.equal(s.waiting[1].pausedReason, 'green')

  // 场景 B：优先 P1 运行中，P2 在等；绿通 G 抢占 P1 后，P1 回到优先档最前（P2 之前）。
  s = model.createState()
  model.addTicket(s, { sessionId: 'p1', summary: '优先1', priority: 'priority', now })
  model.takeNextAsActive(s, now)
  assert.equal(s.active.sessionId, 'p1')
  model.addTicket(s, { sessionId: 'p2', summary: '优先2', priority: 'priority', now })
  model.addTicket(s, { sessionId: 'n1', summary: '普通1', priority: 'normal', now })
  assert.deepEqual(s.waiting.map((t) => t.sessionId), ['p2', 'n1'])
  model.promoteGreen(s, { sessionId: 'g', summary: '绿通', now })
  s.active.status = 'preempted'
  s.active.preemptedBy = 'green'
  assert.equal(s.active.preemptedBy, 'green')
  model.parkPreemptedActive(s, now, 'green')
  assert.deepEqual(s.waiting.map((t) => t.sessionId), ['g', 'p1', 'p2', 'n1'], '被抢占的优先号在等待优先号之前、普通号之前')
  assert.equal(s.waiting[1].paused, true)
  assert.equal(s.waiting[1].pausedReason, 'green')
  const next = model.takeNextAsActive(s, now)
  assert.equal(next.sessionId, 'g')
  assert.deepEqual(s.waiting.map((t) => t.sessionId), ['p1', 'p2', 'n1'])
})

// ── 36. 九档：类别优先于等级，同类别特级 > 高级 > 普通，默认普通 ───────────────
await check('九档：类别优先于等级，同类别特级>高级>普通，未指定等级默认普通', async () => {
  assert.equal(model.normalizeGrade(undefined), 'ordinary')
  assert.equal(model.normalizePriority(undefined), 'normal')
  assert.equal(model.normalizeGrade('特级'), 'special')
  assert.equal(model.normalizeGrade('高级'), 'high')
  assert.equal(model.normalizeGrade('普通'), 'ordinary')
  assert.equal(model.normalizeGrade('special'), 'special')
  assert.equal(model.normalizeGrade('乱七八糟'), 'ordinary')
  assert.equal(model.levelLabel('green', 'special'), '急诊·特级')
  assert.equal(model.levelLabel('priority', 'high'), '插队·高级')
  assert.equal(model.levelLabel('normal', undefined), '挂号·普通')
  // 挂号的最高级也比插队/急诊的最低级低
  assert.ok(model.ticketRank({ priority: 'normal', grade: 'special' }) < model.ticketRank({ priority: 'priority', grade: 'ordinary' }))
  assert.ok(model.ticketRank({ priority: 'priority', grade: 'special' }) < model.ticketRank({ priority: 'green', grade: 'ordinary' }))

  const now = Date.now()
  const s = model.createState()
  model.addTicket(s, { sessionId: 'g-o', priority: 'green', now })
  model.addTicket(s, { sessionId: 'g-s', priority: 'green', grade: '特级', now })
  model.addTicket(s, { sessionId: 'g-h', priority: 'green', grade: 'high', now })
  model.addTicket(s, { sessionId: 'p-o', priority: 'priority', now })
  model.addTicket(s, { sessionId: 'p-s', priority: 'priority', grade: 'special', now })
  model.addTicket(s, { sessionId: 'n-s', priority: 'normal', grade: 'special', now })
  model.addTicket(s, { sessionId: 'n-o', priority: 'normal', now })
  assert.deepEqual(
    s.waiting.map((t) => t.sessionId),
    ['g-s', 'g-h', 'g-o', 'p-s', 'p-o', 'n-s', 'n-o'],
    '九档复合顺序：急诊特级 > 高级 > 普通 > 插队特级 > 普通 > 挂号特级 > 普通',
  )
  assert.equal(s.waiting.find((t) => t.sessionId === 'g-o').grade, 'ordinary')
  assert.equal(s.waiting.find((t) => t.sessionId === 'p-o').grade, 'ordinary')
  assert.equal(s.waiting.find((t) => t.sessionId === 'n-o').grade, 'ordinary')

  // 已在等待的号提升绿通并带等级：保留原号，按新档位重排
  const s2 = model.createState()
  model.addTicket(s2, { sessionId: 'x', priority: 'normal', grade: 'special', now })
  model.addTicket(s2, { sessionId: 'y', priority: 'priority', grade: 'ordinary', now })
  const oldTicket = s2.waiting.find((t) => t.sessionId === 'x').ticket
  const promoted = model.promoteGreen(s2, { sessionId: 'x', grade: '高级', now })
  assert.equal(promoted.ok, true)
  assert.equal(promoted.ticket, oldTicket)
  assert.deepEqual(s2.waiting.map((t) => t.sessionId), ['x', 'y'])
  assert.equal(s2.waiting[0].priority, 'green')
  assert.equal(s2.waiting[0].grade, 'high')
})

// ── 36b. 等待顺序：同档按取号先后，不按入队/结束先后 ──────────────────────
await check('等待排序：同档按票号升序（晚入队的低票号排前），档位仍优先，暂挂仍最前，旧状态重排', async () => {
  const now = Date.now()
  // 复现线上：运行中先占号 A022、A023；A023 先结束入队，A022 后结束入队。
  const s = model.createState()
  model.reserveTicket(s, { sessionId: 'sid-22', now })
  model.reserveTicket(s, { sessionId: 'sid-21', now: now + 1 })
  model.reserveTicket(s, { sessionId: 'sid-23', now: now + 2 })
  const r23 = model.addTicket(s, { sessionId: 'sid-23', summary: '先入队', now: now + 2000 })
  const r22 = model.addTicket(s, { sessionId: 'sid-21', summary: '后入队', now: now + 3000 })
  const r21 = model.addTicket(s, { sessionId: 'sid-22', summary: '再后入队', now: now + 4000 })
  // 占号：A001=sid-22，A002=sid-21，A003=sid-23；入队先后：A002 → A001 → A003
  assert.equal(r22.ticket, 'A002')
  assert.equal(r23.ticket, 'A003')
  assert.equal(r21.ticket, 'A001')
  assert.deepEqual(s.waiting.map((t) => t.ticket), ['A001', 'A002', 'A003'], '同档普通号按取号先后：A001→A002→A003，与入队先后无关')
  assert.deepEqual(s.waiting.map((t) => t.sessionId), ['sid-22', 'sid-21', 'sid-23'])

  // 新加入的同档普通号（更高票号）仍排在队尾
  const r24 = model.addTicket(s, { sessionId: 'sid-24', summary: '新号', now: now + 5000 })
  assert.equal(r24.ticket, 'A004')
  assert.deepEqual(s.waiting.map((t) => t.ticket), ['A001', 'A002', 'A003', 'A004'])

  // 高优先级（即使票号更大）仍排在普通号前
  const g = model.createState()
  model.reserveTicket(g, { sessionId: 'n1', now })
  model.reserveTicket(g, { sessionId: 'g2', now })
  model.addTicket(g, { sessionId: 'n1', priority: 'normal', now: now + 3000 })
  model.addTicket(g, { sessionId: 'g2', priority: 'green', grade: 'special', now: now + 4000 })
  assert.deepEqual(g.waiting.map((t) => t.ticket), ['A002', 'A001'], '急诊特级 A002 仍排在普通 A001 前面')

  // 暂挂（待恢复）仍优先于同档非暂挂号，不参与票号重排
  const p = model.createState()
  model.addTicket(p, { sessionId: 'a', priority: 'normal', now })
  model.addTicket(p, { sessionId: 'b', priority: 'normal', now: now + 1 })
  p.waiting[1].paused = true
  model.sortWaiting(p)
  assert.deepEqual(p.waiting.map((t) => t.sessionId), ['b', 'a'], '同档暂挂号排在非暂挂号前')

  // 旧状态文件里顺序是错的：normalizeState 读取排序时也会按票号纠正
  const old = model.createState()
  model.addTicket(old, { sessionId: 'x', now })
  model.addTicket(old, { sessionId: 'y', now })
  model.addTicket(old, { sessionId: 'z', now })
  old.waiting.reverse()
  const normalized = model.normalizeState(old)
  assert.deepEqual(normalized.waiting.map((t) => t.ticket), ['A001', 'A002', 'A003'], 'normalizeState 重排旧状态为票号升序')
  // 票号数值比较：A99 在 A100 前
  const big = model.createState()
  big.waiting = [
    { ticket: 'A100', sessionId: 'b100', priority: 'normal', grade: 'ordinary', enqueuedAt: now },
    { ticket: 'A99', sessionId: 'b99', priority: 'normal', grade: 'ordinary', enqueuedAt: now - 1 },
  ]
  model.sortWaiting(big)
  assert.deepEqual(big.waiting.map((t) => t.ticket), ['A99', 'A100'], '票号按数值比较而非字符串')
})

// ── 37. 调度：同类别等级高者抢占低等级运行号并恢复（reason=grade） ─────────────
await check('调度：挂号特级抢占挂号普通运行号（暂挂），优先类别不被挂号特级抢占，恢复带等级原因', async () => {
  freshStore()
  const env = makeEnv({ s1: {}, s2: {}, s3: {} })
  const { svc, notes } = makeService(env)
  try {
    await svc.join({ sessionId: 's1', summary: '普通任务' })
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's1'), 2000, 's1 叫号')
    assert.match(env.calls.find((c) => c.type === 'prompt' && c.sessionId === 's1').text, /挂号·普通/)
    assert.match(env.calls.find((c) => c.type === 'prompt' && c.sessionId === 's1').text, /无人值守模式/, '进入挂号系统的会话提示词必须声明无人值守')

    const r = await svc.join({ sessionId: 's2', summary: '挂号特级', grade: '特级' })
    assert.equal(r.ok, true)
    assert.equal(r.grade, 'special')
    assert.equal(r.level, '挂号·特级')
    assert.equal(r.preemptTicket, 'A001')
    assert.equal(r.preempted?.reason, 'grade')
    assert.ok(env.calls.some((c) => c.type === 'cancel' && c.sessionId === 's1'))
    assert.ok(notes.some((n) => n.kind === 'paused' && n.vars.reason === 'grade' && n.vars.resume === false))
    env.finish('s1', 'aborted')
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's2'), 2500, 's2 叫号')
    const s2snap = svc.snapshot().rows.find((r) => r.sessionId === 's2')
    assert.equal(s2snap.level, '挂号·特级')
    const s1row = svc.snapshot().rows.find((r) => r.sessionId === 's1')
    assert.equal(s1row.state, 'paused')
    assert.equal(s1row.pausedReason, 'grade')
    env.finish('s2')
    await waitFor(() => env.calls.filter((c) => c.type === 'prompt' && c.sessionId === 's1').length === 2, 2500, 's1 恢复')
    const resume = env.calls.filter((c) => c.type === 'prompt' && c.sessionId === 's1')[1]
    assert.match(resume.text, /等级更高的号已经结束/)
    assert.ok(notes.some((n) => n.kind === 'paused' && n.vars.ticket === 'A001' && n.vars.resume === true && n.vars.reason === 'grade'))
    env.finish('s1')
    await waitFor(() => svc.snapshot().totals.total === 0, 2000, '队列清空')

    // 插队·普通 运行中，挂号·特级 不抢占（类别优先于等级）
    freshStore()
    const env2 = makeEnv({ p1: {}, p2: {}, n1: {} })
    const { svc: svc2 } = makeService(env2)
    try {
      await svc2.join({ sessionId: 'p1', summary: '插队', priority: 'priority' })
      await waitFor(() => env2.calls.some((c) => c.type === 'prompt' && c.sessionId === 'p1'), 2000, 'p1 叫号')
      const nr = await svc2.join({ sessionId: 'n1', summary: '挂号特级', grade: 'special' })
      assert.equal(nr.ok, true)
      assert.equal(nr.preempted, null, '挂号特级不得抢占插队·普通')
      assert.ok(!env2.calls.some((c) => c.type === 'cancel' && c.sessionId === 'p1'))
      const raw = svc2.getState()
      assert.equal(raw.active.sessionId, 'p1')
      assert.notEqual(raw.active.status, 'preempted')
      env2.finish('p1')
      await waitFor(() => env2.calls.some((c) => c.type === 'prompt' && c.sessionId === 'n1'), 2500, 'n1 叫号')
      env2.finish('n1')
      await waitFor(() => svc2.snapshot().totals.total === 0, 2000, '队列清空')
    } finally {
      svc2.dispose()
    }
  } finally {
    svc.dispose()
  }
})

// ── 38. 九档下的绿通/插队工具带 grade 的抢占行为 ───────────────────────────
await check('九档抢占：急诊高级抢占急诊普通；插队高级不抢占急诊普通；插队高级抢占插队普通', async () => {
  freshStore()
  const env = makeEnv({ g1: {}, g2: {}, p1: {} })
  const { svc } = makeService(env)
  try {
    await svc.green({ sessionId: 'g1', summary: '急诊普通' })
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 'g1'), 2000, 'g1 叫号')
    assert.match(env.calls.find((c) => c.type === 'prompt' && c.sessionId === 'g1').text, /急诊·普通/)
    const g2 = await svc.green({ sessionId: 'g2', summary: '急诊高级', grade: '高级' })
    assert.equal(g2.level, '急诊·高级')
    assert.equal(g2.preemptTicket, 'A001')
    assert.equal(g2.preempted?.reason, 'green')
    env.finish('g1', 'aborted')
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 'g2'), 2500, 'g2 叫号')
    const p1 = await svc.priority({ sessionId: 'p1', summary: '插队高级', grade: '高级' })
    assert.equal(p1.level, '插队·高级')
    assert.equal(p1.preempted, null, '插队高级不得抢占急诊普通')
    env.finish('g2')
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 'g1' && c.text.includes('恢复执行')), 2500, '恢复')
    env.finish('g1')
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 'p1'), 2500, 'p1 叫号')
    const raw = svc.getState()
    assert.equal(raw.active.sessionId, 'p1')
    assert.equal(raw.active.grade, 'high')
    env.finish('p1')
    await waitFor(() => svc.snapshot().totals.total === 0, 2000, '队列清空')

    // 同级重置：插队普通运行中，插队高级抢占
    freshStore()
    const env2 = makeEnv({ a: {}, b: {} })
    const { svc: svc2 } = makeService(env2)
    try {
      await svc2.priority({ sessionId: 'a', summary: '插队普通' })
      await waitFor(() => env2.calls.some((c) => c.type === 'prompt' && c.sessionId === 'a'), 2000, 'a 叫号')
      const hi = await svc2.priority({ sessionId: 'b', summary: '插队高级', grade: 'special' })
      assert.equal(hi.preemptTicket, 'A001', '插队·特级 应抢占 插队·普通')
      assert.equal(hi.preempted?.reason, 'priority')
      env2.finish('a', 'aborted')
      await waitFor(() => env2.calls.some((c) => c.type === 'prompt' && c.sessionId === 'b'), 2500, 'b 叫号')
      env2.finish('b')
      await waitFor(() => env2.calls.filter((c) => c.type === 'prompt' && c.sessionId === 'a').length === 2, 2500, 'a 恢复')
      env2.finish('a')
      await waitFor(() => svc2.snapshot().totals.total === 0, 2000, '队列清空')
    } finally {
      svc2.dispose()
    }
  } finally {
    svc.dispose()
  }
})

// ── 39. 无人值守：进入挂号系统的会话遇到提问自动按推荐/最稳妥回答 ─────────────
await check('无人值守：仅对进入挂号系统的会话自动回答普通提问；推荐优先、多选选推荐、自由提问用 custom、intent 与系统外会话不接管', async () => {
  freshStore()
  const env = makeEnv({ s1: {}, s2: {} })
  const { svc } = makeService(env)
  try {
    const fns = env.handlers?.get('user-questions/request') ?? []
    assert.ok(fns.length >= 1, 'service 应注册 user-questions/request 处理器')
    const handler = fns[0]
    let nextCalled = 0
    const next = async () => { nextCalled += 1; return { answers: [{ id: 'from-next', selected: [] }] } }
    const req = (sessionId, questions) => ({ agent: { session: { header: { id: sessionId } } }, questions })

    // 不在挂号系统的会话：交回 next
    const outside = await handler(req('s1', [{ id: 'q0', question: '选一个', options: [{ label: '推荐方案 (Recommended)' }, { label: '方案B' }] }]), next)
    assert.equal(nextCalled, 1)
    assert.deepEqual(outside, { answers: [{ id: 'from-next', selected: [] }] })

    await svc.join({ sessionId: 's1', summary: '排队中的会话' })
    assert.ok(svc._internals.isManagedSession('s1'))
    assert.equal(svc._internals.isManagedSession('s2'), false)

    // 单选：推荐项优先
    const single = await handler(req('s1', [{
      id: 'q1', question: '怎么做', options: [{ label: '推荐方案 (Recommended)' }, { label: '方案B' }],
    }]), next)
    assert.equal(nextCalled, 1, '接管后不应调用 next')
    assert.deepEqual(single, { answers: [{ id: 'q1', selected: ['推荐方案'] }] }, '推荐项提交时应去掉 (Recommended) 后缀')

    // 单选：无推荐标记时选第一项
    const noRec = await handler(req('s1', [{ id: 'q2', question: '哪个', options: [{ label: '第一项' }, { label: '第二项' }] }]), next)
    assert.deepEqual(noRec.answers, [{ id: 'q2', selected: ['第一项'] }])

    // 多选：选中所有推荐项
    const multi = await handler(req('s1', [{
      id: 'q3', question: '多选', multiSelect: true,
      options: [{ label: 'A（推荐）' }, { label: 'B' }, { label: 'C (Recommended)' }],
    }]), next)
    assert.deepEqual(multi.answers, [{ id: 'q3', selected: ['A（推荐）', 'C'] }])

    // 自由提问（无 options）：用 custom 文本推进
    const free = await handler(req('s1', [{ id: 'q4', question: '请给项目起名' }]), next)
    assert.equal(free.answers[0].id, 'q4')
    assert.deepEqual(free.answers[0].selected, [])
    assert.match(free.answers[0].custom, /无人值守/)

    // 审批/计划评审 intent：不触碰，交回 next
    const before = nextCalled
    const approval = await handler(req('s1', [{
      id: 'q5', question: '允许执行？', intent: { kind: 'approval', approve: '允许', reject: '拒绝' },
      options: [{ label: '允许' }, { label: '拒绝' }],
    }]), next)
    assert.equal(nextCalled, before + 1)
    assert.deepEqual(approval, { answers: [{ id: 'from-next', selected: [] }] })

    // 空问题：不接管
    const empty = await handler(req('s1', []), next)
    assert.equal(nextCalled, before + 2)
    assert.deepEqual(empty, { answers: [{ id: 'from-next', selected: [] }] })

    // 活动号被抢占/叫号后仍算挂号系统内（提示词带无人值守）
    svc.cancel({ sessionId: 's1' })
  } finally {
    svc.dispose()
  }
})

// ── 停诊 / 恢复出诊 ─────────────────────────────────────────────────────
await check('停诊：等待号转入停诊名单、停诊期间拒绝新号与改诊、恢复出诊保留档位重新发号', async () => {
  freshStore()
  const env = makeEnv({ s1: {}, s2: {}, s3: {}, s4: {} })
  const { svc } = makeService(env)
  try {
    const g = await svc.green({ sessionId: 's1', summary: '急诊特级长跑', grade: 'special' })
    assert.equal(g.ok, true)
    assert.equal(g.ticket, 'A001')
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's1'), 2000, 'A001 叫号')
    const j2 = await svc.join({ sessionId: 's2', summary: '等待甲', afterSessionId: 's1' })
    assert.equal(j2.ticket, 'A002')
    const j3 = await svc.join({ sessionId: 's3', summary: '等待乙', afterSessionId: 's1', grade: 'high' })
    assert.equal(j3.ticket, 'A003')

    const stopped = await svc.stop()
    assert.equal(stopped.ok, true)
    assert.equal(stopped.closed, true)
    assert.equal(stopped.suspendedCount, 2)
    assert.equal(stopped.moved.length, 2)
    assert.equal(stopped.active.ticket, 'A001', '正在运行的号保留，跑完本轮再停')
    let snap = svc.snapshot()
    assert.equal(snap.clinicClosed, true)
    assert.equal(snap.totals.suspended, 2)
    assert.deepEqual(
      snap.rows.filter((r) => r.state === 'suspended').map((r) => [r.ticket, r.sessionId]).sort((a, b) => a[0].localeCompare(b[0])),
      [['A002', 's2'], ['A003', 's3']],
    )
    assert.ok(snap.moves.some((m) => m.type === 'suspend' && m.from === 'A002' && m.sessionId === 's2'))
    assert.equal((await svc.stop()).code, 'already_closed')

    // 停诊期间：取号/绿通/插队/重挂/改诊全部拒绝
    for (const [fn, args] of [
      [svc.reschedule, { sessionId: 's2' }],
      [svc.reschedule, { ticket: 'A001' }],
      [svc.join, { sessionId: 's4', summary: '新号' }],
      [svc.green, { sessionId: 's4', summary: '急件' }],
      [svc.priority, { sessionId: 's4', summary: '插队' }],
      [svc.reenroll, { sessionId: 's2', summary: '重挂' }],
    ]) {
      const rejected = await fn(args)
      assert.equal(rejected.ok, false, `${fn.name} 停诊期间应拒绝`)
      assert.equal(rejected.code, 'clinic_closed', `${fn.name} 应返回 clinic_closed`)
    }
    // 停诊中的号被 pre-step 冻结
    const pre = await env.preStep('s2')
    assert.equal(pre.nextCalled, false)
    assert.deepEqual(pre.result, { kind: 'reject' })

    // 取消停诊中的号：直接移出名单、不发给 controller
    const canceled = await svc.cancel({ sessionId: 's2' })
    assert.equal(canceled.ok, true)
    assert.equal(canceled.wasSuspended, true)
    snap = svc.snapshot()
    assert.equal(snap.totals.suspended, 1)
    assert.deepEqual(snap.rows.filter((r) => r.state === 'suspended').map((r) => r.ticket), ['A003'])
    assert.ok(!env.calls.some((c) => c.type === 'cancel' && c.sessionId === 's2'), '停诊号不在运行，不应发取消请求')

    // 停诊期间运行号跑完：不再叫下一个等待号
    env.finish('s1')
    await waitFor(() => svc.snapshot().totals.active === 0, 2000, '停诊中运行号收尾')
    await sleep(150)
    assert.ok(!env.calls.some((c) => c.type === 'prompt' && c.sessionId !== 's1'), '停诊期间不得叫等待号')
    snap = svc.snapshot()
    assert.equal(snap.totals.active, 0)
    assert.equal(snap.totals.suspended, 1)

    // 恢复出诊：停诊号保留档位，旧号作废，按原顺序从当前最大号 +1 重新发号
    const resumed = await svc.resume()
    assert.equal(resumed.ok, true)
    assert.equal(resumed.resumed, 1)
    assert.equal(resumed.assignments.length, 1)
    const a = resumed.assignments[0]
    assert.equal(a.from, 'A003')
    assert.equal(a.sessionId, 's3')
    assert.equal(a.to, 'A004')
    assert.equal(a.priority, 'normal')
    assert.equal(a.grade, 'high')
    assert.equal(a.level, '挂号·高级')
    snap = svc.snapshot()
    assert.equal(snap.clinicClosed, false)
    assert.equal(snap.totals.suspended, 0)
    const revived = snap.rows.find((r) => r.sessionId === 's3')
    assert.equal(revived.ticket, 'A004')
    assert.equal(revived.reopenedFrom, 'A003')
    assert.ok(snap.moves.some((m) => m.type === 'reopen' && m.from === 'A003' && m.to === 'A004' && m.grade === 'high'))
    assert.equal((await svc.resume()).code, 'not_closed')

    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's3'), 2500, '恢复出诊后 A004 叫号')
    env.finish('s3')
    await waitFor(() => svc.snapshot().totals.total === 0, 2000, '恢复后队列清空')
  } finally {
    svc.dispose()
  }
})

await check('停诊兜底：空队列停诊→恢复不出错、不凭空发号，重复操作返回幂等提示', async () => {
  freshStore()
  const env = makeEnv({ s1: {} })
  const { svc } = makeService(env)
  try {
    assert.equal(svc.snapshot().totals.total, 0)
    const stopped = await svc.stop()
    assert.equal(stopped.ok, true)
    assert.equal(stopped.closed, true)
    assert.equal(stopped.suspendedCount, 0)
    assert.equal(stopped.empty, true, '空队列停诊应标记 empty=true')
    assert.equal(stopped.active, null)
    let snap = svc.snapshot()
    assert.equal(snap.clinicClosed, true)
    assert.equal(snap.totals.total, 0)
    // 重复停诊：幂等提示，仍明确 empty
    const again = await svc.stop()
    assert.equal(again.ok, false)
    assert.equal(again.code, 'already_closed')
    assert.equal(again.empty, true)
    // 停诊期间新号仍被拒绝
    const rejected = await svc.join({ sessionId: 's1', summary: '停诊期' })
    assert.equal(rejected.ok, false)
    assert.equal(rejected.code, 'clinic_closed')
    // 空队列恢复出诊：成功、resumed=0、empty=true，不凭空叫任何会话
    const resumed = await svc.resume()
    assert.equal(resumed.ok, true)
    assert.equal(resumed.resumed, 0)
    assert.equal(resumed.empty, true, '空停诊名单恢复应标记 empty=true')
    assert.equal(resumed.recovered, false)
    assert.deepEqual(resumed.assignments, [])
    snap = svc.snapshot()
    assert.equal(snap.clinicClosed, false)
    assert.equal(snap.totals.total, 0)
    await sleep(150)
    assert.equal(env.calls.filter((c) => c.type === 'prompt').length, 0, '空队列停诊再恢复不得凭空发号')
    // 再次恢复：not_closed 幂等提示
    const againResume = await svc.resume()
    assert.equal(againResume.ok, false)
    assert.equal(againResume.code, 'not_closed')
    assert.equal(againResume.empty, true)
    // 恢复后队列照常可用
    const j = await svc.join({ sessionId: 's1', summary: '恢复后新号' })
    assert.equal(j.ok, true)
    assert.equal(j.ticket, 'A001', '空队列停诊/恢复不消耗号码')
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's1'), 2000, '恢复后新号叫号')
    env.finish('s1')
    await waitFor(() => svc.snapshot().totals.total === 0, 2000, '恢复后新号完成')
  } finally {
    svc.dispose()
  }
})

await check('停诊兜底：停诊期间运行号被中断→转入停诊名单保留 autoResume，恢复出诊后重新发号并自动续跑', async () => {
  freshStore()
  const env = makeEnv({ s1: {} })
  const { svc } = makeService(env)
  try {
    const g = await svc.join({ sessionId: 's1', summary: '长任务' })
    assert.equal(g.ok, true)
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's1'), 2000, 'A001 叫号')
    const stopped = await svc.stop()
    assert.equal(stopped.ok, true)
    assert.equal(stopped.suspendedCount, 0)
    assert.equal(stopped.active.ticket, 'A001', '停诊不打断运行中的号')
    // 停诊期间运行号被限流中断：不能被 checkActive 当成 completed 静默消失
    env.finish('s1', { kind: 'error', error: { code: 'RATE_LIMIT', message: 'rate limited' } })
    await sleep(80)
    let snap = svc.snapshot()
    assert.equal(snap.totals.active, 0, '中断的运行号应离开 active')
    assert.equal(snap.totals.suspended, 1, '中断的运行号应转入停诊名单')
    const parked = snap.rows.find((r) => r.state === 'suspended')
    assert.equal(parked.ticket, 'A001')
    assert.equal(parked.sessionId, 's1')
    assert.equal(svc.getState().clinic.suspended[0].autoResume, true, '应带自动续跑标记')
    assert.equal(snap.history.filter((h) => h.ticket === 'A001').length, 0, '不应被记为已完成/出错历史')
    assert.equal(env.calls.filter((c) => c.type === 'prompt' && c.sessionId === 's1').length, 1, '停诊期间不自动续跑、不叫新号')
    // 恢复出诊：停诊名单里的中断号重新发号并自动续跑
    const resumed = await svc.resume()
    assert.equal(resumed.ok, true)
    assert.equal(resumed.resumed, 1)
    assert.equal(resumed.assignments[0].from, 'A001')
    assert.equal(resumed.assignments[0].to, 'A002')
    await waitFor(() => env.calls.filter((c) => c.type === 'prompt' && c.sessionId === 's1').length >= 2, 2500, '恢复后自动续跑叫号')
    const prompts = env.calls.filter((c) => c.type === 'prompt' && c.sessionId === 's1')
    assert.ok(prompts[prompts.length - 1].text.includes('自动续跑'), '续跑提示词应带自动续跑说明')
    env.finish('s1')
    await waitFor(() => svc.snapshot().totals.total === 0, 2000, '续跑号完成')
  } finally {
    svc.dispose()
  }
})

await check('停诊兜底：未停诊但停诊名单残留（异常状态）时恢复出诊可自愈，并丢弃缺 sessionId 的坏条目', async () => {
  freshStore()
  const env = makeEnv({ s1: {}, s2: {} })
  const { svc } = makeService(env)
  try {
    const state = svc.getState()
    state.clinic.closed = false
    state.clinic.suspended = [
      { ticket: 'A007', line: 'outpatient', sessionId: 's2', summary: '残留号', priority: 'normal', grade: 'high', enqueuedAt: Date.now(), suspendedAt: Date.now() },
      { ticket: 'A008', line: 'outpatient', summary: '缺 sessionId 的坏条目', priority: 'normal', grade: 'ordinary', enqueuedAt: Date.now(), suspendedAt: Date.now() },
      { ticket: 'A009', line: 'outpatient', sessionId: 's2', summary: '重复 sessionId', priority: 'normal', grade: 'ordinary', enqueuedAt: Date.now(), suspendedAt: Date.now() },
    ]
    const resumed = await svc.resume()
    assert.equal(resumed.ok, true, '异常残留状态应允许恢复自愈')
    assert.equal(resumed.recovered, true)
    assert.equal(resumed.dropped, 2, '缺 sessionId 与重复 sessionId 的条目应被丢弃并计数')
    assert.equal(resumed.resumed, 1)
    assert.equal(resumed.assignments[0].sessionId, 's2')
    assert.equal(resumed.assignments[0].grade, 'high', '保留原档位')
    const snap = svc.snapshot()
    assert.equal(snap.clinicClosed, false)
    assert.equal(snap.totals.suspended, 0)
    assert.equal(snap.rows.filter((r) => r.sessionId === 's2').length, 1)
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's2'), 2500, '自愈号叫号')
    env.finish('s2')
    await waitFor(() => svc.snapshot().totals.total === 0, 2000, '自愈号完成')
  } finally {
    svc.dispose()
  }
})

// ── 改诊 ────────────────────────────────────────────────────────────────
await check('改诊：运行中/等待中的号保留档位重新排队，旧号作废且不影响其他号', async () => {
  freshStore()
  const env = makeEnv({ a: {}, b: {} })
  const { svc } = makeService(env)
  try {
    const g = await svc.green({ sessionId: 'a', summary: '急诊特级长跑', grade: 'special' })
    assert.equal(g.ok, true)
    assert.equal(g.ticket, 'A001')
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 'a'), 2000, 'A001 叫号')
    const jb = await svc.join({ sessionId: 'b', summary: '普通等待', afterSessionId: 'a' })
    assert.equal(jb.ticket, 'A002')

    // 运行中的急诊特级改诊：旧号 A001 作废 → 新号 A003；档位不变，仍排在普通号 A002 前面
    const r = await svc.reschedule({ sessionId: 'a', summary: '改诊后的任务' })
    assert.equal(r.ok, true)
    assert.equal(r.oldTicket, 'A001')
    assert.equal(r.ticket, 'A003')
    assert.equal(r.wasActive, true)
    assert.equal(r.priority, 'green')
    assert.equal(r.grade, 'special')
    assert.equal(r.level, '急诊·特级')
    assert.equal(r.position, 1)
    assert.equal(r.summary, '改诊后的任务')
    assert.ok(env.calls.some((c) => c.type === 'cancel' && c.sessionId === 'a'), '改诊运行中的号应取消当前回合')
    let snap = svc.snapshot()
    assert.ok(!snap.rows.some((x) => x.ticket === 'A001'), '旧号 A001 应作废')
    const moved = snap.rows.find((x) => x.sessionId === 'a')
    assert.equal(moved.ticket, 'A003')
    assert.equal(moved.rescheduledFrom, 'A001')
    assert.equal(moved.priority, 'green')
    assert.equal(moved.grade, 'special')
    assert.ok(snap.moves.some((x) => x.type === 'reschedule' && x.from === 'A001' && x.to === 'A003' && x.wasActive === true))

    await waitFor(() => env.calls.filter((c) => c.type === 'prompt' && c.sessionId === 'a').length === 2, 2500, 'A003 改诊后叫号')
    const promptA = env.calls.filter((c) => c.type === 'prompt' && c.sessionId === 'a').at(-1)
    assert.match(promptA.text, /A003/)

    // 等待中的普通号改诊：旧号 A002 作废 → 新号 A004，仍在同一档排最后
    const rb = await svc.reschedule({ sessionId: 'b', summary: '等待中改诊' })
    assert.equal(rb.ok, true)
    assert.equal(rb.oldTicket, 'A002')
    assert.equal(rb.ticket, 'A004')
    assert.equal(rb.wasActive, false)
    assert.equal(rb.priority, 'normal')
    assert.equal(rb.grade, 'ordinary')
    assert.equal(rb.position, 2)
    snap = svc.snapshot()
    assert.ok(!snap.rows.some((x) => x.ticket === 'A002'))
    const bRow = snap.rows.find((x) => x.sessionId === 'b')
    assert.equal(bRow.ticket, 'A004')
    assert.equal(bRow.rescheduledFrom, 'A002')
    assert.ok(snap.moves.some((x) => x.type === 'reschedule' && x.from === 'A002' && x.to === 'A004' && x.wasActive === false))
    assert.ok(!env.calls.some((c) => c.type === 'prompt' && c.sessionId === 'b'), 'A003 没跑完前不得叫 A004')

    env.finish('a')
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 'b'), 2500, 'A004 叫号')
    const promptB = env.calls.filter((c) => c.type === 'prompt' && c.sessionId === 'b').at(-1)
    assert.match(promptB.text, /A004/)
    env.finish('b')
    await waitFor(() => svc.snapshot().totals.total === 0, 2000, '队列清空')
    const byTicket = await svc.reschedule({ ticket: 'A099' })
    assert.equal(byTicket.ok, false)
    assert.equal(byTicket.code, 'not_found')
  } finally {
    svc.dispose()
  }
})

// ── 停诊/改诊的模型归一化与跨日重编号 ────────────────────────────────────
await check('模型：停诊名单与 rescheduledFrom 往返归一化、停诊位置/时长输出、跨日重编号包含停诊号', async () => {
  const s = model.createState()
  model.addTicket(s, { sessionId: 's1', summary: '甲', priority: 'green', grade: 'high' })
  model.addTicket(s, { sessionId: 's2', summary: '乙', priority: 'priority', grade: 'special' })
  model.addTicket(s, { sessionId: 's3', summary: '丙' })
  s.active = s.waiting.shift()
  s.active.status = 'running'
  const suspended = s.waiting.splice(0)
  s.clinic.closed = true
  s.clinic.closedAt = 123
  s.clinic.suspended = suspended.map((t) => ({ ...t, suspendedAt: 456, reopenedFrom: 'A000' }))
  const restored = model.normalizeState(JSON.parse(JSON.stringify(s)))
  assert.equal(restored.clinic.closed, true)
  assert.equal(restored.clinic.closedAt, 123)
  assert.equal(restored.clinic.suspended.length, 2)
  assert.equal(model.totalTickets(restored), 3)
  const snap = model.snapshot(restored, 1000)
  assert.equal(snap.clinicClosed, true)
  assert.equal(snap.totals.suspended, 2)
  assert.equal(snap.rows.find((r) => r.ticket === 'A001').state, 'running')
  const suspRows = snap.rows.filter((r) => r.state === 'suspended')
  assert.deepEqual(suspRows.map((r) => r.ticket), ['A002', 'A003'])
  assert.ok(suspRows.every((r) => r.suspendedMs === 544 && r.suspendedAt === 456 && r.reopenedFrom === 'A000'))
  assert.ok(suspRows.every((r) => r.priority === 'normal' || r.priority === 'priority'))

  // rescheduledFrom 持久化往返
  const raw = JSON.parse(JSON.stringify(restored))
  raw.clinic.closed = false
  raw.clinic.suspended = []
  raw.active = null
  raw.waiting = [{ ticket: 'A009', sessionId: 's4', summary: '改诊号', priority: 'priority', grade: 'high', enqueuedAt: 1, rescheduledFrom: 'A002' }]
  raw.seq = 9
  const rs = model.normalizeState(raw)
  const snap2 = model.snapshot(rs, 2000)
  const row = snap2.rows.find((r) => r.ticket === 'A009')
  assert.equal(row.rescheduledFrom, 'A002')
  assert.equal(row.priority, 'priority')
  assert.equal(row.grade, 'high')

  // 跨日重编号：顺序为 active → reserved → waiting → suspended（停诊号不丢号）
  const s4 = model.createState()
  s4.ticketDay = '2000-01-01'
  s4.active = { ticket: 'A007', sessionId: 'run', summary: '跑', priority: 'normal', grade: 'ordinary', enqueuedAt: 1, status: 'running' }
  s4.waiting = [{ ticket: 'A009', sessionId: 'wait', summary: '等', priority: 'normal', grade: 'ordinary', enqueuedAt: 2 }]
  s4.clinic.suspended = [{ ticket: 'A006', sessionId: 'susp', summary: '停', priority: 'priority', grade: 'high', enqueuedAt: 3, suspendedAt: 4 }]
  s4.seq = 9
  const reset = model.resetTicketsForNewDay(s4, Date.now() + 2 * 86400000)
  assert.ok(reset && reset.assigned === 3)
  assert.equal(s4.active.ticket, 'A001')
  assert.equal(s4.waiting[0].ticket, 'A002')
  assert.equal(s4.clinic.suspended[0].ticket, 'A003')
  assert.equal(s4.seq, 3)
  assert.equal(s4.clinic.suspended[0].priority, 'priority')
  assert.equal(s4.clinic.suspended[0].grade, 'high')
  assert.ok(s4.clinic.suspended[0].suspendedAt === 4)
  assert.equal(model.resetTicketsForNewDay(s4, Date.now() + 2 * 86400000), null)
})

// ── 坐诊位（doctorCount）：多号并排运行 ─────────────────────────────────
await check('坐诊位：默认 1、正整数校验（拒绝 0/负数/小数/布尔/空值）与配置实时落盘', async () => {
  assert.equal(paths.defaultConfig().doctorCount, 1)
  assert.equal(paths.normalizeDoctorCount(4), 4)
  assert.equal(paths.normalizeDoctorCount('3'), 3)
  for (const bad of [0, -1, 1.5, '', '  ', 'abc', null, undefined, true, false, NaN, Infinity, {}, [], [2]]) {
    assert.equal(paths.normalizeDoctorCount(bad, null), null, `非法坐诊位应拒绝：${String(bad)}`)
  }
  assert.equal(paths.mergeConfig({ doctorCount: 2 }, null).doctorCount, 2)
  assert.equal(paths.mergeConfig({ doctorCount: 0 }, null).doctorCount, 1, '非法旧值回落默认 1')
  const base3 = paths.mergeConfig({ doctorCount: 3 }, null)
  assert.equal(paths.mergeConfig(base3, { doctorCount: -2 }).doctorCount, 3, '非法补丁保留旧值，不静默变 1')
  freshStore()
  const env = makeEnv({ s1: {} })
  const { svc } = makeService(env)
  try {
    await svc.updateConfig({ doctorCount: 2 })
    assert.equal(svc.getConfig().doctorCount, 2)
    assert.equal(svc.snapshot().doctors.limit, 2)
    assert.equal(JSON.parse(fs.readFileSync(path.join(tmp, 'config.json'), 'utf8')).doctorCount, 2, 'doctorCount 应实时落盘')
  } finally {
    svc.dispose()
  }
})

await check('坐诊位模型：旧 active 迁移为一位、多 actives 归一化、快照按 doctorCount 输出', async () => {
  const legacy = model.normalizeState({
    seq: 1,
    active: { ticket: 'A001', sessionId: 'old', summary: '旧状态', priority: 'normal', grade: 'ordinary', status: 'running', startedAt: 100 },
    waiting: [],
  })
  assert.equal(model.activesOf(legacy).length, 1)
  assert.equal(legacy.actives[0].sessionId, 'old')
  const raw = {
    seq: 3,
    actives: [
      { ticket: 'A001', sessionId: 's1', summary: '一', priority: 'normal', grade: 'ordinary', status: 'running', startedAt: 100 },
      { ticket: 'A002', sessionId: 's2', summary: '二', priority: 'normal', grade: 'ordinary', status: 'preempted', startedAt: 110, preemptedBy: 'green' },
    ],
    waiting: [{ ticket: 'A003', sessionId: 's3', summary: '三', priority: 'normal', grade: 'ordinary', enqueuedAt: 120 }],
  }
  const restored = model.normalizeState(raw)
  assert.equal(restored.actives.length, 2)
  assert.equal(restored.actives[0].ticket, 'A001')
  assert.equal(restored.actives[1].status, 'preempted')
  assert.equal(restored.actives[1].preemptedBy, 'green')
  assert.equal(model.totalTickets(restored), 3)
  const snap = model.snapshot(restored, 1000, { doctorCount: 3 })
  assert.equal(snap.doctors.limit, 3)
  assert.equal(snap.doctors.running, 1)
  assert.deepEqual(snap.actives.map((a) => a.ticket), ['A001'])
  assert.equal(snap.active.ticket, 'A001')
  assert.equal(snap.rows.find((r) => r.ticket === 'A002').state, 'paused')
  assert.equal(snap.rows.find((r) => r.ticket === 'A003').state, 'waiting')
  assert.equal(snap.totals.active, 1)
  assert.equal(snap.totals.paused, 1)
})

await check('坐诊位：doctorCount=2 时两个号并排运行，满员不叫第三个，有空位自动补位', async () => {
  freshStore()
  const env = makeEnv({ s1: {}, s2: {}, s3: {} })
  const { svc } = makeService(env)
  try {
    await svc.updateConfig({ doctorCount: 2 })
    const r1 = await svc.join({ sessionId: 's1', summary: '并排甲' })
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's1'), 2000, 's1 叫号')
    const r2 = await svc.join({ sessionId: 's2', summary: '并排乙' })
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's2'), 2000, 's2 叫号')
    assert.equal(r1.ticket, 'A001')
    assert.equal(r2.ticket, 'A002')
    let snap = svc.snapshot()
    assert.deepEqual(snap.actives.map((a) => a.ticket), ['A001', 'A002'])
    assert.equal(snap.doctors.limit, 2)
    assert.equal(snap.doctors.running, 2)
    assert.equal(env.calls.some((c) => c.type === 'cancel'), false, '有空位时并排运行不应抢占取消')

    const r3 = await svc.join({ sessionId: 's3', summary: '并排丙' })
    assert.equal(r3.ticket, 'A003')
    await sleep(350)
    assert.ok(!env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's3'), '满员时第三个号不应被叫号')
    assert.equal(svc.snapshot().totals.active, 2)
    assert.equal(svc.snapshot().actives.some((a) => a.ticket === 'A003'), false)

    env.finish('s1')
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's3'), 3000, 'A003 补位叫号')
    snap = svc.snapshot()
    assert.deepEqual(snap.actives.map((a) => a.ticket), ['A002', 'A003'])
    assert.equal(env.calls.some((c) => c.type === 'cancel'), false, '补位也不应取消仍在运行的 s2')
    env.finish('s2')
    env.finish('s3')
    await waitFor(() => svc.snapshot().totals.total === 0, 3000, '三个号全部完成')
  } finally {
    svc.dispose()
  }
})

await check('坐诊位：调大立即补位并行，调小不取消在跑任务、空位不够时不再多叫', async () => {
  freshStore()
  const env = makeEnv({ s1: {}, s2: {}, s3: {} })
  const { svc } = makeService(env)
  try {
    assert.equal(svc.getConfig().doctorCount, 1)
    await svc.join({ sessionId: 's1', summary: '串行甲' })
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's1'), 2000, 's1 叫号')
    await svc.join({ sessionId: 's2', summary: '串行乙' })
    await sleep(300)
    assert.ok(!env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's2'), '默认 1 位时 s2 必须等待')

    await svc.updateConfig({ doctorCount: 2 })
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's2'), 3000, '调大后 s2 立即补位')
    assert.deepEqual(svc.snapshot().actives.map((a) => a.ticket), ['A001', 'A002'])

    await svc.join({ sessionId: 's3', summary: '串行丙' })
    await sleep(300)
    assert.ok(!env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's3'), '满员后 s3 等待')
    await svc.updateConfig({ doctorCount: 1 })
    await sleep(300)
    assert.equal(svc.snapshot().doctors.limit, 1)
    assert.deepEqual(svc.snapshot().actives.map((a) => a.ticket), ['A001', 'A002'], '调小坐诊位不得取消已在跑的任务')
    assert.equal(env.calls.some((c) => c.type === 'cancel'), false)

    env.finish('s1')
    await sleep(350)
    assert.equal(svc.snapshot().actives.some((a) => a.ticket === 'A003'), false, '还剩 1 个在跑已满 1 位，不叫 s3')
    env.finish('s2')
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's3'), 3000, '全部空闲后再叫 s3')
    env.finish('s3')
    await waitFor(() => svc.snapshot().totals.total === 0, 3000, '清空')
  } finally {
    svc.dispose()
  }
})

await check('坐诊位：有空位时绿通直接并行不抢占，不取消任何在跑任务', async () => {
  freshStore()
  const env = makeEnv({ s1: {}, s2: {} })
  const { svc } = makeService(env)
  try {
    await svc.updateConfig({ doctorCount: 2 })
    await svc.join({ sessionId: 's1', summary: '普通任务' })
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's1'), 2000, 's1 叫号')
    const g = await svc.green({ sessionId: 's2', summary: '急件' })
    assert.equal(g.ok, true)
    assert.equal(g.ticket, 'A002')
    assert.equal(g.preemptTicket, null)
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's2'), 2000, '急件叫号')
    assert.equal(env.calls.some((c) => c.type === 'cancel'), false)
    assert.deepEqual(svc.snapshot().actives.map((a) => a.ticket), ['A001', 'A002'])
    env.finish('s1')
    env.finish('s2')
    await waitFor(() => svc.snapshot().totals.total === 0, 3000, '清空')
  } finally {
    svc.dispose()
  }
})

await check('坐诊位：满员时绿通只抢占档位最低的一个运行号，被抢占号随后恢复', async () => {
  freshStore()
  const env = makeEnv({ s1: {}, s2: {}, s3: {} })
  const { svc } = makeService(env)
  try {
    await svc.updateConfig({ doctorCount: 2 })
    await svc.join({ sessionId: 's1', summary: '普通甲' })
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's1'), 2000, 's1 叫号')
    await svc.join({ sessionId: 's2', summary: '高级乙', grade: 'high' })
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's2'), 2000, 's2 叫号')
    const g = await svc.green({ sessionId: 's3', summary: '急诊丙' })
    assert.equal(g.ok, true)
    assert.equal(g.ticket, 'A003')
    assert.equal(g.preemptTicket, 'A001', '满员时只抢最低档 A001，不抢高级的 A002')
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's3'), 3000, '急诊丙叫号')
    assert.deepEqual(env.calls.filter((c) => c.type === 'cancel').map((c) => c.sessionId), ['s1'])
    let snap = svc.snapshot()
    assert.deepEqual(snap.actives.map((a) => a.ticket), ['A002', 'A003'])
    assert.equal(snap.doctors.running, 2)
    const pausedRow = snap.rows.find((r) => r.ticket === 'A001')
    assert.equal(pausedRow.state, 'paused')
    assert.equal(pausedRow.pausedReason, 'green')

    env.finish('s3')
    await waitFor(() => env.calls.filter((c) => c.type === 'prompt' && c.sessionId === 's1').length >= 2, 3000, 'A001 恢复运行')
    snap = svc.snapshot()
    assert.deepEqual(snap.actives.map((a) => a.ticket), ['A002', 'A001'])
    env.finish('s2')
    env.finish('s1')
    await waitFor(() => svc.snapshot().totals.total === 0, 3000, '清空')
  } finally {
    svc.dispose()
  }
})

await check('坐诊位：满员时高等级普通号抢占最低档运行号，同级不抢占', async () => {
  freshStore()
  const env = makeEnv({ s1: {}, s2: {}, s3: {}, s4: {} })
  const { svc } = makeService(env)
  try {
    await svc.updateConfig({ doctorCount: 2 })
    await svc.join({ sessionId: 's1', summary: '特级甲', grade: 'special' })
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's1'), 2000, 's1 叫号')
    await svc.join({ sessionId: 's2', summary: '普通乙', grade: 'ordinary' })
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's2'), 2000, 's2 叫号')
    const r3 = await svc.join({ sessionId: 's3', summary: '高级丙', grade: 'high' })
    assert.equal(r3.ticket, 'A003')
    assert.equal(r3.preemptTicket, 'A002', '只抢档位更低的普通乙，不碰特级甲')
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's3'), 3000, 's3 叫号')
    assert.deepEqual(env.calls.filter((c) => c.type === 'cancel').map((c) => c.sessionId), ['s2'])
    let snap = svc.snapshot()
    assert.deepEqual(snap.actives.map((a) => a.ticket), ['A001', 'A003'])
    assert.equal(snap.rows.find((r) => r.ticket === 'A002').state, 'paused')

    // 再来的普通号不抢占正在跑的特级/高级号，只排队
    const r4 = await svc.join({ sessionId: 's4', summary: '普通丁', grade: 'ordinary' })
    assert.equal(r4.ticket, 'A004')
    assert.equal(r4.preemptTicket, null)
    await sleep(300)
    assert.ok(!env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's4'))
    assert.deepEqual(env.calls.filter((c) => c.type === 'cancel').map((c) => c.sessionId), ['s2'])

    env.finish('s3')
    await waitFor(() => env.calls.filter((c) => c.type === 'prompt' && c.sessionId === 's2').length >= 2, 3000, 'A002 恢复')
    snap = svc.snapshot()
    assert.deepEqual(snap.actives.map((a) => a.ticket), ['A001', 'A002'])
    env.finish('s1')
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's4'), 3000, 's4 补位')
    env.finish('s2')
    env.finish('s4')
    await waitFor(() => svc.snapshot().totals.total === 0, 3000, '清空')
  } finally {
    svc.dispose()
  }
})

// ── 双线（门诊 A / 住院 B） ─────────────────────────────────────────────
await check('双线模型：A/B 独立编号、B 只按三档排序、往返归一化与快照', async () => {
  const s = model.createState()
  const a1 = model.addTicket(s, { sessionId: 'a1', summary: '门诊一' })
  const b1 = model.addTicket(s, { sessionId: 'b1', summary: '住院一', grade: 'special', line: 'inpatient', priority: 'green' })
  const a2 = model.addTicket(s, { sessionId: 'a2', summary: '门诊二', grade: 'high' })
  const b2 = model.addTicket(s, { sessionId: 'b2', summary: '住院二', grade: 'ordinary', line: 'inpatient' })
  const b3 = model.addTicket(s, { sessionId: 'b3', summary: '住院三', grade: 'high', line: 'inpatient' })
  assert.equal(a1.ticket, 'A001')
  assert.equal(a2.ticket, 'A002')
  assert.equal(b1.ticket, 'B001')
  assert.equal(b2.ticket, 'B002')
  assert.equal(b3.ticket, 'B003')
  assert.equal(s.waiting.find((x) => x.ticket === 'B001').priority, 'normal', '住院号不支持绿通类别')
  assert.equal(model.lineOf(s.waiting.find((x) => x.ticket === 'B003')), 'inpatient')
  assert.equal(model.levelLabel('normal', 'special', 'inpatient'), '住院·特级')
  const bWait = s.waiting.filter((x) => x.line === 'inpatient').map((x) => x.ticket)
  assert.deepEqual(bWait, ['B001', 'B003', 'B002'], '住院线：特级 > 高级 > 普通，同档按票号')
  const restored = model.normalizeState(JSON.parse(JSON.stringify(s)))
  assert.equal(restored.seq, 2)
  assert.equal(restored.inpatientSeq, 3)
  assert.equal(restored.waiting.filter((x) => x.line === 'outpatient').length, 2)
  assert.equal(restored.waiting.filter((x) => x.line === 'inpatient').length, 3)
  const legacy = model.normalizeState({ version: 1, seq: 2, waiting: [{ ticket: 'A001', sessionId: 'old' }] })
  assert.equal(legacy.waiting[0].line, 'outpatient', '旧状态无 line 自动归门诊')
  assert.equal(legacy.inpatientSeq, 0)
  const snap = model.snapshot(restored, Date.now(), { doctorCount: 1, inpatientDoctorCount: 2 })
  assert.equal(snap.doctors.limit, 1)
  assert.equal(snap.inpatient.doctors.limit, 2)
  assert.equal(snap.rows.filter((r) => r.line === 'inpatient').length, 3)
  assert.equal(snap.rows.find((r) => r.ticket === 'B001').level, '住院·特级')
})

await check('双线调度：默认 A001 与 B001 各自占一条线同时运行，互不抢坐诊位', async () => {
  freshStore()
  const env = makeEnv({ a1: {}, b1: {}, a2: {}, b2: {} })
  const { svc } = makeService(env)
  try {
    assert.equal(svc.getConfig().doctorCount, 1)
    assert.equal(svc.getConfig().inpatientDoctorCount, 1)
    const ra = await svc.join({ sessionId: 'a1', summary: '门诊任务' })
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 'a1'), 2000, 'A001 叫号')
    const rb = await svc.join({ sessionId: 'b1', summary: '住院任务', grade: 'high', line: 'inpatient' })
    assert.equal(rb.ticket, 'B001')
    assert.equal(rb.level, '住院·高级')
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 'b1'), 2000, 'B001 叫号')
    assert.equal(ra.ticket, 'A001')
    const promptB = env.calls.find((c) => c.type === 'prompt' && c.sessionId === 'b1')
    assert.match(promptB.text, /住院线（B 号）/)
    assert.match(promptB.text, /B001/)
    assert.equal(env.calls.some((c) => c.type === 'cancel'), false, '双线独立坐诊位，不抢占')
    let snap = svc.snapshot()
    assert.deepEqual(snap.actives.map((x) => x.ticket), ['A001'])
    assert.deepEqual(snap.inpatient.actives.map((x) => x.ticket), ['B001'])
    assert.equal(snap.totals.active, 2)
    await svc.join({ sessionId: 'a2', summary: '门诊排队' })
    await svc.join({ sessionId: 'b2', summary: '住院排队', line: 'inpatient' })
    await sleep(300)
    assert.equal(env.calls.some((c) => c.type === 'prompt' && c.sessionId === 'a2'), false)
    assert.equal(env.calls.some((c) => c.type === 'prompt' && c.sessionId === 'b2'), false)
    assert.match(svc.renderStatus(), /门诊（doctorCount=1）当前运行 1\/1 ｜ 住院（inpatientDoctorCount=1）当前运行 1\/1/)
    env.finish('b1')
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 'b2'), 3000, 'b2 住院补位')
    assert.equal(env.calls.some((c) => c.type === 'prompt' && c.sessionId === 'a2'), false, 'B 线收尾不应放出 A 线满员外的号')
    env.finish('a1')
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 'a2'), 3000, 'a2 门诊补位')
    env.finish('a2'); env.finish('b2')
    await waitFor(() => svc.snapshot().totals.total === 0, 3000, '双线清空')
  } finally {
    svc.dispose()
  }
})

await check('双线：住院线满员时高等级抢占低等级（只抢 B 线，同为 B 普通不抢）', async () => {
  freshStore()
  const env = makeEnv({ b1: {}, b2: {}, b3: {}, a1: {} })
  const { svc } = makeService(env)
  try {
    await svc.join({ sessionId: 'b1', summary: '住院普通', grade: 'ordinary', line: 'inpatient' })
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 'b1'), 2000, 'B001 叫号')
    const low = await svc.join({ sessionId: 'b2', summary: '住院另一个普通', grade: 'ordinary', line: 'inpatient' })
    assert.equal(low.ticket, 'B002')
    assert.equal(low.preemptTicket, null, '同为普通不抢占')
    const high = await svc.join({ sessionId: 'b3', summary: '住院高级', grade: 'high', line: 'inpatient' })
    assert.equal(high.ticket, 'B003')
    assert.equal(high.preemptTicket, 'B001', '住院满员时高级只抢普通 B001')
    assert.deepEqual(env.calls.filter((c) => c.type === 'cancel').map((c) => c.sessionId), ['b1'])
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 'b3'), 3000, 'B003 叫号')
    const ra = await svc.join({ sessionId: 'a1', summary: '门诊并行' })
    assert.equal(ra.ticket, 'A001')
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 'a1'), 2000, 'A001 与 B003 并行')
    assert.deepEqual(svc.snapshot().inpatient.actives.map((x) => x.ticket), ['B003'])
    assert.deepEqual(svc.snapshot().actives.map((x) => x.ticket), ['A001'])
    env.finish('b3')
    await waitFor(() => env.calls.filter((c) => c.type === 'prompt' && c.sessionId === 'b1').length >= 2, 3000, 'B001 恢复')
    assert.deepEqual(svc.snapshot().inpatient.actives.map((x) => x.ticket), ['B001'])
    env.finish('b1')
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 'b2'), 3000, 'B002 补位')
    env.finish('b2'); env.finish('a1')
    await waitFor(() => svc.snapshot().totals.total === 0, 3000, '双线清空')
  } finally {
    svc.dispose()
  }
})

await check('转线：A→B 补默认普通后重新叫号；B→A 补默认挂号普通并重取 A 号；拒绝同线与非法目标', async () => {
  freshStore()
  const env = makeEnv({ a1: {}, a2: {}, b1: {}, b2: {} })
  const { svc } = makeService(env)
  try {
    await svc.join({ sessionId: 'a1', summary: '门诊运行' })
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 'a1'), 2000, 'A001 叫号')
    await svc.join({ sessionId: 'a2', summary: '待转住院' })
    const t1 = await svc.transfer({ sessionId: 'a2', targetLine: 'inpatient' })
    assert.equal(t1.ok, true)
    assert.equal(t1.oldTicket, 'A002')
    assert.equal(t1.ticket, 'B001')
    assert.equal(t1.level, '住院·普通')
    assert.equal(t1.wasActive, false)
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 'a2' && /B001/.test(c.text)), 3000, 'A002 转 B001 叫号')
    assert.deepEqual(svc.snapshot().inpatient.actives.map((x) => x.ticket), ['B001'])
    assert.deepEqual(svc.snapshot().actives.map((x) => x.ticket), ['A001'], '门诊 A001 不受转线影响')
    const same = await svc.transfer({ sessionId: 'a2', targetLine: 'inpatient' })
    assert.equal(same.ok, false)
    assert.equal(same.code, 'same_line')
    const t2 = await svc.transfer({ sessionId: 'a2', targetLine: 'outpatient' })
    assert.equal(t2.ok, true)
    assert.equal(t2.oldTicket, 'B001')
    assert.notEqual(t2.ticket, 'A002')
    assert.equal(t2.level, '挂号·普通')
    assert.equal(t2.wasActive, true)
    let snap = svc.snapshot()
    assert.equal(snap.inpatient.actives.length, 0)
    assert.equal(snap.rows.some((r) => r.ticket === 'A002' || r.ticket === 'B001'), false, '旧号线已作废')
    env.finish('a1')
    await waitFor(() => env.calls.filter((c) => c.type === 'prompt' && c.sessionId === 'a2').length >= 2, 3000, 'B001 转回新 A 号等待前号结束后叫号')
    env.finish('a2')
    await waitFor(() => svc.snapshot().totals.total === 0, 3000, '清空')
    const t3 = await svc.transfer({ sessionId: 'ghost', targetLine: 'inpatient' })
    assert.equal(t3.ok, false)
    assert.equal(t3.code, 'not_found')
  } finally {
    svc.dispose()
  }
})

await check('转线：运行中的号转到住院并指定高级，原回合撤销且新 B 号按住院线抢占规则', async () => {
  freshStore()
  const env = makeEnv({ a1: {}, b1: {} })
  const { svc } = makeService(env)
  try {
    await svc.join({ sessionId: 'b1', summary: '住院普通在跑', grade: 'ordinary', line: 'inpatient' })
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 'b1'), 2000, 'B001 叫号')
    await svc.join({ sessionId: 'a1', summary: '门诊待转' })
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 'a1'), 2000, 'A001 叫号')
    const t = await svc.transfer({ sessionId: 'a1', targetLine: 'inpatient', grade: 'high' })
    assert.equal(t.ok, true)
    assert.equal(t.oldTicket, 'A001')
    assert.equal(t.ticket, 'B002')
    assert.equal(t.level, '住院·高级')
    assert.equal(t.wasActive, true)
    assert.ok(env.calls.some((c) => c.type === 'cancel' && c.sessionId === 'a1'), '运行中转账先撤销原回合')
    assert.ok(t.preemptTicket === 'B001', '转住院高级后按 B 线规则抢占普通 B001')
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 'a1' && /B002/.test(c.text)), 3000, 'A001 转 B002 叫号')
    const snap = svc.snapshot()
    assert.deepEqual(snap.inpatient.actives.map((x) => x.ticket), ['B002'])
    assert.equal(snap.actives.length, 0, '门诊线已无运行号')
    const paused = snap.rows.find((x) => x.ticket === 'B001')
    assert.equal(paused.state, 'paused')
    env.finish('a1')
    await waitFor(() => env.calls.filter((c) => c.type === 'prompt' && c.sessionId === 'b1').length >= 2, 3000, 'B001 恢复')
    env.finish('b1')
    await waitFor(() => svc.snapshot().totals.total === 0, 3000, '清空')
  } finally {
    svc.dispose()
  }
})

await check('出院：住院号标记 discharged 并释放住院坐诊位；等待 B 号直接出院；门诊号拒绝且不受影响', async () => {
  freshStore()
  const env = makeEnv({ b1: {}, b2: {}, a1: {} })
  const { svc } = makeService(env)
  try {
    await svc.join({ sessionId: 'b1', summary: '住院甲', line: 'inpatient' })
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 'b1'), 2000, 'B001 叫号')
    const rb2 = await svc.join({ sessionId: 'b2', summary: '住院乙', grade: 'ordinary', line: 'inpatient' })
    assert.equal(rb2.ticket, 'B002')
    const ra = await svc.join({ sessionId: 'a1', summary: '门诊甲' })
    assert.equal(ra.ticket, 'A001')
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 'a1'), 2000, 'A001 叫号')
    const bad = await svc.discharge({ sessionId: 'a1' })
    assert.equal(bad.ok, false)
    assert.equal(bad.code, 'not_inpatient')
    assert.ok(svc.snapshot().actives.some((x) => x.ticket === 'A001'), '误调出院不影响门诊运行号')
    const d1 = await svc.discharge({ sessionId: 'b1' })
    assert.equal(d1.ok, true)
    assert.equal(d1.ticket, 'B001')
    assert.equal(d1.wasActive, true)
    assert.equal(d1.outcome, 'discharged')
    assert.ok(env.calls.some((c) => c.type === 'cancel' && c.sessionId === 'b1'), '运行中出院收尾当前回合')
    const hist = svc.getState().history.find((h) => h.ticket === 'B001')
    assert.equal(hist.outcome, 'discharged')
    assert.equal(hist.line, 'inpatient')
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 'b2'), 3000, 'B002 补位')
    const d2 = await svc.discharge({ sessionId: 'b2' })
    assert.equal(d2.ok, true)
    assert.equal(d2.wasActive, true)
    await waitFor(() => svc.snapshot().inpatient.totals.total === 0, 3000, '住院线清空')
    assert.deepEqual(svc.snapshot().actives.map((x) => x.ticket), ['A001'], '门诊 A001 仍在运行')
    env.finish('a1')
    await waitFor(() => svc.snapshot().totals.total === 0, 3000, '清空')
    const none = await svc.discharge({ sessionId: 'b1' })
    assert.equal(none.ok, false)
    assert.equal(none.code, 'not_found')
  } finally {
    svc.dispose()
  }
})

await check('双线停诊与恢复：两条线等待号一起入停诊名单，恢复后各自保留线路/档位、从各自号码续发', async () => {
  freshStore()
  const env = makeEnv({ a1: {}, a2: {}, b1: {}, b2: {} })
  const { svc } = makeService(env)
  try {
    await svc.join({ sessionId: 'a1', summary: '门诊运行', grade: 'special' })
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 'a1'), 2000, 'A001 叫号')
    await svc.join({ sessionId: 'b1', summary: '住院运行', grade: 'high', line: 'inpatient' })
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 'b1'), 2000, 'B001 叫号')
    await svc.join({ sessionId: 'a2', summary: '门诊等待', grade: 'special' })
    await svc.join({ sessionId: 'b2', summary: '住院等待', grade: 'high', line: 'inpatient' })
    const stopped = await svc.stop()
    assert.equal(stopped.ok, true)
    assert.equal(stopped.suspendedCount, 2)
    assert.deepEqual(stopped.moved.map((x) => x.ticket).sort(), ['A002', 'B002'])
    assert.equal(svc.snapshot().rows.find((r) => r.ticket === 'A001').state, 'running')
    assert.equal(svc.snapshot().rows.find((r) => r.ticket === 'B001').state, 'running')
    const rejected = await svc.join({ sessionId: 'x', summary: '停诊期住院', line: 'inpatient' })
    assert.equal(rejected.ok, false)
    assert.equal(rejected.code, 'clinic_closed')
    const resumed = await svc.resume()
    assert.equal(resumed.ok, true)
    assert.equal(resumed.resumed, 2)
    const reopened = resumed.assignments.map((x) => `${x.from}->${x.to}:${x.line}:${x.grade}`).sort()
    assert.deepEqual(reopened, ['A002->A003:outpatient:special', 'B002->B003:inpatient:high'])
    const s = svc.snapshot()
    assert.equal(s.rows.find((r) => r.sessionId === 'a2').line, 'outpatient')
    assert.equal(s.rows.find((r) => r.sessionId === 'b2').line, 'inpatient')
    assert.equal(s.rows.find((r) => r.sessionId === 'a2').level, '挂号·特级')
    assert.equal(s.rows.find((r) => r.sessionId === 'b2').level, '住院·高级')
    env.finish('a1'); env.finish('b1')
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 'b2'), 3000, 'B003 叫号')
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 'a2'), 3000, 'A003 叫号')
    env.finish('a2'); env.finish('b2')
    await waitFor(() => svc.snapshot().totals.total === 0, 3000, '清空')
  } finally {
    svc.dispose()
  }
})

// ── 与 dsh-overflow-resume 协同：去重桥 + 非排号会话委托 ─────────────────
await check('超窗续跑协同：排号会话留给排号处理，非排号会话委托；bridge 随服务注册/卸载', async () => {
  freshStore()
  const env = makeEnv({ q: {}, loose: {} })
  const delegated = []
  const hookKey = Symbol.for('duma520.dshOverflowResume')
  const bridgeKey = Symbol.for('duma520.dshQueue')
  globalThis[hookKey] = {
    handleOverflow: (sid, reason, opts) => {
      delegated.push({ sid, reason, opts })
      return true
    },
  }
  const { svc } = makeService(env)
  try {
    const bridge = globalThis[bridgeKey]
    assert.ok(bridge && bridge.plugin === '@duma520/dsh-queue', '排号 bridge 应已注册')
    assert.equal(bridge.ownsSession('loose'), false)
    await svc.join({ sessionId: 'q', summary: '排号中的任务' })
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 'q'), 2000, 'q 叫号')
    assert.equal(bridge.ownsSession('q'), true, '排号中的会话应被识别为 ownsSession')

    const reason = {
      kind: 'error',
      error: { code: 'PI_AI_ERROR', message: '422 {"code":"bili_gate_oversize_refusal_fallback","message":"... exceeds the model context window (1,000,000)"}' },
    }
    // 排号中的会话：即使 hook 可用，也不委托（留给排号自己的新会话逻辑）
    svc._internals.autoRecoverOnTurnEnd('q', reason)
    assert.equal(delegated.length, 0, '排号会话不应被委托给 overflow-resume')
    const attemptsAfterQ = Array.from(svc._internals.autoAttempts.values()).reduce((sum, item) => sum + (item?.count ?? 0), 0)

    // 非排号会话：委托给 hook，且不再走排号自己的续跑计数
    svc._internals.autoRecoverOnTurnEnd('loose', reason)
    assert.equal(delegated.length, 1, '非排号会话应委托')
    assert.equal(delegated[0].sid, 'loose')
    assert.equal(delegated[0].reason, reason)
    assert.deepEqual(delegated[0].opts, { topLevel: true, fromQueue: true })
    const attemptsAfterLoose = Array.from(svc._internals.autoAttempts.values()).reduce((sum, item) => sum + (item?.count ?? 0), 0)
    assert.equal(attemptsAfterLoose, attemptsAfterQ, '委托成功后不应占用排号的续跑次数')

    // hook 明确不接管时回退到排号原逻辑（登记一次续跑尝试）
    globalThis[hookKey] = { handleOverflow: () => false }
    svc._internals.autoRecoverOnTurnEnd('loose2', reason)
    assert.equal(Array.from(svc._internals.autoAttempts.values())[0]?.count, 1, 'hook 不接管时应回退登记')
  } finally {
    if (globalThis[hookKey] && globalThis[hookKey].plugin !== '@duma520/dsh-queue') {
      try { delete globalThis[hookKey] } catch { /* ignore */ }
    }
    svc.dispose()
    assert.equal(globalThis[bridgeKey], undefined, 'dispose 后 bridge 应被清理')
  }
})

await check('超窗续跑协同：非排号会话的 429/RATE_LIMIT 也委托 handleRecovery，排号不再抢着挂队尾', async () => {
  freshStore()
  const env = makeEnv({ q: {}, loose3: {}, loose4: {} })
  const calls = []
  const hookKey = Symbol.for('duma520.dshOverflowResume')
  let take = true
  globalThis[hookKey] = {
    handleRecovery: (sid, reason, opts) => {
      calls.push({ sid, reason, opts })
      return take
    },
    handleOverflow: () => { throw new Error('新版钩子应走 handleRecovery，不应回退 handleOverflow') },
    cooldownWaitMs: () => 60,
  }
  const { svc } = makeService(env)
  const rateReason = {
    kind: 'error',
    error: { code: 'RATE_LIMIT', status: 429, providerRetryAfterMs: 259000, message: '429: {"type":"soft_rate","code":"soft_rate"}' },
  }
  try {
    // 排号中的（正在运行）会话：仍由排号自己按排队顺序恢复，不委托。
    await svc.join({ sessionId: 'q', summary: '排号中的任务' })
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 'q'), 2000, 'q 叫号')
    assert.equal(svc.getState().active?.sessionId, 'q')
    env.startTurn('q')
    env.finish('q', rateReason)
    assert.equal(calls.length, 0, '排号中的会话不应被委托给 overflow-resume')
    await waitFor(() => svc.getState().active?.sessionId === 'q' && svc.getState().active?.ticket === 'A002', 3000, '排号中的 q 按排号逻辑重新挂号')
    assert.ok(svc.getState().history.some((h) => h.ticket === 'A001' && h.outcome === 'error'), 'A001 应记 error')
    const attemptsBeforeLoose = Array.from(svc._internals.autoAttempts.values()).reduce((sum, item) => sum + (item?.count ?? 0), 0)

    // 非排号会话遇到 429：交给 overflow-resume 原地续跑，排号不再生成等待票、不占续跑次数。
    svc._internals.autoRecoverOnTurnEnd('loose3', rateReason)
    assert.equal(calls.length, 1, '非排号会话的 429 应委托给 handleRecovery')
    assert.equal(calls[0].sid, 'loose3')
    assert.equal(calls[0].reason, rateReason)
    assert.deepEqual(calls[0].opts, { topLevel: true, fromQueue: true })
    assert.equal(svc.getState().waiting.some((t) => t.sessionId === 'loose3'), false, '委托成功后不得再挂等待票')
    assert.notEqual(svc.getState().active?.sessionId, 'loose3', '委托成功后排号不得接管为运行号')
    const attemptsAfterLoose = Array.from(svc._internals.autoAttempts.values()).reduce((sum, item) => sum + (item?.count ?? 0), 0)
    assert.equal(attemptsAfterLoose, attemptsBeforeLoose, '委托成功不占排号的续跑次数')
    await sleep(150)
    assert.equal(svc.getState().waiting.some((t) => t.sessionId === 'loose3'), false, '排号不应再为已委托会话安排 auto-enroll')
    assert.notEqual(svc.getState().active?.sessionId, 'loose3')

    // 钩子明确不接管（返回 false）：回退排号原逻辑，冷却到点后自动挂回队尾。
    take = false
    svc._internals.autoRecoverOnTurnEnd('loose4', rateReason)
    assert.equal(calls.length, 2)
    await waitFor(() => svc.getState().waiting.some((t) => t.sessionId === 'loose4'), 3000, 'hook 不接管时排号回退挂队')
  } finally {
    if (globalThis[hookKey] && globalThis[hookKey].plugin !== '@duma520/dsh-queue') {
      try { delete globalThis[hookKey] } catch { /* ignore */ }
    }
    svc.dispose()
  }
})

// ── 改号（只重排等待号码与队列顺序）──────────────────────────────────────
function seedRenumberQueue(mutator = null) {
  freshStore()
  const waiting = []
  for (let n = 2; n <= 10; n += 1) {
    waiting.push({
      ticket: model.ticketLabel(n), sessionId: `s${n}`, summary: `任务${n}`, priority: 'normal', grade: 'ordinary',
      enqueuedAt: 1000 + n, afterSessionId: null, gate: false, freezeArmed: true,
    })
  }
  const state = {
    version: 1, seq: 10, ticketDay: model.dayKey(Date.now()),
    active: { ticket: 'A001', sessionId: 'runner', summary: '正在运行', priority: 'normal', grade: 'ordinary', status: 'running', startedAt: 500 },
    waiting, reserved: [], history: [],
  }
  if (mutator) mutator(state)
  paths.saveState(state)
  const sessions = { runner: { running: true } }
  for (let n = 2; n <= 10; n += 1) sessions[`s${n}`] = {}
  const env = makeEnv(sessions)
  const made = makeService(env)
  return { env, ...made }
}

await check('改号：A010→A002 后原 A002..A009 依次顺延为 A003..A010，任务与运行号不变', async () => {
  const { env, svc } = seedRenumberQueue()
  try {
    assert.deepEqual(svc.getState().waiting.map((t) => `${t.ticket}:${t.sessionId}`), [
      'A002:s2', 'A003:s3', 'A004:s4', 'A005:s5', 'A006:s6', 'A007:s7', 'A008:s8', 'A009:s9', 'A010:s10',
    ])
    const r = await svc.renumber({ ticket: 'a010', to: '2' })
    assert.equal(r.ok, true, JSON.stringify(r))
    assert.equal(r.ticket, 'A002')
    assert.equal(r.oldTicket, 'A010')
    assert.equal(r.line, 'outpatient')
    assert.equal(r.lineName, '门诊')
    assert.equal(r.level, '挂号·普通')
    assert.equal(r.position, 2)
    assert.equal(r.ahead, 1)
    assert.equal(r.total, 10)
    assert.equal(r.lineTotal, 10)
    assert.equal(r.summary, '任务10')
    assert.deepEqual(r.changes.map((c) => `${c.from}>${c.to}`), [
      'A010>A002', 'A002>A003', 'A003>A004', 'A004>A005', 'A005>A006', 'A006>A007', 'A007>A008', 'A008>A009', 'A009>A010',
    ])
    const map = Object.fromEntries(svc.getState().waiting.map((t) => [t.sessionId, t.ticket]))
    assert.deepEqual(map, {
      s10: 'A002', s2: 'A003', s3: 'A004', s4: 'A005', s5: 'A006', s6: 'A007', s7: 'A008', s8: 'A009', s9: 'A010',
    })
    assert.deepEqual(svc.getState().waiting.map((t) => t.ticket), [
      'A002', 'A003', 'A004', 'A005', 'A006', 'A007', 'A008', 'A009', 'A010',
    ])
    assert.equal(svc.getState().waiting[0].summary, '任务10', '任务内容随会话整体移动，不串号')
    assert.equal(svc.getState().waiting[0].priority, 'normal')
    assert.equal(svc.getState().waiting[0].grade, 'ordinary')
    assert.equal(svc.getState().active.ticket, 'A001', '运行中的号不被重排')
    assert.equal(svc.getState().active.sessionId, 'runner')
    assert.equal(svc.getState().seq, 10, '改号不改变已发号上限')
    assert.equal(env.calls.some((c) => c.type === 'cancel' || c.type === 'prompt'), false, '改号不取消、不叫号')
    const snap = svc.snapshot()
    assert.equal(snap.moves.filter((m) => m.type === 'renumber').length, 9)
    assert.ok(snap.moves.some((m) => m.type === 'renumber' && m.from === 'A010' && m.to === 'A002' && m.sessionId === 's10'))
    const raw = JSON.parse(fs.readFileSync(path.join(tmp, 'state.json'), 'utf8'))
    assert.equal(raw.moves.filter((m) => m.type === 'renumber').length, 9, 'renumber 变更要连同类型一起落盘')
    assert.ok(model.normalizeState(raw).moves.every((m) => m.type === 'renumber'), '模型归一化不得把 renumber 改写成 reschedule')
  } finally {
    svc.dispose()
  }
})

await check('改号：向后调 A002→A005 时原 A003..A005 前移补位为 A002..A004', async () => {
  const { env, svc } = seedRenumberQueue()
  try {
    const r = await svc.renumber({ ticket: 'A002', to: 'A005' })
    assert.equal(r.ok, true, JSON.stringify(r))
    assert.equal(r.ticket, 'A005')
    assert.equal(r.position, 5)
    assert.equal(r.ahead, 4)
    assert.deepEqual(r.changes.map((c) => `${c.from}>${c.to}`), ['A002>A005', 'A003>A002', 'A004>A003', 'A005>A004'])
    const map = Object.fromEntries(svc.getState().waiting.map((t) => [t.sessionId, t.ticket]))
    assert.deepEqual(map, {
      s3: 'A002', s4: 'A003', s5: 'A004', s2: 'A005', s6: 'A006', s7: 'A007', s8: 'A008', s9: 'A009', s10: 'A010',
    })
    assert.equal(svc.getState().waiting.find((t) => t.sessionId === 's2').summary, '任务2')
    assert.equal(svc.getState().seq, 10)
    assert.equal(env.calls.some((c) => c.type === 'cancel' || c.type === 'prompt'), false)
  } finally {
    svc.dispose()
  }
})

await check('改号：拒绝同号/运行目标/空目标/不存在目标/跨线/跨档，失败时队列完全不变', async () => {
  const { svc } = seedRenumberQueue((state) => {
    state.waiting.find((t) => t.sessionId === 's7').grade = 'high'
  })
  try {
    const before = JSON.stringify(svc.getState().waiting.map((t) => [t.ticket, t.sessionId, t.grade, t.priority]))
    const cases = [
      [{ ticket: 'A005', to: 'A005' }, 'same'],
      [{ ticket: 'A005', to: 'A001' }, 'target_running'],
      [{ ticket: 'A005', to: 'A099' }, 'target_not_found'],
      [{ ticket: 'A005', to: 'B002' }, 'cross_line'],
      [{ ticket: 'A005', to: 'A007' }, 'rank_mismatch'],
      [{ ticket: 'A005', to: '' }, 'invalid'],
      [{ ticket: '', to: 'A002' }, 'invalid'],
      [{ ticket: 'A099', to: 'A002' }, 'not_found'],
    ]
    for (const [args, code] of cases) {
      const r = await svc.renumber(args)
      assert.equal(r.ok, false, `${JSON.stringify(args)} 不应成功`)
      assert.equal(r.code, code, `${JSON.stringify(args)} 应返回 ${code}，实际 ${r.code}：${r.message}`)
      assert.ok(typeof r.message === 'string' && r.message.length > 0)
      assert.equal('error' in r, false)
    }
    assert.equal(JSON.stringify(svc.getState().waiting.map((t) => [t.ticket, t.sessionId, t.grade, t.priority])), before, '失败不得改号或改顺序')
    assert.equal(svc.getState().seq, 10)
    assert.ok(!svc.getState().moves.some((m) => m.type === 'renumber'), '失败不得记入 renumber 流水')
  } finally {
    svc.dispose()
  }
})

await check('改号：运行中的源号可改号，不打断当前回合、不改旧号留下空档；turn/end 后暂停并按新号排队', async () => {
  const { env, svc } = seedRenumberQueue()
  try {
    const r = await svc.renumber({ ticket: 'A001', to: 'A002' })
    assert.equal(r.ok, true, JSON.stringify(r))
    assert.equal(r.ticket, 'A002')
    assert.equal(r.oldTicket, 'A001')
    assert.equal(r.wasActive, true)
    assert.equal(r.requeueAfterTurn, true)
    assert.equal(r.position, 0)
    assert.equal(env.calls.some((c) => c.type === 'cancel' || c.type === 'prompt'), false, '运行中的源号改号不得取消或重新叫号')
    const active = svc.getState().active
    assert.equal(active.ticket, 'A002')
    assert.equal(active.sessionId, 'runner')
    const waiting = svc.getState().waiting
    assert.equal(waiting.find((t) => t.sessionId === 's2').ticket, 'A001', '原 A002 的等待号前移补上源号留下的空档')
    assert.equal(waiting.find((t) => t.sessionId === 'runner'), undefined, '当前回合未结束前仍在运行')

    env.finish('runner')
    const afterWaiting = svc.getState().waiting
    const requeued = afterWaiting.find((t) => t.sessionId === 'runner')
    assert.ok(requeued, 'turn/end 后运行中的源号应进入等待队列')
    assert.equal(requeued.ticket, 'A002', '按改后的新号重新排队')
    assert.equal(requeued.freezeArmed, true)
    assert.equal(requeued.renumberedFrom, 'A001')
    assert.equal(requeued.summary, '正在运行')
    assert.equal(svc.getState().active?.sessionId === 'runner', false, '已离开发号运行位，等待重新叫号')
    assert.equal(svc.getState().history.some((h) => h.sessionId === 'runner'), false, '不写入 completed 历史')
  } finally {
    svc.dispose()
  }
})

await check('改号：暂挂号保持原号并作为固定占位，顺延跳过它；暂挂号不能作为源或目标', async () => {
  const { svc } = seedRenumberQueue((state) => {
    const t = state.waiting.find((x) => x.sessionId === 's4')
    t.paused = true
    t.pausedAt = 999
    t.pausedReason = 'green'
  })
  try {
    const asSource = await svc.renumber({ ticket: 'A004', to: 'A002' })
    assert.equal(asSource.ok, false)
    assert.equal(asSource.code, 'source_paused')
    const asTarget = await svc.renumber({ ticket: 'A002', to: 'A004' })
    assert.equal(asTarget.ok, false)
    assert.equal(asTarget.code, 'target_paused')

    const r = await svc.renumber({ ticket: 'A010', to: 'A002' })
    assert.equal(r.ok, true, JSON.stringify(r))
    assert.equal(r.ticket, 'A002')
    assert.equal(r.position, 3, '暂挂号 A004 仍排在等待队首，占一个前序位置')
    assert.equal(r.ahead, 2)
    assert.deepEqual(r.changes.map((c) => `${c.from}>${c.to}`), [
      'A010>A002', 'A002>A003', 'A003>A005', 'A005>A006', 'A006>A007', 'A007>A008', 'A008>A009', 'A009>A010',
    ])
    const map = Object.fromEntries(svc.getState().waiting.map((t) => [t.sessionId, t.ticket]))
    assert.deepEqual(map, {
      s10: 'A002', s2: 'A003', s4: 'A004', s3: 'A005', s5: 'A006', s6: 'A007', s7: 'A008', s8: 'A009', s9: 'A010',
    })
    assert.equal(svc.getState().waiting.find((t) => t.sessionId === 's4').paused, true, '暂挂状态不丢')
    assert.equal(svc.getState().waiting.find((t) => t.sessionId === 's4').pausedReason, 'green')
    assert.equal(svc.getState().waiting[0].sessionId, 's4', '暂挂号仍按规则排在等待队首')
    assert.equal(svc.getState().waiting[0].ticket, 'A004', '暂挂号号码不动')
  } finally {
    svc.dispose()
  }
})

await check('改号：停诊期间不受理（clinic_closed）', async () => {
  const { svc } = seedRenumberQueue()
  try {
    const stopped = await svc.stop()
    assert.equal(stopped.ok, true)
    const r = await svc.renumber({ ticket: 'A010', to: 'A002' })
    assert.equal(r.ok, false)
    assert.equal(r.code, 'clinic_closed')
    assert.ok(r.message.includes('改号'))
    assert.ok(!svc.getState().moves.some((m) => m.type === 'renumber'))
  } finally {
    svc.dispose()
  }
})

await check('Web API：快捷操作路由已注册（停诊/恢复出诊/改诊/出院/重新挂号）并正确处理错误请求', async () => {
  freshStore()
  const env = makeEnv({})
  const tools = []
  let route = null
  const disposers = []
  env.ctx.effect = (fn) => {
    try {
      const dispose = fn()
      if (typeof dispose === 'function') disposers.push(dispose)
      return typeof dispose === 'function' ? dispose : () => {}
    } catch {
      return () => {}
    }
  }
  env.ctx.tools = { register: (tool) => { tools.push(tool); return () => {} } }
  env.ctx.webServer = { register: (r) => { route = r; return () => {} } }
  const indexMod = await load('lib/index.js')
  indexMod.apply(env.ctx, {})
  const API = indexMod.API_PREFIX
  assert.ok(route && route.kind === 'prefix' && route.path === API, 'webServer prefix 路由应已注册')
  const call = async (method, sub, body, raw = false) => {
    let status = 0
    let text = ''
    const req = {
      method,
      url: API + sub,
      async *[Symbol.asyncIterator]() {
        if (body !== undefined) yield Buffer.from(raw ? body : JSON.stringify(body))
      },
    }
    const res = {
      writeHead(code) { status = code },
      end(chunk) { text = String(chunk ?? '') },
    }
    await route.handler(req, res)
    let json = null
    try { json = JSON.parse(text) } catch { /* 保留 text 供断言 */ }
    return { status, text, json }
  }
  try {
    const state = await call('GET', '/state')
    assert.equal(state.status, 200)
    assert.equal(state.json.ok, true)
    assert.equal(state.json.config.enabled, true)

    const unknown = await call('POST', '/no-such-action', {})
    assert.equal(unknown.status, 404)
    assert.equal(unknown.json.ok, false)

    const stopped = await call('POST', '/stop')
    assert.equal(stopped.status, 200)
    assert.equal(stopped.json.ok, true)
    assert.equal(stopped.json.closed, true)
    const stoppedAgain = await call('POST', '/stop')
    assert.equal(stoppedAgain.status, 200)
    assert.equal(stoppedAgain.json.code, 'already_closed')
    assert.ok(String(stoppedAgain.json.error).includes('停诊'))

    const resumed = await call('POST', '/resume')
    assert.equal(resumed.status, 200)
    assert.equal(resumed.json.ok, true)
    const resumedAgain = await call('POST', '/resume')
    assert.equal(resumedAgain.json.code, 'not_closed')

    const badJson = await call('POST', '/reschedule', '{bad', true)
    assert.equal(badJson.status, 400)
    assert.equal(badJson.json.ok, false)
    const badBody = await call('POST', '/discharge', [])
    assert.equal(badBody.status, 400)
    assert.equal(badBody.json.ok, false)

    const noTarget = await call('POST', '/reschedule', { ticket: 'A999' })
    assert.equal(noTarget.status, 200)
    assert.equal(noTarget.json.ok, false)
    assert.equal(noTarget.json.code, 'not_found')
    assert.ok(String(noTarget.json.error).length > 0)

    const noSession = await call('POST', '/reenroll', {})
    assert.equal(noSession.status, 200)
    assert.equal(noSession.json.ok, false)
    assert.ok(String(noSession.json.error).length > 0)

    const wrongLine = await call('POST', '/discharge', { ticket: 'A003' })
    assert.equal(wrongLine.status, 200)
    assert.equal(wrongLine.json.ok, false)
    assert.ok(String(wrongLine.json.error).includes('住院'))

    // 临时出诊：工具注册、路由校验与未找到号的返回
    assert.ok(tools.some((t) => t.name === 'queue_temp_call'), '应注册 queue_temp_call 工具')
    const tempTool = tools.find((t) => t.name === 'queue_temp_call')
    const tempToolText = await tempTool.execute({ ticket: 'A999' })
    assert.match(tempToolText, /临时出诊失败/)
    const tempBadJson = await call('POST', '/temp-call', '{bad', true)
    assert.equal(tempBadJson.status, 400)
    assert.equal(tempBadJson.json.ok, false)
    const tempBadBody = await call('POST', '/temp-call', [])
    assert.equal(tempBadBody.status, 400)
    const tempNoTarget = await call('POST', '/temp-call', {})
    assert.equal(tempNoTarget.status, 200)
    assert.equal(tempNoTarget.json.ok, false)
    assert.equal(tempNoTarget.json.code, 'invalid')
    const tempMissing = await call('POST', '/temp-call', { ticket: 'A999' })
    assert.equal(tempMissing.status, 200)
    assert.equal(tempMissing.json.ok, false)
    assert.equal(tempMissing.json.code, 'not_found')
    assert.ok(String(tempMissing.json.error).length > 0)
  } finally {
    for (const d of disposers) {
      try { d() } catch { /* 释放失败不影响断言 */ }
    }
  }
})

// ── 临时出诊 ────────────────────────────────────────────────────────────
await check('模型：临时出诊号不占坐诊位，normalizeState 保留 tempDoctor，等待号不被推后', async () => {
  const s = model.createState()
  model.addTicket(s, { sessionId: 's1', summary: '正式一' })
  model.addTicket(s, { sessionId: 's2', summary: '等待二' })
  model.addTicket(s, { sessionId: 's3', summary: '临时三' })
  model.takeNextAsActive(s, Date.now(), 'outpatient')
  const taken = model.takeWaitingAsTempActive(s, { ticket: 'A003' })
  assert.equal(taken.ok, true)
  assert.equal(taken.active.tempDoctor, true)
  assert.equal(taken.index, 1)
  const snap = model.snapshot(s, Date.now(), { doctorCount: 1 })
  assert.equal(snap.doctors.limit, 1)
  assert.equal(snap.doctors.running, 1, '正式坐诊位只统计非临时号')
  assert.equal(snap.doctors.temp, 1)
  assert.equal(snap.totals.active, 2)
  assert.equal(snap.totals.temp, 1)
  const row3 = snap.rows.find((r) => r.ticket === 'A003')
  assert.equal(row3.tempDoctor, true)
  assert.equal(row3.slotPosition, null)
  const row2 = snap.rows.find((r) => r.ticket === 'A002')
  assert.equal(row2.ahead, 1, '临时出诊不把等待号往后推')
  assert.equal(row2.position, 2)
  assert.equal(model.aheadCount(s, 'A002'), 1)
  const restored = model.normalizeState(JSON.parse(JSON.stringify(s)))
  assert.equal(restored.actives.find((a) => a.ticket === 'A003').tempDoctor, true, '重启后保留 tempDoctor')

  // 派发失败回滚：原位置恢复
  const s2 = model.createState()
  model.addTicket(s2, { sessionId: 'x1' })
  model.addTicket(s2, { sessionId: 'x2' })
  model.addTicket(s2, { sessionId: 'x3' })
  const t2 = model.takeWaitingAsTempActive(s2, { ticket: 'A002' })
  assert.equal(t2.ok, true)
  assert.deepEqual(s2.waiting.map((t) => t.ticket), ['A001', 'A003'])
  model.restoreTempActive(s2, { active: t2.active, original: t2.original, index: t2.index })
  assert.deepEqual(s2.waiting.map((t) => t.ticket), ['A001', 'A002', 'A003'])
  assert.equal(s2.actives.length, 0)
})

await check('临时出诊：正式号运行中可临时派医生处理靠后的等待号；不占坐诊位、完成即结束不补位、原队列不变', async () => {
  freshStore()
  const env = makeEnv({ s1: {}, s2: {}, s3: {}, s4: {} })
  const { svc, notes } = makeService(env)
  try {
    const r1 = await svc.join({ sessionId: 's1', summary: '正式任务一' })
    assert.equal(r1.ticket, 'A001')
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's1'), 2000, 'A001 叫号')
    const r2 = await svc.join({ sessionId: 's2', summary: '等待二' })
    const r3 = await svc.join({ sessionId: 's3', summary: '等待三' })
    const r4 = await svc.join({ sessionId: 's4', summary: '临时任务四' })
    assert.equal(r2.ticket, 'A002')
    assert.equal(r3.ticket, 'A003')
    assert.equal(r4.ticket, 'A004')
    let snap = svc.snapshot()
    assert.equal(snap.doctors.limit, 1)
    assert.equal(snap.doctors.running, 1)

    // 运行中的号不能（也不需要）临时出诊
    const busy = await svc.tempCall({ ticket: 'A001' })
    assert.equal(busy.ok, false)
    assert.equal(busy.code, 'already_running')
    // 暂挂不参与；此时没有暂挂号，验证不存在的号
    const nf = await svc.tempCall({ ticket: 'A999' })
    assert.equal(nf.ok, false)
    assert.equal(nf.code, 'not_found')
    const empty = await svc.tempCall({})
    assert.equal(empty.ok, false)
    assert.equal(empty.code, 'invalid')
    assert.equal(svc.getConfig().doctorCount, 1)

    // 临时出诊靠后的 A004：与运行中的 A001 同时在跑
    const temp = await svc.tempCall({ ticket: 'A004' })
    assert.equal(temp.ok, true)
    assert.equal(temp.ticket, 'A004')
    assert.equal(temp.tempDoctor, true)
    assert.equal(temp.doctors.running, 1, '正式坐诊位仍只算 1 个')
    assert.equal(temp.doctors.limit, 1)
    assert.match(temp.message, /临时出诊/)
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's4' && /临时出诊/.test(c.text)), 2000, 'A004 临时出诊派发')
    const p4 = env.calls.find((c) => c.type === 'prompt' && c.sessionId === 's4')
    assert.equal(p4.mode, 'queue')
    assert.match(p4.text, /A004/)
    assert.match(p4.text, /临时任务四/)
    assert.match(p4.text, /不占原来的坐诊位/)
    assert.match(p4.requestId, /^queue-temp-/)

    snap = svc.snapshot()
    assert.equal(snap.doctors.running, 1, '临时出诊不占坐诊位')
    assert.equal(snap.doctors.temp, 1)
    assert.equal(snap.doctors.limit, 1)
    assert.equal(snap.totals.active, 2)
    assert.equal(snap.totals.temp, 1)
    const row4 = snap.rows.find((r) => r.ticket === 'A004')
    assert.equal(row4.state, 'running')
    assert.equal(row4.tempDoctor, true)
    assert.equal(row4.slotPosition, null)
    assert.deepEqual(svc.getState().waiting.map((t) => t.ticket), ['A002', 'A003'], '其余等待号顺序不变')
    assert.equal(svc.getConfig().doctorCount, 1, 'doctorCount 不变')
    assert.match(svc.renderStatus(), /临时出诊/)
    assert.match(svc.renderStatus(), /不占坐诊位/)
    // 已在运行的号再点临时出诊应拒绝
    const again = await svc.tempCall({ ticket: 'A004' })
    assert.equal(again.ok, false)
    assert.equal(again.code, 'already_running')

    // 临时号完成：入历史结束、不补位、不叫新号
    env.finish('s4')
    await waitFor(() => svc.getState().history.some((h) => h.ticket === 'A004'), 2000, 'A004 完成入历史')
    const h4 = svc.getState().history.find((h) => h.ticket === 'A004')
    assert.equal(h4.outcome, 'completed')
    assert.equal(h4.tempDoctor, true)
    snap = svc.snapshot()
    assert.equal(snap.doctors.running, 1)
    assert.equal(snap.doctors.temp, 0)
    assert.equal(snap.totals.active, 1)
    assert.ok(!env.calls.some((c) => c.type === 'prompt' && (c.sessionId === 's2' || c.sessionId === 's3')), '临时号完成不补位、不叫新号')

    // 正式号 A001 完成 → 仍按原序列叫 A002，再 A003；坐诊位始终 1
    env.finish('s1')
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's2'), 2000, 'A002 叫号')
    assert.match(env.calls.find((c) => c.type === 'prompt' && c.sessionId === 's2').text, /A002/)
    snap = svc.snapshot()
    assert.equal(snap.doctors.running, 1)
    assert.equal(snap.doctors.temp, 0)
    assert.equal(snap.totals.active, 1)
    env.finish('s2')
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's3'), 2000, 'A003 叫号')
    snap = svc.snapshot()
    assert.equal(snap.doctors.limit, 1, '临时出诊没有新增坐诊医生')
    assert.equal(snap.doctors.running, 1)
    assert.equal(snap.doctors.temp, 0)
    assert.ok(!env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's4' && !/临时出诊/.test(c.text)), 'A004 未被正式叫号')
  } finally {
    svc.dispose()
  }
})

await check('临时出诊：停诊中拒绝（clinic_closed），数字号自动认线路，派发失败回滚到原位置', async () => {
  freshStore()
  const env = makeEnv({ s1: {}, s2: {}, s3: {} })
  const { svc } = makeService(env)
  try {
    await svc.join({ sessionId: 's1', summary: '一' })
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's1'), 2000, 'A001')
    await svc.join({ sessionId: 's2', summary: '二' })
    await svc.join({ sessionId: 's3', summary: '三' })
    // 停诊中拒绝
    const stopped = await svc.stop()
    assert.equal(stopped.ok, true)
    const closed = await svc.tempCall({ ticket: 'A002' })
    assert.equal(closed.ok, false)
    assert.equal(closed.code, 'clinic_closed')
    await svc.resume()
  } finally {
    svc.dispose()
  }

  // 派发失败回滚：prompt 永久性错误
  freshStore()
  const env2 = makeEnv({ x1: {}, x2: {}, x3: {} })
  const { svc: svc2 } = makeService(env2)
  try {
    await svc2.join({ sessionId: 'x1', summary: '正式' })
    await waitFor(() => env2.calls.some((c) => c.type === 'prompt' && c.sessionId === 'x1'), 2000, 'x1 叫号')
    await svc2.join({ sessionId: 'x2', summary: '等二' })
    await svc2.join({ sessionId: 'x3', summary: '等三' })
    const originalPrompt = env2.ctx.sessionController.prompt
    env2.ctx.sessionController.prompt = async () => { throw new Error('session not found: x3') }
    const failed = await svc2.tempCall({ ticket: '3' })
    assert.equal(failed.ok, false)
    assert.equal(failed.code, 'dispatch_failed')
    assert.match(failed.message, /A003/)
    assert.match(failed.message, /放回原队列位置/)
    assert.deepEqual(svc2.getState().waiting.map((t) => t.ticket), ['A002', 'A003'], '失败后回到原来的等待位置')
    const snap = svc2.snapshot()
    assert.equal(snap.doctors.temp, 0)
    assert.equal(snap.doctors.running, 1)
    assert.ok(!snap.rows.some((r) => r.ticket === 'A003' && r.state === 'running'), '失败的临时号不应留在运行中')
    env2.ctx.sessionController.prompt = originalPrompt
  } finally {
    svc2.dispose()
  }
})

// ── 单会话出诊控制：暂停出诊 / 恢复出诊 / 继续推进 / 新建会话继续推进 ──────────
await check('单会话暂停出诊/恢复出诊：等待号保留原号挂起、不叫号，恢复后回原队列位置；可再推进到队首', async () => {
  freshStore()
  const env = makeEnv({ s1: {}, s2: {}, s3: {} })
  const { svc } = makeService(env)
  try {
    await svc.join({ sessionId: 's1', summary: '正式任务一' })
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's1'), 2000, 'A001 叫号')
    const r2 = await svc.join({ sessionId: 's2', summary: '等待二' })
    const r3 = await svc.join({ sessionId: 's3', summary: '等待三' })
    assert.equal(r2.ticket, 'A002')
    assert.equal(r3.ticket, 'A003')

    const held = await svc.hold({ ticket: 'A003' })
    assert.equal(held.ok, true, JSON.stringify(held))
    assert.equal(held.state, 'held')
    assert.equal(held.held, true)
    assert.equal(held.ticket, 'A003')
    assert.match(held.message, /保留原号/)
    const entry = svc.getState().waiting.find((t) => t.sessionId === 's3')
    assert.equal(entry.ticket, 'A003', '暂停出诊保留原号')
    assert.equal(entry.held, true)
    assert.equal(svc.getState().waiting[svc.getState().waiting.length - 1].sessionId, 's3', '挂起号排到本线路最后')
    let snap = svc.snapshot()
    assert.equal(snap.totals.held, 1)
    assert.equal(snap.rows.find((r) => r.ticket === 'A003').state, 'held')
    assert.match(svc.renderStatus(), /暂停出诊/)
    const again = await svc.hold({ ticket: 'A003' })
    assert.equal(again.ok, true)
    assert.equal(again.already, true)
    assert.match(again.message, /已经处于暂停出诊/)

    // 挂起期间：A001 完成后只叫 A002，不叫 A003。
    env.finish('s1')
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's2'), 2000, 'A002 叫号')
    await sleep(200)
    assert.equal(env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's3'), false, '暂停出诊的号不应被叫号')

    // 恢复出诊：清掉 held，回原队列位置（A002 运行中 + 无其他等待 → 前面还有 1 个，排第 2）。
    const un = await svc.unhold({ ticket: 'A003' })
    assert.equal(un.ok, true, JSON.stringify(un))
    assert.equal(un.state, 'waiting')
    assert.equal(un.held, false)
    assert.equal(un.ticket, 'A003')
    assert.equal(un.position, 2)
    assert.equal(un.ahead, 1)
    assert.equal(svc.getState().waiting.find((t) => t.sessionId === 's3').held, undefined)
    const notHeld = await svc.unhold({ ticket: 'A003' })
    assert.equal(notHeld.ok, false)
    assert.equal(notHeld.code, 'not_held')

    // 再挂起后「继续推进」：清掉暂停标记并排到本线路最前，A002 完成后先叫 A003。
    await svc.hold({ ticket: 'A003' })
    const adv = await svc.advance({ ticket: 'A003' })
    assert.equal(adv.ok, true, JSON.stringify(adv))
    assert.equal(adv.ticket, 'A003')
    assert.equal(adv.ahead, 1)
    assert.equal(adv.position, 2)
    assert.equal(svc.getState().waiting[0].sessionId, 's3', '继续推进把号排到等待队首')
    assert.equal(svc.snapshot().totals.held, 0)
    env.finish('s2')
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's3'), 2000, 'A003 继续推进叫号')
    const p3 = env.calls.find((c) => c.type === 'prompt' && c.sessionId === 's3')
    assert.match(p3.text, /A003/)
    assert.equal(svc.getState().active.ticket, 'A003')
    assert.equal(svc.getState().active.sessionId, 's3')
    env.finish('s3')
    await waitFor(() => svc.snapshot().totals.total === 0, 2000, '队列清空')
  } finally {
    svc.dispose()
  }
})

await check('单会话暂停出诊：运行中的号不打断本轮，标记本轮后暂停；可撤销标记；本轮结束后转入暂停出诊并保留原号', async () => {
  freshStore()
  const env = makeEnv({ s1: {}, s2: {} })
  const { svc } = makeService(env)
  try {
    await svc.join({ sessionId: 's1', summary: '运行一' })
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's1'), 2000, 'A001 叫号')
    await svc.join({ sessionId: 's2', summary: '等待二' })
    const promptsBefore = env.calls.filter((c) => c.type === 'prompt').length
    const holdsBefore = env.calls.filter((c) => c.type === 'cancel').length

    const h = await svc.hold({ ticket: 'A001' })
    assert.equal(h.ok, true, JSON.stringify(h))
    assert.equal(h.state, 'running')
    assert.equal(h.pending, true)
    assert.equal(h.held, false)
    assert.equal(svc.getState().active.holdAfterTurn, true)
    assert.equal(svc.snapshot().rows.find((r) => r.ticket === 'A001').holdAfterTurn, true)
    assert.equal(env.calls.filter((c) => c.type === 'prompt').length, promptsBefore, '不打断当前回合、不重新叫号')
    assert.equal(env.calls.filter((c) => c.type === 'cancel').length, holdsBefore, '不取消运行中的回合')
    const dup = await svc.hold({ ticket: 'A001' })
    assert.equal(dup.ok, true)
    assert.equal(dup.already, true)
    assert.equal(dup.pending, true)

    // 撤销「本轮后暂停」标记：照常运行，本轮完成后正常收尾并叫下一个。
    const un = await svc.unhold({ ticket: 'A001' })
    assert.equal(un.ok, true, JSON.stringify(un))
    assert.equal(un.state, 'running')
    assert.equal(svc.getState().active.holdAfterTurn, undefined)
    const notHeld = await svc.unhold({ ticket: 'A001' })
    assert.equal(notHeld.ok, false)
    assert.equal(notHeld.code, 'not_held')

    // 重新标记后本轮完成 → 转入 held（保留原号）；空出的坐诊位照常叫下一个号 A002（暂停出诊只作用于这一个号，不是停诊整个队列）。
    await svc.hold({ ticket: 'A001' })
    env.finish('s1')
    await waitFor(() => svc.getState().waiting.some((t) => t.sessionId === 's1' && t.held === true), 2000, 'A001 转入暂停出诊')
    const parked = svc.getState().waiting.find((t) => t.sessionId === 's1')
    assert.equal(parked.ticket, 'A001', '保留原号')
    assert.equal(parked.held, true)
    assert.equal(svc.getState().history.some((x) => x.sessionId === 's1'), false, '暂停出诊不进 completed 历史')
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's2'), 2000, 'A002 叫号')
    assert.equal(svc.getState().active.sessionId, 's2')
    // A002 也结束后：只剩暂停出诊的 A001，它不被叫号。
    env.finish('s2')
    await waitFor(() => !svc.getState().active && svc.getState().history.some((h) => h.sessionId === 's2'), 2500, 'A002 收尾')
    const promptsAfter = env.calls.filter((c) => c.type === 'prompt' && c.sessionId === 's1').length
    assert.ok(!svc.getState().active)
    await sleep(250)
    assert.equal(env.calls.filter((c) => c.type === 'prompt' && c.sessionId === 's1').length, promptsAfter, '暂停出诊的号不叫号')
    assert.equal(svc.getState().waiting.some((t) => t.sessionId === 's1' && t.held === true), true)

    // 恢复出诊后正常叫号。
    const un2 = await svc.unhold({ ticket: 'A001' })
    assert.equal(un2.ok, true, JSON.stringify(un2))
    assert.equal(un2.state, 'waiting')
    await waitFor(() => env.calls.filter((c) => c.type === 'prompt' && c.sessionId === 's1').length > promptsAfter, 2000, 'A001 恢复后叫号')
    assert.equal(svc.getState().active.ticket, 'A001')
  } finally {
    svc.dispose()
  }
})

await check('非挂号会话：暂停出诊进 manualPaused 名单（运行中则中止回合）、恢复出诊移出名单；继续推进发同会话续跑提示词', async () => {
  freshStore()
  const env = makeEnv({ n1: {}, n2: { running: true } })
  const { svc } = makeService(env)
  try {
    // 暂停出诊：空闲的非挂号会话 → 进名单、不取消任何回合。
    const h = await svc.hold({ sessionId: 'n1' })
    assert.equal(h.ok, true, JSON.stringify(h))
    assert.equal(h.manual, true)
    assert.equal(h.state, 'paused')
    assert.equal(h.wasRunning, false)
    assert.match(h.message, /不会自动续跑/)
    assert.deepEqual(svc.snapshot().manualPaused.map((p) => p.sessionId), ['n1'])
    assert.equal(svc.getState().manualPaused.some((p) => p.sessionId === 'n1'), true, 'manualPaused 落盘在 state 里')
    assert.equal(typeof svc.snapshot().manualPaused[0].pausedAt, 'number')
    assert.equal(svc.snapshot().rows.some((r) => r.sessionId === 'n1'), false, '非挂号会话不占排队行，由快照 manualPaused 名单单独暴露（面板对非挂号会话显示「出诊」入口）')
    assert.equal(env.calls.some((c) => c.type === 'cancel'), false)

    // 恢复出诊：移出名单，不立刻发提示词。
    const un = await svc.unhold({ sessionId: 'n1' })
    assert.equal(un.ok, true, JSON.stringify(un))
    assert.equal(un.manual, true)
    assert.equal(un.state, 'idle')
    assert.deepEqual(svc.snapshot().manualPaused, [])
    assert.equal(env.calls.some((c) => c.type === 'prompt'), false, '恢复出诊不立刻投递提示词')
    const unAgain = await svc.unhold({ sessionId: 'n1' })
    assert.equal(unAgain.ok, false)
    assert.equal(unAgain.code, 'not_paused')

    // 继续推进：空闲非挂号会话 → 立刻收到同会话续跑提示词，并从 manualPaused 名单移除。
    await svc.hold({ sessionId: 'n1' })
    const adv = await svc.advance({ sessionId: 'n1' })
    assert.equal(adv.ok, true, JSON.stringify(adv))
    assert.equal(adv.manual, true)
    assert.equal(adv.queued, false)
    const p = env.calls.find((c) => c.type === 'prompt' && c.sessionId === 'n1')
    assert.ok(p, '非挂号会话继续推进应立刻投递提示词')
    assert.equal(p.mode, 'queue')
    assert.match(p.text, /排号叫号 · 继续推进/)
    assert.match(p.text, /n1/)
    assert.match(p.requestId, /^queue-advance-/)
    assert.deepEqual(svc.snapshot().manualPaused, [])
    // 提示词发出后会话处于运行中：再次继续推进被拒。
    const running = await svc.advance({ sessionId: 'n1' })
    assert.equal(running.ok, false)
    assert.equal(running.code, 'already_running')
    // 运行中不能再新建会话接替。
    const blockedNew = await svc.continueNew({ sessionId: 'n1' })
    assert.equal(blockedNew.ok, false)
    assert.equal(blockedNew.code, 'already_running')

    // 运行中的非挂号会话被暂停出诊：中止当前回合并进名单。
    const h2 = await svc.hold({ sessionId: 'n2' })
    assert.equal(h2.ok, true, JSON.stringify(h2))
    assert.equal(h2.manual, true)
    assert.equal(h2.wasRunning, true)
    assert.match(h2.message, /中止当前回合/)
    assert.ok(env.calls.some((c) => c.type === 'cancel' && c.sessionId === 'n2'), '运行中应调用 cancel')
    assert.equal(env.live.get('n2').running, false)
    assert.ok(svc.snapshot().manualPaused.some((x) => x.sessionId === 'n2'))

    // 不存在的会话：报错。
    const ghost = await svc.hold({ sessionId: 'ghost' })
    assert.equal(ghost.ok, false)
    assert.equal(ghost.code, 'not_found')
    const noTarget = await svc.hold({})
    assert.equal(noTarget.ok, false)
    assert.equal(noTarget.code, 'invalid')
  } finally {
    svc.dispose()
  }
})

await check('新建会话继续推进：同工作区同预设新建；非挂号会话直接投递交接提示词；排队号则新会话入队、源号暂停保留原号', async () => {
  freshStore()
  const env = makeEnv({ n1: {}, n2: {}, s1: {}, s2: {} })
  const { svc } = makeService(env)
  const created = []
  let seq = 0
  // 本用例验证「排队号新建会话」的入队与继承，不触发高等级/优先插队的抢占，故先关掉抢占开关。
  await svc.updateConfig({ preemptOnPriority: false, preemptOnGreen: false, preemptOnGrade: false })
  env.ctx.agents.create = async (options) => {
    seq += 1
    const id = 'new-' + seq
    created.push({ id, options })
    env.live.set(id, { live: true, running: false, queue: [], pendingInput: [] })
    return { agent: { id } }
  }
  env.ctx.sessions = {
    get: (sid) => {
      if (sid === 'n1') return { header: { cwd: 'G:/work/proj-alpha', agentPreset: 'preset-a' }, deriveMessages: () => [{ role: 'user', content: '把导出功能做完' }, { role: 'assistant', content: [{ type: 'text', text: '已完成一半，下一步写测试' }] }] }
      if (sid === 'n2') return { header: {}, deriveMessages: () => [] }
      if (sid === 's2') return { header: { cwd: 'G:/work/proj-gamma', agentPreset: 'preset-b' }, deriveMessages: () => [{ role: 'user', content: '排队任务二' }] }
      return undefined
    },
  }
  try {
    // 1) 非挂号会话：立即创建新会话并投递交接提示词；原会话保持不变。
    const r1 = await svc.continueNew({ sessionId: 'n1' })
    assert.equal(r1.ok, true, JSON.stringify(r1))
    assert.equal(r1.queued, false)
    assert.equal(r1.newSessionId, 'new-1')
    assert.equal(r1.fromSessionId, 'n1')
    assert.equal(created.length, 1)
    assert.equal(created[0].options.meta.cwd, 'G:/work/proj-alpha', '必须在原会话同一工作区新建')
    assert.equal(created[0].options.meta.agentPreset, 'preset-a', '沿用原会话预设')
    const p1 = env.calls.find((c) => c.type === 'prompt' && c.sessionId === 'new-1')
    assert.ok(p1, '非挂号会话的新会话应立即收到交接提示词')
    assert.equal(p1.mode, 'queue')
    assert.match(p1.text, /排号叫号 · 新建会话继续推进/)
    assert.match(p1.text, /n1/)
    assert.match(p1.text, /把导出功能做完/)
    assert.match(p1.text, /已完成一半，下一步写测试/)
    assert.match(p1.requestId, /^queue-continue-/)
    assert.deepEqual(svc.snapshot().manualPaused, [], '原非挂号会话保持不变')
    assert.equal(svc.snapshot().rows.some((r) => r.sessionId === 'new-1'), false, '非挂号会话的新会话不入队')
    // new-1 是被直接拉起来跑的非挂号会话：按既有「外部门控」规则，它跑着时队列先不叫新号；先让它结束。
    env.finish('new-1')
    await waitFor(() => env.live.get('new-1')?.running === false, 1000, 'new-1 结束')
    await sleep(300)

    // 2) 排队等待号：新会话按原线路/档位/优先级挂到队尾，源号自动暂停出诊（保留原号），不立刻提示新会话。
    await svc.join({ sessionId: 's1', summary: '正式任务一' })
    await waitFor(() => env.calls.some((c) => c.type === 'prompt' && c.sessionId === 's1'), 2000, 'A001 叫号')
    const j2 = await svc.join({ sessionId: 's2', summary: '排队任务二', priority: 'priority', grade: 'high' })
    assert.equal(j2.ticket, 'A002')
    const promptsBefore = env.calls.filter((c) => c.type === 'prompt').length
    const r2 = await svc.continueNew({ ticket: 'A002' })
    assert.equal(r2.ok, true, JSON.stringify(r2))
    assert.equal(r2.queued, true)
    assert.equal(r2.newSessionId, 'new-2')
    assert.equal(r2.oldTicket, 'A002')
    assert.equal(r2.sourceHeld, true)
    assert.equal(r2.ticket, 'A003')
    assert.equal(r2.line, 'outpatient')
    assert.equal(r2.lineName, '门诊')
    assert.equal(r2.position, 2, '新会话排在运行中的 A001 之后')
    assert.equal(created[1].options.meta.cwd, 'G:/work/proj-gamma')
    assert.equal(created[1].options.meta.agentPreset, 'preset-b')
    const state = svc.getState()
    const source = state.waiting.find((t) => t.sessionId === 's2')
    assert.equal(source.held, true, '源号自动暂停出诊')
    assert.equal(source.ticket, 'A002', '源号保留原号')
    const ne = state.waiting.find((t) => t.sessionId === 'new-2')
    assert.equal(ne.ticket, 'A003')
    assert.equal(ne.priority, 'priority', '继承优先级')
    assert.equal(ne.grade, 'high', '继承级别')
    assert.equal(ne.continuation.fromSessionId, 's2')
    assert.match(ne.continuation.task, /排队任务二/)
    assert.equal(env.calls.filter((c) => c.type === 'prompt').length, promptsBefore, '排队会话的新会话不立刻投递提示词')
    assert.equal(svc.snapshot().totals.held, 1)
    // 新会话 ID 可从状态里找到。
    assert.ok(svc._internals.isManagedSession('new-2'))

    // 3) 原会话正在运行：拒绝新建。
    const running = await svc.continueNew({ sessionId: 's1' })
    assert.equal(running.ok, false)
    assert.equal(running.code, 'already_running')
    const ghost = await svc.continueNew({ sessionId: 'ghost' })
    assert.equal(ghost.ok, false)
    assert.equal(ghost.code, 'not_found')

    // 4) 新会话创建失败：返回 create_failed，源队列保持不变。
    env.ctx.agents.create = async () => { throw new Error('磁盘已满') }
    const waitingBefore = JSON.stringify(svc.getState().waiting.map((t) => [t.ticket, t.sessionId, t.held === true]))
    const failed = await svc.continueNew({ ticket: 'A003' })
    assert.equal(failed.ok, false)
    assert.equal(failed.code, 'create_failed')
    assert.match(failed.message, /磁盘已满/)
    assert.equal(JSON.stringify(svc.getState().waiting.map((t) => [t.ticket, t.sessionId, t.held === true])), waitingBefore, '创建失败不得改动源队列')

    // 5) 同一工作区（无 cwd）也能新建：不传 cwd 字段，不报错。
    env.ctx.agents.create = async (options) => {
      created.push({ id: 'new-3', options })
      env.live.set('new-3', { live: true, running: false, queue: [], pendingInput: [] })
      return { agent: { id: 'new-3' } }
    }
    const r3 = await svc.continueNew({ sessionId: 'n2' })
    assert.equal(r3.ok, true, JSON.stringify(r3))
    assert.equal(r3.newSessionId, 'new-3')
    assert.equal(Object.prototype.hasOwnProperty.call(created[created.length - 1].options.meta, 'cwd'), false)
  } finally {
    svc.dispose()
  }
})

await check('Web API 与工具：hold/unhold/advance/continue-new 路由、四个工具注册、错误请求处理', async () => {
  freshStore()
  const env = makeEnv({})
  const tools = []
  let route = null
  const disposers = []
  env.ctx.effect = (fn) => {
    try {
      const dispose = fn()
      if (typeof dispose === 'function') disposers.push(dispose)
      return typeof dispose === 'function' ? dispose : () => {}
    } catch {
      return () => {}
    }
  }
  env.ctx.tools = { register: (tool) => { tools.push(tool); return () => {} } }
  env.ctx.webServer = { register: (r) => { route = r; return () => {} } }
  const indexMod = await load('lib/index.js')
  indexMod.apply(env.ctx, {})
  const API = indexMod.API_PREFIX
  const call = async (method, sub, body, raw = false) => {
    let status = 0
    let text = ''
    const req = {
      method,
      url: API + sub,
      async *[Symbol.asyncIterator]() {
        if (body !== undefined) yield Buffer.from(raw ? body : JSON.stringify(body))
      },
    }
    const res = {
      writeHead(code) { status = code },
      end(chunk) { text = String(chunk ?? '') },
    }
    await route.handler(req, res)
    let json = null
    try { json = JSON.parse(text) } catch { /* 保留 text 供断言 */ }
    return { status, text, json }
  }
  try {
    for (const name of ['queue_hold', 'queue_unhold', 'queue_advance', 'queue_continue_new']) {
      assert.ok(tools.some((t) => t.name === name), '应注册 ' + name + ' 工具')
    }
    const holdTool = tools.find((t) => t.name === 'queue_hold')
    const unholdTool = tools.find((t) => t.name === 'queue_unhold')
    const advTool = tools.find((t) => t.name === 'queue_advance')
    const newTool = tools.find((t) => t.name === 'queue_continue_new')
    assert.match(await holdTool.execute({}, null), /暂停出诊失败：请提供 ticket、session_id，或在本会话里调用/)
    assert.match(await unholdTool.execute({}, null), /恢复出诊失败/)
    assert.match(await advTool.execute({}, null), /继续推进失败/)
    assert.match(await newTool.execute({}, null), /新建会话继续推进失败/)
    assert.match(await holdTool.execute({ ticket: 'A999' }), /暂停出诊失败/)
    assert.match(await advTool.execute({ sessionId: 'ghost' }), /继续推进失败/)
    assert.match(await newTool.execute({ sessionId: 'ghost' }), /新建会话继续推进失败/)
    // 默认当前会话（exec.agent.id）：不存在的会话给出 not_found 文案。
    assert.match(await holdTool.execute({}, { agent: { id: 'ghost' } }), /暂停出诊失败/)

    for (const sub of ['/hold', '/unhold', '/advance', '/continue-new']) {
      const badJson = await call('POST', sub, '{bad', true)
      assert.equal(badJson.status, 400, sub + ' 坏 JSON 应 400')
      assert.equal(badJson.json.ok, false)
      const badBody = await call('POST', sub, [])
      assert.equal(badBody.status, 400, sub + ' 非对象请求体应 400')
      const missing = await call('POST', sub, {})
      assert.equal(missing.status, 200, sub + ' 缺目标应 200 + ok:false')
      assert.equal(missing.json.ok, false)
      assert.equal(missing.json.code, 'invalid')
      assert.ok(String(missing.json.error).length > 0)
    }
    const notFound = await call('POST', '/hold', { ticket: 'A999' })
    assert.equal(notFound.json.ok, false)
    assert.equal(notFound.json.code, 'not_found')
    const advGhost = await call('POST', '/advance', { sessionId: 'ghost' })
    assert.equal(advGhost.json.code, 'not_found')
    const newGhost = await call('POST', '/continue-new', { sessionId: 'ghost' })
    assert.equal(newGhost.json.code, 'not_found')
  } finally {
    for (const d of disposers) {
      try { d() } catch { /* 释放失败不影响断言 */ }
    }
  }
})

// ── 汇总 ────────────────────────────────────────────────────────────────
try {
  fs.rmSync(tmp, { recursive: true, force: true })
} catch {
  /* 临时目录可能被占用，忽略 */
}
const failed = results.filter((r) => !r.ok)
console.log(`\n${results.length - failed.length}/${results.length} 通过` + (failed.length ? `，失败：${failed.map((f) => f.name).join('；')}` : ''))
process.exit(failed.length ? 1 : 0)
