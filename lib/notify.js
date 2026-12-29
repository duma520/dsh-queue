/**
 * lib/notify.js —— “排号叫号”通知。
 *
 * 复用 @duma520/dsh-notify-sender 的账号与发送能力（与 dsh-turn-notify 同一条 IM 推送链路），
 * 目标账号解析顺序：
 *   1. 本插件 config.targetAccountIds（用户在设置里勾选的）
 *   2. dsh-turn-notify 的 targetAccountIds（与回合通知保持同一组推送对象）
 *   3. dsh-notify-sender 的“上次选中”账号
 *
 * 发送是异步串行的（逐账号），绝不让通知失败影响排队调度。
 */
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { existsSync } from 'node:fs'
import { pathToFileURL } from 'node:url'
import { TURN_NOTIFY_CONFIG_PATH, readJsonFile, appendLog } from './paths.js'

const SENDER_PKG = '@duma520/dsh-notify-sender'
let modCache = null
let modError = ''

function candidateSenderDirs() {
  const dirs = []
  const push = (dir) => {
    if (typeof dir === 'string' && dir.trim() !== '' && !dirs.includes(dir)) dirs.push(dir)
  }
  push(process.env.DSH_NOTIFY_SENDER_DIR)
  try {
    const home = process.env.DSH_HOME ? path.resolve(process.env.DSH_HOME) : path.join(os.homedir(), '.dsh')
    const profiles = path.join(home, 'profiles')
    if (existsSync(profiles)) {
      for (const name of fs.readdirSync(profiles)) {
        push(path.join(profiles, name, 'node_modules', '@duma520', 'dsh-notify-sender'))
      }
    }
  } catch {
    /* 读不到就跳过 */
  }
  push('G:/DSH/dsh-plugins/dsh-notify-sender')
  return dirs.filter((dir) => existsSync(path.join(dir, 'package.json')))
}

async function loadSenderModules() {
  if (modCache !== null) return modCache
  if (modError !== '') return { ok: false, error: modError }
  const dirs = candidateSenderDirs()
  if (dirs.length === 0) {
    modError = '找不到通知发送器 ' + SENDER_PKG + '（既没装在 profile，也没有开发目录）。请先安装 @duma520/dsh-notify-sender。'
    return { ok: false, error: modError }
  }
  let lastError = ''
  for (const dir of dirs) {
    try {
      const pathsMod = await import(pathToFileURL(path.join(dir, 'lib', 'paths.js')).href)
      const accountsMod = await import(pathToFileURL(path.join(dir, 'lib', 'accounts.js')).href)
      const senderMod = await import(pathToFileURL(path.join(dir, 'lib', 'sender.js')).href)
      modCache = { ok: true, dir, paths: pathsMod, accounts: accountsMod, sender: senderMod }
      return modCache
    } catch (error) {
      lastError = String((error && error.message) || error)
    }
  }
  modError = '找到通知发送器目录但加载失败：' + lastError
  return { ok: false, error: modError }
}

export function resetSenderModules() {
  modCache = null
  modError = ''
}

/** 可推送账号列表（脱敏，不含凭据），给设置面板与工具用。 */
export async function listAccounts() {
  const mods = await loadSenderModules()
  if (mods.ok !== true) return { ok: false, list: [], error: mods.error }
  try {
    const settings = mods.paths.readSettings()
    let hubCfg = null
    const hub = await mods.sender.getHub()
    if (hub && hub.ok === true) {
      try {
        hubCfg = hub.config.load(settings?.pushHubPath || undefined)
      } catch {
        hubCfg = null
      }
    }
    const collected = mods.accounts.collect(hubCfg, {
      disabledSources: settings?.disabledSources,
      targetOverrides: settings?.targetOverrides && typeof settings.targetOverrides === 'object' ? settings.targetOverrides : {},
    })
    const list = mods.accounts.publicList(collected) ?? []
    const byId = collected.byId instanceof Map ? collected.byId : new Map()
    return { ok: true, list, byId }
  } catch (error) {
    return { ok: false, list: [], error: '读取账号清单失败：' + String((error && error.message) || error) }
  }
}

async function lastSelectedIds() {
  const mods = await loadSenderModules()
  if (mods.ok !== true) return []
  try {
    const selection = mods.accounts.lastSelection()
    return Array.isArray(selection?.ids) ? selection.ids.map(String).filter((s) => s !== '') : []
  } catch {
    return []
  }
}

/** 本插件没单独配推送对象时，沿用回合通知的推送对象。 */
export function inheritedTurnNotifyTargets() {
  const raw = readJsonFile(TURN_NOTIFY_CONFIG_PATH, null)
  const ids = raw && Array.isArray(raw.targetAccountIds) ? raw.targetAccountIds : []
  return ids.map((x) => String(x)).filter((x) => x !== '')
}

/**
 * 解析推送目标。
 * @returns {Promise<{ok:boolean, targets:any[], missing:string[], from:string, error?:string}>}
 */
export async function resolveTargets(config) {
  const listed = await listAccounts()
  if (listed.ok !== true) return { ok: false, targets: [], missing: [], from: 'none', error: listed.error }
  const byId = listed.byId
  const usableIds = new Set()
  for (const acc of byId.values()) {
    if (acc && acc.usable !== false) usableIds.add(String(acc.id))
  }
  let ids = []
  let from = ''
  const own = Array.isArray(config?.targetAccountIds) ? config.targetAccountIds.map(String).filter((s) => s !== '') : []
  if (own.length > 0) {
    ids = own
    from = 'plugin'
  } else {
    const inherited = inheritedTurnNotifyTargets()
    if (inherited.length > 0) {
      ids = inherited
      from = 'turn-notify'
    } else {
      ids = await lastSelectedIds()
      from = 'notify-sender'
    }
  }
  const targets = []
  const missing = []
  for (const id of ids) {
    const hit = byId.get(id)
    if (!hit || hit.usable === false) {
      missing.push(id)
      continue
    }
    targets.push(hit)
  }
  return { ok: true, targets, missing, from }
}

// ── 消息文案 ─────────────────────────────────────────────────────────

function shortId(id) {
  const s = String(id ?? '')
  return s.length > 20 ? s.slice(0, 8) + '…' + s.slice(-6) : s
}

function taskLine(summary) {
  return summary && String(summary).trim() !== '' ? String(summary).trim() : '（未填，轮到后由会话自行执行）'
}

function minutes(seconds) {
  if (!Number.isFinite(seconds) || seconds <= 0) return '不到 1 分钟'
  return seconds >= 60 ? '约 ' + Math.round(seconds / 60) + ' 分钟' : '约 ' + Math.max(1, Math.round(seconds)) + ' 秒'
}

export function buildMessage(kind, v = {}) {
  const ticket = String(v.ticket ?? '')
  const sid = shortId(v.sessionId)
  const summary = taskLine(v.summary)
  const lvl = typeof v.level === 'string' && v.level !== '' ? v.level : ''
  const lvlSuffix = lvl !== '' ? `（${lvl}）` : ''
  switch (kind) {
    case 'enqueued':
      return {
        title: `取号成功 ${ticket}${lvlSuffix}`,
        text: [
          `您的会话已取号：${ticket}${lvlSuffix}`,
          `当前排第 ${v.position} 位（前面还有 ${v.ahead} 个号）`,
          `队列共 ${v.total} 个号，预计等待${minutes(v.estimateSeconds)}`,
          `任务：${summary}`,
          `会话：${sid}`,
          '到号时会自动叫号并启动该会话。',
        ].join('\n'),
      }
    case 'near':
      return {
        title: `即将到号 ${ticket}`,
        text: [
          `快到您了：${ticket}${lvlSuffix} 即将到号（前面还有 ${v.ahead} 个号），请提前准备。`,
          `任务：${summary}`,
          `会话：${sid}`,
        ].join('\n'),
      }
    case 'called':
      return {
        title: `叫号 ${ticket}${lvlSuffix}`,
        text: [
          `${ticket}${lvlSuffix} 请到号：前一个会话已结束，现在开始执行。`,
          `任务：${summary}`,
          `会话：${sid}`,
          `当前队列共 ${v.total ?? '?'} 个号。`,
        ].join('\n'),
      }
    case 'green':
      return {
        title: `急诊绿通 ${ticket}${lvlSuffix} 插入队头`,
        text: [
          `${ticket} 走了急诊绿通${lvlSuffix}，已插入队头优先执行。`,
          `任务：${summary}`,
          `会话：${sid}`,
          v.preemptTicket
            ? `当前运行中的 ${v.preemptTicket} 已被暂挂，绿通结束后自动恢复。`
            : '当前没有正在运行的号。',
        ].join('\n'),
      }
    case 'priority':
      return {
        title: `优先插队 ${ticket}${lvlSuffix}`,
        text: [
          `${ticket} 走了优先插队${lvlSuffix}（低于急诊绿通、高于挂号），已按类别与等级排在对应位置优先执行。`,
          `任务：${summary}`,
          `会话：${sid}`,
          v.preemptTicket
            ? `当前运行中的 ${v.preemptTicket} 已被暂挂，优先会话结束后自动恢复。`
            : '当前没有可被优先插队抢占的较低档位运行号（绿通或同档/更高档号不会被抢占）。',
        ].join('\n'),
      }
    case 'paused':
      {
        const source = v.reason === 'priority' ? '优先插队' : v.reason === 'grade' ? '更高等级号' : v.reason === 'restart' ? '重启' : '绿通'
        const resumeText =
          v.reason === 'restart'
            ? `${ticket} 恢复执行：DSH 重启后继续原来的任务。`
            : `${ticket} 恢复执行：${source}会话已结束，继续原来的任务。`
        return {
          title: v.resume ? `恢复执行 ${ticket}${lvlSuffix}` : `暂挂 ${ticket}${lvlSuffix}（${source}）`,
          text: v.resume
            ? [resumeText, `任务：${summary}`, `会话：${sid}`].join('\n')
            : [`${ticket} 已被暂挂：有${source}，等${source}会话结束后自动恢复。`, `任务：${summary}`, `会话：${sid}`].join('\n'),
        }
      }
    case 'done':
      return {
        title: `号已完成 ${ticket}`,
        text: [
          `${ticket} 已执行结束，队列前进。`,
          `任务：${summary}`,
          `会话：${sid}`,
          v.nextTicket ? `下一位：${v.nextTicket}` : '队列里暂时没有等待的号。',
        ].join('\n'),
      }
    case 'error':
      return {
        title: `叫号失败 ${ticket}`,
        text: [
          `${ticket} 叫号失败，已跳过这个号。`,
          `任务：${summary}`,
          `会话：${sid}`,
          `原因：${v.error ?? '未知错误'}`,
        ].join('\n'),
      }
    case 'test':
      return {
        title: '排号叫号测试通知',
        text: ['这是一条来自 @duma520/dsh-queue 的测试通知。', '排号、即将到号、叫号、急诊绿通都会走这条推送链路。'].join('\n'),
      }
    default:
      return { title: `${kind} ${ticket}`, text: summary }
  }
}

// ── 发送 ─────────────────────────────────────────────────────────────

let sendChain = Promise.resolve()

async function sendOne(account, title, text, dryRun) {
  const mods = await loadSenderModules()
  if (mods.ok !== true) return { ok: false, error: mods.error }
  try {
    const body = mods.sender.composeBody(String(title ?? ''), String(text ?? ''))
    if (String(body).trim() === '') return { ok: false, error: '正文为空' }
    const outcome = await mods.sender.sendWithAccount({ account, text: body, dryRun: dryRun === true })
    return { ...(outcome && typeof outcome === 'object' ? outcome : { ok: true }) }
  } catch (error) {
    return { ok: false, error: String((error && error.message) || error) }
  }
}

/**
 * 发一条“排号叫号”通知（不阻塞调用方；发送失败只记日志）。
 * 返回 Promise<{ok, sent, failed, skipped?, targets?, error?}>。
 */
export function notify(config, kind, vars = {}) {
  const job = async () => {
    if (config?.notifyEnabled === false) return { ok: true, skipped: 'notify-disabled' }
    if (config?.notifyTriggers && config.notifyTriggers[kind] === false) return { ok: true, skipped: 'trigger-disabled' }
    const msg = buildMessage(kind, vars)
    const resolved = await resolveTargets(config)
    if (resolved.ok !== true) {
      appendLog(`notify ${kind} ${vars.ticket ?? ''}: ${resolved.error}`)
      return { ok: false, error: resolved.error }
    }
    if (resolved.targets.length === 0) {
      appendLog(`notify ${kind} ${vars.ticket ?? ''}: 没有可用的推送账号（missing=${resolved.missing.length}）`)
      return { ok: false, error: '没有可用的推送账号', missing: resolved.missing }
    }
    let sent = 0
    const failures = []
    for (const account of resolved.targets) {
      const r = await sendOne(account, '【排号叫号】' + msg.title, msg.text, config?.dryRun === true)
      if (r.ok === true || r.ok === undefined) sent += 1
      else failures.push(`${account.channel ?? ''}/${account.name ?? account.id ?? ''}: ${r.error ?? '失败'}`)
    }
    appendLog(`notify ${kind} ${vars.ticket ?? ''}: sent=${sent} failed=${failures.length}${failures.length ? ' | ' + failures.join('; ') : ''}`)
    return { ok: failures.length === 0, sent, failed: failures.length, failures, from: resolved.from, targets: resolved.targets.length }
  }
  sendChain = sendChain.then(job, job).catch((error) => ({ ok: false, error: String((error && error.message) || error) }))
  return sendChain
}

/** 测试通知：直接发到当前解析出的推送目标。 */
export async function sendTest(config) {
  const msg = buildMessage('test')
  const resolved = await resolveTargets(config)
  if (resolved.ok !== true) return { ok: false, error: resolved.error }
  if (resolved.targets.length === 0) return { ok: false, error: '没有可用的推送账号', missing: resolved.missing }
  let sent = 0
  const failures = []
  for (const account of resolved.targets) {
    const r = await sendOne(account, '【排号叫号】' + msg.title, msg.text, config?.dryRun === true)
    if (r.ok === true || r.ok === undefined) sent += 1
    else failures.push(`${account.channel ?? ''}/${account.name ?? account.id ?? ''}: ${r.error ?? '失败'}`)
  }
  return { ok: failures.length === 0, sent, failed: failures.length, failures, from: resolved.from, targets: resolved.targets.length, missing: resolved.missing }
}
