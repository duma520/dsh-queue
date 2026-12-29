/**
 * lib/paths.js —— 数据目录、配置与状态文件的读写。
 *
 * 所有用户数据放在 `<home>/.dsh/dsh-queue/`（与 turn-notify / notify-sender 同级）：
 *   config.json —— 配置（可热改，每次修改立即落盘）
 *   state.json  —— 队列状态（排队号、等待队列、历史）
 *
 * 并发写入纪律：先用 `writeFileSync` 写临时文件再 rename（原子替换），
 * 避免 DSH 崩溃时留下半截 JSON。
 */
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { normalizeState } from './model.js'

function dshHome() {
  const env = process.env.DSH_HOME
  if (typeof env === 'string' && env.trim() !== '') return path.resolve(env.trim())
  return path.join(os.homedir(), '.dsh')
}

export const DATA_DIR = process.env.DSH_QUEUE_DIR
  ? path.resolve(String(process.env.DSH_QUEUE_DIR))
  : path.join(dshHome(), 'dsh-queue')

export const STATE_PATH = path.join(DATA_DIR, 'state.json')
export const CONFIG_PATH = path.join(DATA_DIR, 'config.json')
export const LOG_PATH = path.join(DATA_DIR, 'log.txt')

export const TURN_NOTIFY_CONFIG_PATH = process.env.DSH_TURN_NOTIFY_DIR
  ? path.join(path.resolve(String(process.env.DSH_TURN_NOTIFY_DIR)), 'config.json')
  : path.join(dshHome(), 'dsh-turn-notify', 'config.json')

export const SENDER_CONFIG_PATH = path.join(dshHome(), 'dsh-notify-sender', 'config.json')

export function ensureDataDir() {
  try {
    fs.mkdirSync(DATA_DIR, { recursive: true })
  } catch {
    /* 目录已存在或不可写：调用方会在写文件时拿到具体错误 */
  }
}

export function readJsonFile(file, fallback) {
  try {
    const text = fs.readFileSync(file, 'utf8')
    return JSON.parse(text)
  } catch {
    return fallback
  }
}

export function writeJsonAtomic(file, data) {
  ensureDataDir()
  const text = JSON.stringify(data, null, 2)
  const tmp = file + '.tmp-' + process.pid + '-' + Date.now()
  fs.writeFileSync(tmp, text, 'utf8')
  // Windows 上 rename 偶尔会被杀毒/索引器/并发读瞬时占用（EPERM/EBUSY/EACCES），退避重试。
  const retryable = new Set(['EPERM', 'EBUSY', 'EACCES', 'ENOENT'])
  let lastErr = null
  for (let attempt = 0; attempt < 7; attempt++) {
    try {
      fs.renameSync(tmp, file)
      return
    } catch (err) {
      lastErr = err
      if (!retryable.has(err?.code)) break
      try { Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 30 * (attempt + 1)) } catch { /* ignore */ }
    }
  }
  // 重试仍失败：退回直接覆盖写（非原子但至少不丢状态），并清掉临时文件。
  try {
    fs.writeFileSync(file, text, 'utf8')
    try { fs.unlinkSync(tmp) } catch { /* ignore */ }
    return
  } catch (err) {
    try { fs.unlinkSync(tmp) } catch { /* ignore */ }
    throw lastErr ?? err
  }
}

// ── 配置 ──────────────────────────────────────────────────────────────

export const NOTIFY_TRIGGER_KEYS = ['enqueued', 'near', 'called', 'green', 'priority', 'paused', 'done', 'error']
export const NOTIFY_TRIGGER_LABELS = {
  enqueued: '取号成功（排号成功）',
  near: '即将到号（前面还剩 N 位）',
  called: '叫号（轮到你了）',
  green: '急诊绿通（插队）',
  priority: '优先插队（低于绿通、高于普通）',
  paused: '被暂挂 / 恢复（绿通 / 优先插队）',
  done: '号已完成（队列前进）',
  error: '叫号失败',
}

export function defaultConfig() {
  return {
    version: 1,
    enabled: true,
    // 同时可运行（坐诊）的号数；正整数，不设业务上限。默认 1 = 原来的单窗口串行。
    doctorCount: 1,
    // 住院线（B 号）同时运行的坐诊位数；与门诊 doctorCount 相互独立，默认 1。
    inpatientDoctorCount: 1,
    notifyEnabled: true,
    targetAccountIds: [],
    notifyTriggers: {
      enqueued: true,
      near: true,
      called: true,
      green: true,
      priority: true,
      paused: true,
      done: false,
      error: true,
    },
    nearThreshold: 1,
    preemptOnGreen: true,
    preemptOnPriority: true,
    freezeWaiting: true,
    settleDelayMs: 1200,
    avgDefaultSeconds: 180,
    dryRun: false,
    // 任务中途异常停止时自动重新挂号续跑（「太长」类中断见下）。
    autoRecover: true,
    // 上下文太长 / 输出超长导致的中断：在原工作区新建会话接替续跑（false 则完全不动）。
    autoNewSessionOnOverflow: true,
    // 同一条任务链自动续跑的次数上限（含新会话续跑链路），防止持续失败无限挂号。
    autoRecoverMaxAttempts: 3,
    // 自动续跑前的等待毫秒数（给宿主收尾/落盘留时间）。
    autoRecoverDelayMs: 3000,
  }
}

/** 坐诊医生数：只接受正整数（safe integer）；非法值返回 fallback（不传则回落 1）。 */
export function normalizeDoctorCount(value, fallback = 1) {
  if (value === null || value === undefined || typeof value === 'boolean' || typeof value === 'object') return fallback
  if (typeof value === 'string' && value.trim() === '') return fallback
  const n = Number(value)
  if (!Number.isInteger(n) || !Number.isSafeInteger(n) || n < 1) return fallback
  return n
}

function clampNumber(value, min, max, fallback) {
  const n = Number(value)
  if (!Number.isFinite(n)) return fallback
  return Math.min(max, Math.max(min, n))
}

function cleanIdList(list) {
  if (!Array.isArray(list)) return []
  const out = []
  for (const item of list) {
    const s = String(item ?? '').trim()
    if (s !== '' && !out.includes(s)) out.push(s)
  }
  return out.slice(0, 100)
}

/** 把任意来源的补丁合并进默认配置；未知键丢弃，类型错误回落默认值。 */
export function mergeConfig(base, patch) {
  const cfg = defaultConfig()
  const src = base && typeof base === 'object' ? base : {}
  if (src.enabled === false || src.enabled === true) cfg.enabled = src.enabled
  cfg.doctorCount = normalizeDoctorCount(src.doctorCount, 1)
  cfg.inpatientDoctorCount = normalizeDoctorCount(src.inpatientDoctorCount, 1)
  if (src.notifyEnabled === false || src.notifyEnabled === true) cfg.notifyEnabled = src.notifyEnabled
  cfg.targetAccountIds = cleanIdList(src.targetAccountIds)
  cfg.notifyTriggers = { ...defaultConfig().notifyTriggers }
  if (src.notifyTriggers && typeof src.notifyTriggers === 'object') {
    for (const key of NOTIFY_TRIGGER_KEYS) {
      if (typeof src.notifyTriggers[key] === 'boolean') cfg.notifyTriggers[key] = src.notifyTriggers[key]
    }
  }
  cfg.nearThreshold = Math.round(clampNumber(src.nearThreshold, 0, 20, cfg.nearThreshold))
  if (src.preemptOnGreen === false || src.preemptOnGreen === true) cfg.preemptOnGreen = src.preemptOnGreen
  if (src.preemptOnPriority === false || src.preemptOnPriority === true) cfg.preemptOnPriority = src.preemptOnPriority
  if (src.freezeWaiting === false || src.freezeWaiting === true) cfg.freezeWaiting = src.freezeWaiting
  cfg.settleDelayMs = Math.round(clampNumber(src.settleDelayMs, 200, 15000, cfg.settleDelayMs))
  cfg.avgDefaultSeconds = Math.round(clampNumber(src.avgDefaultSeconds, 10, 7200, cfg.avgDefaultSeconds))
  if (src.dryRun === false || src.dryRun === true) cfg.dryRun = src.dryRun
  if (src.autoRecover === false || src.autoRecover === true) cfg.autoRecover = src.autoRecover
  if (src.autoNewSessionOnOverflow === false || src.autoNewSessionOnOverflow === true) cfg.autoNewSessionOnOverflow = src.autoNewSessionOnOverflow
  cfg.autoRecoverMaxAttempts = Math.round(clampNumber(src.autoRecoverMaxAttempts, 0, 20, cfg.autoRecoverMaxAttempts))
  cfg.autoRecoverDelayMs = Math.round(clampNumber(src.autoRecoverDelayMs, 0, 60000, cfg.autoRecoverDelayMs))

  const p = patch && typeof patch === 'object' ? patch : null
  if (p === null) return cfg

  if (p.enabled === false || p.enabled === true) cfg.enabled = p.enabled
  if (p.doctorCount !== undefined) cfg.doctorCount = normalizeDoctorCount(p.doctorCount, cfg.doctorCount)
  if (p.inpatientDoctorCount !== undefined) cfg.inpatientDoctorCount = normalizeDoctorCount(p.inpatientDoctorCount, cfg.inpatientDoctorCount)
  if (p.notifyEnabled === false || p.notifyEnabled === true) cfg.notifyEnabled = p.notifyEnabled
  if (Array.isArray(p.targetAccountIds)) cfg.targetAccountIds = cleanIdList(p.targetAccountIds)
  if (p.notifyTriggers && typeof p.notifyTriggers === 'object') {
    for (const key of NOTIFY_TRIGGER_KEYS) {
      if (typeof p.notifyTriggers[key] === 'boolean') cfg.notifyTriggers[key] = p.notifyTriggers[key]
    }
  }
  if (p.nearThreshold !== undefined) cfg.nearThreshold = Math.round(clampNumber(p.nearThreshold, 0, 20, cfg.nearThreshold))
  if (p.preemptOnGreen === false || p.preemptOnGreen === true) cfg.preemptOnGreen = p.preemptOnGreen
  if (p.preemptOnPriority === false || p.preemptOnPriority === true) cfg.preemptOnPriority = p.preemptOnPriority
  if (p.freezeWaiting === false || p.freezeWaiting === true) cfg.freezeWaiting = p.freezeWaiting
  if (p.settleDelayMs !== undefined) cfg.settleDelayMs = Math.round(clampNumber(p.settleDelayMs, 200, 15000, cfg.settleDelayMs))
  if (p.avgDefaultSeconds !== undefined) cfg.avgDefaultSeconds = Math.round(clampNumber(p.avgDefaultSeconds, 10, 7200, cfg.avgDefaultSeconds))
  if (p.dryRun === false || p.dryRun === true) cfg.dryRun = p.dryRun
  if (p.autoRecover === false || p.autoRecover === true) cfg.autoRecover = p.autoRecover
  if (p.autoNewSessionOnOverflow === false || p.autoNewSessionOnOverflow === true) cfg.autoNewSessionOnOverflow = p.autoNewSessionOnOverflow
  if (p.autoRecoverMaxAttempts !== undefined) cfg.autoRecoverMaxAttempts = Math.round(clampNumber(p.autoRecoverMaxAttempts, 0, 20, cfg.autoRecoverMaxAttempts))
  if (p.autoRecoverDelayMs !== undefined) cfg.autoRecoverDelayMs = Math.round(clampNumber(p.autoRecoverDelayMs, 0, 60000, cfg.autoRecoverDelayMs))
  return cfg
}

export function loadConfig() {
  return mergeConfig(readJsonFile(CONFIG_PATH, null), null)
}

export function saveConfig(config) {
  writeJsonAtomic(CONFIG_PATH, config)
  return config
}

export function loadState() {
  return normalizeState(readJsonFile(STATE_PATH, null))
}

export function saveState(state) {
  state.savedAt = Date.now()
  writeJsonAtomic(STATE_PATH, state)
  return state
}

export function appendLog(line) {
  try {
    ensureDataDir()
    fs.appendFileSync(LOG_PATH, `[${new Date().toISOString()}] ${line}\n`, 'utf8')
  } catch {
    /* 日志失败不影响主流程 */
  }
}
