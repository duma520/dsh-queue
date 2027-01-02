/**
 * @duma520/dsh-queue —— 排号叫号 Host 插件入口。
 *
 * 组成：
 *   - lib/service.js  调度核心（队列、门控、叫号、绿通、冻结）
 *   - lib/notify.js   “排号叫号” IM 通知（复用 @duma520/dsh-notify-sender）
 *   - 本文件：注册 tools（给会话里的 agent 用）与 web API（给设置面板 / busy-workspace 用）
 *
 * tools：
 *   queue_join    取号挂号（用户说“排队 / 挂号 / 排号”+ 上一个会话 ID；可指定等级）
 *   queue_green   急诊绿通（急诊类别，插到队头，必要时抢占）
 *   queue_priority 优先插队（插队类别，低于急诊、高于挂号）
 *   queue_status  查看队列 / 自己排第几号
 *   queue_cancel  取消自己这个号
 *   queue_reenroll 重新挂号（作废旧号，重新取号排到队尾，等下一次叫号）
 *   queue_reschedule 改诊（保留类别与等级，作废旧号，新号在所属档位内排到最后）
 *   queue_renumber 改号（只重排等待号码与顺序：A010→A002，中间同档等待号依次顺延）
 *   queue_stop    停诊（等待中的号转入停诊名单，正在运行的号跑完本轮再停，期间不收新号）
 *   queue_resume  恢复出诊（停诊名单里的号保留档位，旧号作废并按当前最大号+1重新发号）
 *   queue_temp_call 临时出诊（不增加坐诊位，临时派一位医生先处理队列中的某一个号，做完即结束）
 *   queue_hold    暂停出诊（单个会话/号码：保留原号挂起、不叫号；运行中的号本轮结束后转入暂停）
 *   queue_unhold  恢复出诊（撤销暂停出诊：等待号回原队列位置，运行中的号撤销「本轮后暂停」标记）
 *   queue_advance 继续推进（等待号排到队首；非挂号会话立刻发同会话续跑提示词）
 *   queue_continue_new 新建会话继续推进（同工作区新建会话接替原任务；原会话保持不变或自动暂停保留原号）
 *   queue_config  查看/修改排号叫号设置
 *
 * 档位：类别（急诊 green > 插队 priority > 挂号 normal）优先于等级（特级 special > 高级 high > 普通 ordinary）。
 * 未指定等级一律按「普通」。进入挂号系统的会话一律开启无人值守：遇到提问按推荐/最稳妥方案自动回答。
 */
import { createQueueService } from './service.js'
import * as paths from './paths.js'
import { listAccounts, resolveTargets, sendTest } from './notify.js'

export const name = 'dsh-queue'
export const inject = ['webServer', 'tools']
export const API_PREFIX = '/@duma520/dsh-queue/api'

function textOutput(schemaType = 'string') {
  return {
    schema: { type: schemaType },
    render: (_args, value) => [{ type: 'text', text: typeof value === 'string' ? value : JSON.stringify(value) }],
  }
}

function shortId(id) {
  const s = String(id ?? '')
  return s.length > 22 ? s.slice(0, 8) + '…' + s.slice(-6) : s
}

async function readJsonBody(req) {
  const chunks = []
  let size = 0
  for await (const chunk of req) {
    const buf = Buffer.from(chunk)
    size += buf.length
    if (size > 128 * 1024) throw new Error('请求体过大')
    chunks.push(buf)
  }
  const raw = Buffer.concat(chunks).toString('utf8')
  if (raw.trim() === '') return {}
  return JSON.parse(raw)
}

function sendJson(res, status, payload) {
  res.writeHead(status, { 'content-type': 'application/json; charset=utf-8', 'cache-control': 'no-store' })
  res.end(JSON.stringify(payload))
}

function configSummary(config) {
  return {
    enabled: config.enabled,
    doctorCount: config.doctorCount,
    inpatientDoctorCount: config.inpatientDoctorCount,
    notifyEnabled: config.notifyEnabled,
    targetAccountIds: config.targetAccountIds,
    notifyTriggers: config.notifyTriggers,
    nearThreshold: config.nearThreshold,
    preemptOnGreen: config.preemptOnGreen,
    preemptOnPriority: config.preemptOnPriority,
    freezeWaiting: config.freezeWaiting,
    settleDelayMs: config.settleDelayMs,
    avgDefaultSeconds: config.avgDefaultSeconds,
    dryRun: config.dryRun,
    autoRecover: config.autoRecover,
    autoNewSessionOnOverflow: config.autoNewSessionOnOverflow,
    autoRecoverMaxAttempts: config.autoRecoverMaxAttempts,
    autoRecoverDelayMs: config.autoRecoverDelayMs,
  }
}

function formatJoin(r, sessionId) {
  if (r.ok !== true) {
    const extra = r.ticket ? `（你的号：${r.ticket}，当前排第 ${r.position} 位，前面还有 ${r.ahead} 个号）` : ''
    return `没有取号：${r.message}${extra}`
  }
  const lines = []
  lines.push(`已取号：${r.ticket}${r.level ? `（${r.level}）` : ''}（会话 ${shortId(sessionId)}）`)
  lines.push(`线路：${r.lineName ?? (r.line === 'inpatient' ? '住院线（B 号）' : '门诊线（A 号）')}；本线排队共 ${r.lineTotal ?? r.total} 个号。`)
  lines.push(`当前排第 ${r.position} 位，前面还有 ${r.ahead} 个号；队列共 ${r.total} 个号。`)
  if (r.gate) lines.push(`要等待的“上一个会话”：${shortId(r.afterSessionId)}（它不在队列里，等它完全结束后才会轮到你）。`)
  if (r.ahead === 0) lines.push('前面已经没有等待的号；本回合结束后会自动叫号启动本会话（新回合执行任务）。')
  else lines.push(`轮到时会自动向本会话发送“到号”消息（提前 ${r.ahead <= 1 ? '1' : '若干'} 位会先提醒）。等待期间请不要在本会话里继续发消息。`)
  lines.push('注意：取号不等于任务已经开始。本轮只回复用户取号结果并结束本回合，不要在本回合开始执行任务；收到【排号叫号·到号】叫号消息后再开始执行（无人值守规则随叫号消息下发）。')
  lines.push('排队期间本会话被冻结，不能提前开始；如需取消请说“取消排队”，需优先执行请说“急诊绿通”。')
  lines.push('进入挂号系统后本会话一律开启无人值守：遇到提问会按推荐/最稳妥方案自动回答并继续推进。')
  return lines.join('\n')
}

export function apply(ctx, _pluginConfig) {
  const service = createQueueService(ctx)

  // ── tools ──────────────────────────────────────────────────────────
  try {
    ctx.effect(
      () =>
        ctx.tools.register({
          name: 'queue_join',
          description:
            '加入“排号叫号”排队（医疗类别「挂号」；可指定等级 特级/高级/普通，不指定默认普通）：给当前会话取一个排队号（如 A005），同一队列同一时刻只跑一个号。用户在本会话里说“排队 / 挂号 / 排号 / 排下队 / 挂个号 / 排队等某某”时调用本工具。after_session_id 是本会话要等待的那个会话 ID（可选，不填就排到队尾）；summary 是本次排队任务的一句话说明（可选，请尽量从用户消息里提取）；grade 可填 特级/高级/普通 或 special/high/ordinary。若本号复合档位比当前运行号高且开启对应抢占开关，会自动暂挂当前运行号；等级高于当前号时走 preemptOnPriority 开关。取号成功只代表排队登记完成：本轮只回复取号结果并结束，绝不要在本回合开始执行任务；到号时插件会自动向本会话发送【排号叫号·到号】消息，届时在新回合里执行任务，无需轮询。',
          parameters: {
            type: 'object',
            properties: {
              after_session_id: { type: 'string', description: '上一个会话的 session ID（本会话要等它完全结束后才开始）；不填则排到队尾' },
              summary: { type: 'string', description: '本次排队任务的一句话说明（可选）' },
              grade: { type: 'string', description: '等级：特级 / 高级 / 普通（或 special / high / ordinary）；不填默认普通' },
            },
            additionalProperties: false,
          },
          output: textOutput('string'),
          async execute(args, exec) {
            const sessionId = exec?.agent?.id
            if (!sessionId) return '无法加入排队：当前工具调用没有关联会话（没有 session id）。'
            const after = typeof args?.after_session_id === 'string' && args.after_session_id.trim() !== '' ? args.after_session_id.trim() : null
            const summary = typeof args?.summary === 'string' ? args.summary : ''
            const grade = typeof args?.grade === 'string' && args.grade.trim() !== '' ? args.grade : undefined
            try {
              const r = await service.join({ sessionId, afterSessionId: after, summary, priority: 'normal', grade })
              return formatJoin(r, sessionId)
            } catch (error) {
              return '加入排队失败：' + String(error?.message || error)
            }
          },
        }),
      'dsh-queue:tool:queue_join',
    )
  } catch (error) {
    paths.appendLog('register queue_join failed: ' + String(error?.message || error))
  }

  try {
    ctx.effect(
      () =>
        ctx.tools.register({
          name: 'queue_green',
          description:
            '急诊绿通（医疗类别「急诊」；可指定等级 特级/高级/普通，不指定默认普通）：用户说“急诊 / 绿通 / 加急 / 急件 / 挂个急诊 / 急诊特级”时调用。给当前会话取一个急诊号；同类别按等级（特级 > 高级 > 普通）排队，仍高于所有插队号。若当前运行号的复合档位更低，会暂挂它（已跑内容保留），急诊结束后自动恢复；不抢占同档/更高档号。若当前会话已在等待队列里，保留原号码只提前。只是普通“插队/优先”请改用 queue_priority。取号成功后本轮只回复挂号结果并结束，不要在本回合开始任务（只有“当前运行号已升级”时继续当前回合）；到号时插件会自动发【排号叫号·到号】消息启动新回合。',
          parameters: {
            type: 'object',
            properties: {
              summary: { type: 'string', description: '本次急诊任务的一句话说明（可选）' },
              grade: { type: 'string', description: '等级：特级 / 高级 / 普通（或 special / high / ordinary）；不填默认普通' },
            },
            additionalProperties: false,
          },
          output: textOutput('string'),
          async execute(args, exec) {
            const sessionId = exec?.agent?.id
            if (!sessionId) return '无法走绿通：当前工具调用没有关联会话（没有 session id）。'
            const summary = typeof args?.summary === 'string' ? args.summary : ''
            const grade = typeof args?.grade === 'string' && args.grade.trim() !== '' ? args.grade : undefined
            try {
              const r = await service.green({ sessionId, summary, grade })
              if (r.ok !== true) return `没有走成绿通：${r.message}${r.ticket ? `（你的号：${r.ticket}）` : ''}`
              const lines = []
              lines.push(`已走急诊绿通：${r.ticket}${r.level ? `（${r.level}）` : ''}${r.wasWaiting ? '（保留原号码，已提前）' : r.upgradedActive ? '（当前运行号已升级）' : '（新取的急诊号）'}。`)
              if (r.preempted) lines.push(`当前运行中的 ${r.preempted.ticket} 已被暂挂，等本绿通会话结束后会自动恢复继续。`)
              else if (!r.preempted && r.preemptTicket) lines.push(`当前运行中的 ${r.preemptTicket} 会在本绿通会话插入后暂挂。`)
              else lines.push('当前没有正在运行的号，绿通号马上开始。')
              if (r.upgradedActive) lines.push('当前运行号已原地升级：继续当前回合执行急件任务即可。')
              else lines.push('注意：取号不等于任务已经开始。本轮只回复用户绿通挂号结果并结束本回合，不要在本回合开始执行任务；到号时插件会自动发【排号叫号·到号】消息叫醒本会话，再在新回合里执行急件任务。')
              return lines.join('\n')
            } catch (error) {
              return '走绿通失败：' + String(error?.message || error)
            }
          },
        }),
      'dsh-queue:tool:queue_green',
    )
  } catch (error) {
    paths.appendLog('register queue_green failed: ' + String(error?.message || error))
  }

  try {
    ctx.effect(
      () =>
        ctx.tools.register({
          name: 'queue_priority',
          description:
            '优先插队（医疗类别「插队」；可指定等级 特级/高级/普通，不指定默认普通）：用户在本会话里说“插队 / 优先 / 优先插队 / 优先运行 / 加个塞 / 插个队 / 插个队”时调用。给当前会话取一个插队号，或把当前会话已有的等待号保留原号提前。类别顺序：急诊 > 插队 > 挂号；同类别按等级 特级 > 高级 > 普通。若本号复合档位比当前运行号高且开启 preemptOnPriority（或对绿通开启 preemptOnGreen），当前运行号会被暂挂（已跑内容保留），本号结束后自动恢复；不会抢占更高档号。取号成功后本轮只回复挂号结果并结束，不要在本回合开始任务（只有“当前运行号已升级”时继续当前回合）；到号时插件会自动发【排号叫号·到号】消息启动新回合。',
          parameters: {
            type: 'object',
            properties: {
              summary: { type: 'string', description: '本次优先插队任务的一句话说明（可选）' },
              grade: { type: 'string', description: '等级：特级 / 高级 / 普通（或 special / high / ordinary）；不填默认普通' },
            },
            additionalProperties: false,
          },
          output: textOutput('string'),
          async execute(args, exec) {
            const sessionId = exec?.agent?.id
            if (!sessionId) return '无法优先插队：当前工具调用没有关联会话（没有 session id）。'
            const summary = typeof args?.summary === 'string' ? args.summary : ''
            const grade = typeof args?.grade === 'string' && args.grade.trim() !== '' ? args.grade : undefined
            try {
              const r = await service.priority({ sessionId, summary, grade })
              if (r.ok !== true) return `没有插队成功：${r.message}${r.ticket ? `（你的号：${r.ticket}）` : ''}`
              const lines = []
              lines.push(`已优先插队：${r.ticket}${r.level ? `（${r.level}）` : ''}${r.wasWaiting ? '（保留原号码，已提前）' : r.upgradedActive ? '（当前运行号已升级）' : '（新取的插队号）'}。`)
              if (r.preempted) lines.push(`当前运行中的 ${r.preempted.ticket}${r.preempted.level ? `（${r.preempted.level}）` : ''} 已被暂挂，等本插队会话结束后会自动恢复继续。`)
              else if (r.preemptTicket) lines.push(`准备暂挂当前运行中的 ${r.preemptTicket}。`)
              else lines.push('当前没有可被本号抢占的较低档位运行号（同档/更高档号不会被抢占）；你的号会按档位顺序尽快叫号。')
              if (r.upgradedActive) lines.push('当前运行号已原地升级：继续当前回合执行插队任务即可。')
              else lines.push('注意：取号不等于任务已经开始。本轮只回复用户插队挂号结果并结束本回合，不要在本回合开始执行任务；到号时插件会自动发【排号叫号·到号】消息叫醒本会话，再在新回合里执行插队任务。')
              return lines.join('\n')
            } catch (error) {
              return '优先插队失败：' + String(error?.message || error)
            }
          },
        }),
      'dsh-queue:tool:queue_priority',
    )
  } catch (error) {
    paths.appendLog('register queue_priority failed: ' + String(error?.message || error))
  }

  try {
    ctx.effect(
      () =>
        ctx.tools.register({
          name: 'queue_status',
          description:
            '查看“排号叫号”队列：门诊 A 线与住院 B 线各自正在运行/等待/暂挂的号、档位（门诊：急诊/插队/挂号 × 特级/高级/普通；住院：特级/高级/普通三档）、排位、两条线各自的坐诊位与当前会话自己的号。用户问“排队到哪了 / 我排第几 / 还有几个号 / 住院号呢 / 门诊和住院各自谁在跑 / 队列状态”时调用。',
          parameters: { type: 'object', properties: {}, additionalProperties: false },
          output: textOutput('string'),
          async execute(_args, exec) {
            try {
              return service.renderStatus(exec?.agent?.id ?? null)
            } catch (error) {
              return '读取队列状态失败：' + String(error?.message || error)
            }
          },
        }),
      'dsh-queue:tool:queue_status',
    )
  } catch (error) {
    paths.appendLog('register queue_status failed: ' + String(error?.message || error))
  }

  try {
    ctx.effect(
      () =>
        ctx.tools.register({
          name: 'queue_cancel',
          description:
            '取消当前会话在“排号叫号”队列里的号（用户说“取消排队 / 退号 / 不排了 / 取消挂号”时调用）。如果当前会话正在被叫号运行，则取消它的排队身份并中止当前回合。',
          parameters: {
            type: 'object',
            properties: { ticket: { type: 'string', description: '要取消的号码（可选；只能取消当前会话自己的号）' } },
            additionalProperties: false,
          },
          output: textOutput('string'),
          async execute(args, exec) {
            const sessionId = exec?.agent?.id
            if (!sessionId) return '无法取消：当前工具调用没有关联会话（没有 session id）。'
            try {
              const state = service.getState()
              const runningOwn = Array.isArray(state.actives) ? state.actives : (state.active ? [state.active] : [])
              const own = state.waiting.find((t) => t.sessionId === sessionId)
                ?? runningOwn.find((t) => t.sessionId === sessionId)
                ?? (Array.isArray(state.clinic?.suspended) ? state.clinic.suspended.find((t) => t.sessionId === sessionId) : null)
                ?? null
              if (!own) return '当前会话不在排队队列里，没有号可取消。'
              if (typeof args?.ticket === 'string' && args.ticket.trim() !== '' && args.ticket.trim() !== own.ticket) {
                return `只能取消本会话自己的号：你的号是 ${own.ticket}，不能在本会话里取消 ${args.ticket.trim()}。请到对应的会话里取消。`
              }
              const r = await service.cancel({ sessionId })
              if (r.ok !== true) return `取消失败：${r.message}`
              return `已取消 ${r.ticket} 号${r.wasSuspended ? '（已从停诊名单移除）' : r.wasActive ? '（它正在运行，已中止当前回合）' : ''}，队列已前进。`
            } catch (error) {
              return '取消排队失败：' + String(error?.message || error)
            }
          },
        }),
      'dsh-queue:tool:queue_cancel',
    )
  } catch (error) {
    paths.appendLog('register queue_cancel failed: ' + String(error?.message || error))
  }

  try {
    ctx.effect(
      () =>
        ctx.tools.register({
          name: 'queue_reenroll',
          description:
            '重新挂号：用户在本会话里说“重新挂号 / 重挂 / 重新排队 / 重新取号 / 换个号 / 重新挂一次”时调用。作废当前会话原来的号（无论是在等待还是正在运行），重新取一个新号排到队尾，然后结束当前回合并冻结本会话，直到下一次叫号再继续这个任务。',
          parameters: {
            type: 'object',
            properties: {
              summary: { type: 'string', description: '本次排队任务的一句话说明（可选，不填沿用原来的说明）' },
            },
            additionalProperties: false,
          },
          output: textOutput('string'),
          async execute(args, exec) {
            const sessionId = exec?.agent?.id
            if (!sessionId) return '无法重新挂号：当前工具调用没有关联会话（没有 session id）。'
            const summary = typeof args?.summary === 'string' ? args.summary : ''
            try {
              const r = await service.reenroll({ sessionId, summary })
              if (r.ok !== true) return `重新挂号失败：${r.message}`
              try {
                if (typeof exec?.concludeTurn === 'function') exec.concludeTurn()
              } catch {
                /* 老版本没有 concludeTurn：退化为普通回合结束 */
              }
              const lines = []
              lines.push(`已重新挂号：${r.oldTicket ? `原号 ${r.oldTicket} 已作废 → ` : ''}新号 ${r.ticket}。`)
              lines.push(`当前排第 ${r.position} 位，前面还有 ${r.ahead} 个号；队列共 ${r.total} 个号。`)
              lines.push('本轮只回复重挂结果并结束本回合，不要开始任务；本回合结束后本会话会被冻结，等待下一次叫号；到号时插件会发【排号叫号·到号】消息叫醒本会话继续这个任务。')
              return lines.join('\n')
            } catch (error) {
              return '重新挂号失败：' + String(error?.message || error)
            }
          },
        }),
      'dsh-queue:tool:queue_reenroll',
    )
  } catch (error) {
    paths.appendLog('register queue_reenroll failed: ' + String(error?.message || error))
  }

  try {
    ctx.effect(
      () =>
        ctx.tools.register({
          name: 'queue_reschedule',
          description:
            '改诊：用户说“改诊 / 改号到队尾 / 把这个号改到最后 / 改挂个号”时调用。作废旧号并取一个新号（当前最大号+1），保留原来的类别（急诊/插队/挂号）与等级（特级/高级/普通），在所属档位内排到最后（急诊仍优先于插队，插队仍优先于挂号）；旧→新映射记入流水。默认改当前会话自己的号；也可用 ticket 指定要改的号（如用户在其他会话里点名 A022）。若目标正在运行，会中止其当前回合并把新号放到队尾等待；若只想让当前回合跑完再改号，请先不要调用或明确告知用户。停诊期间不受理改诊。',
          parameters: {
            type: 'object',
            properties: {
              ticket: { type: 'string', description: '要改诊的号码（可选，如 A022；不填默认当前会话自己的号）' },
              summary: { type: 'string', description: '新的任务说明（可选，不填沿用原说明）' },
            },
            additionalProperties: false,
          },
          output: textOutput('string'),
          async execute(args, exec) {
            try {
              const ticket = typeof args?.ticket === 'string' && args.ticket.trim() !== '' ? args.ticket.trim() : null
              const summary = typeof args?.summary === 'string' ? args.summary : ''
              const sessionId = ticket === null ? exec?.agent?.id : null
              if (ticket === null && !sessionId) return '无法改诊：当前工具调用没有关联会话（没有 session id），也没有指定 ticket。'
              const r = await service.reschedule({ sessionId, ticket, summary })
              if (r.ok !== true) return `改诊失败：${r.message}`
              const lines = []
              lines.push(`已改诊：原号 ${r.oldTicket} 已作废 → 新号 ${r.ticket}（${r.level}）。`)
              lines.push(`新号保留原类别与等级，已在所属档位内排到最后：当前第 ${r.position} 位，前面还有 ${r.ahead} 个号；队列共 ${r.total} 个号。`)
              if (r.wasActive) lines.push('原号正在运行，已中止它的当前回合（不触发自动续跑）；轮到新号时会重新叫号继续。')
              else if (r.wasPaused) lines.push('原号是暂挂号，改诊后不再保留暂挂优先位置，按原类别/等级重新排队。')
              lines.push('本回合只回复改诊结果并结束，不要开始任务；到号时插件会自动发【排号叫号·到号】消息叫醒该会话继续。')
              return lines.join('\n')
            } catch (error) {
              return '改诊失败：' + String(error?.message || error)
            }
          },
        }),
      'dsh-queue:tool:queue_reschedule',
    )
  } catch (error) {
    paths.appendLog('register queue_reschedule failed: ' + String(error?.message || error))
  }

  try {
    ctx.effect(
      () =>
        ctx.tools.register({
          name: 'queue_renumber',
          description:
            '改号（只重排号码与队列顺序）：用户说“改号 / 把 A010 改成 A002 / 把 A010 的号码改成 A002 / 把 A010 调到第 2 位 / 把某号改成某号”时调用。把原号 ticket（等待中的号或正在运行的号）改成同线路、同类别、同等级的目标号 to（to 可以是当前等待中的号码，或该线路已发号范围内的空号）：目标为等待号时，目标及中间的同档等待号按可用槽位依次顺延（例如 A010→A002，原 A002→A003、A003→A004……），任务内容、会话、优先级和等级不变；运行中的源号只改号码，不打断当前回合，本回合结束后自动暂停并转入等待队列，等按新号码重新叫到后再开始下一回合。预留/停诊/暂挂的号不参与并作为固定占位，停诊期间不受理。不是改诊、不是改号到队尾（那用 queue_reschedule），也不是改号次+1；改号后后续新号仍从原最大号继续。一次只改一个号，并发调用按串行处理。',
          parameters: {
            type: 'object',
            properties: {
              ticket: { type: 'string', description: '原号（等待中的号或正在运行的号，如 A010 或 B003）' },
              to: { type: 'string', description: '目标号（同线路、同类别、同等级的当前等待号，如 A002；也可只写数字序号 2）' },
            },
            required: ['ticket', 'to'],
            additionalProperties: false,
          },
          output: textOutput('string'),
          async execute(args) {
            try {
              const ticket = args?.ticket === undefined || args?.ticket === null ? null : String(args.ticket)
              const to = args?.to === undefined || args?.to === null ? null : String(args.to)
              const r = await service.renumber({ ticket, to })
              if (r.ok !== true) return `改号失败：${r.message}`
              const lines = []
              lines.push(`已改号：${r.oldTicket} → ${r.ticket}（${r.level}，${r.lineName}）；任务内容、优先级与等级不变。`)
              const shifted = r.changes.filter((c) => !(c.from === r.oldTicket && c.to === r.ticket))
              if (shifted.length > 0) lines.push(`顺延明细：${shifted.map((c) => `${c.from}→${c.to}`).join('、')}。`)
              else lines.push('没有其他号需要顺延。')
              if (r.wasActive === true) {
                lines.push(`当前正在运行的号 ${r.ticket}：本次只改号码，不会打断当前回合；该线路共 ${r.lineTotal} 个号。`)
                lines.push(`本回合结束后，会以 ${r.ticket} 号暂停并重新进入等待队列，按新号码等叫号；再次叫到时才开始下一回合。`)
                lines.push('本回合只回复改号结果并结束当前回复，不要开始新的任务。')
              } else {
                lines.push(`改号后 ${r.ticket} 当前第 ${r.position} 位，前面还有 ${r.ahead} 个号；该线路共 ${r.lineTotal} 个号。`)
                lines.push('本次只重排等待号码与顺序：没有打断正在运行的号，也没有新取号；后续新号仍从原最大号继续。')
                lines.push('本回合只回复改号结果并结束，不要开始任务。')
              }
              return lines.join('\n')
            } catch (error) {
              return '改号失败：' + String(error?.message || error)
            }
          },
        }),
      'dsh-queue:tool:queue_renumber',
    )
  } catch (error) {
    paths.appendLog('register queue_renumber failed: ' + String(error?.message || error))
  }

  try {
    ctx.effect(
      () =>
        ctx.tools.register({
          name: 'queue_stop',
          description:
            '停诊：用户说“停诊 / 关诊 / 暂停叫号 / 停止挂号 / 今天不看了”时调用。立刻关闭整个排号队列：所有等待中（含暂挂）的号转入停诊名单，不再被叫到；正在运行的号不中断，让它跑完这一轮后停止，之后不再叫新号。停诊期间拒绝新挂号、急诊、插队、重新挂号、改诊和改号，状态落盘、重启不丢。恢复出诊请调用 queue_resume。',
          parameters: { type: 'object', properties: {}, additionalProperties: false },
          output: textOutput('string'),
          async execute() {
            try {
              const r = await service.stop()
              if (r.ok !== true) return `停诊失败：${r.message}`
              const lines = []
              lines.push(`已停诊：${r.suspendedCount} 个等待中的号已转入停诊名单，不再叫号。`)
              if (r.moved.length > 0) {
                lines.push('停诊名单：' + r.moved.map((x) => `${x.ticket}（${x.level}${x.summary ? ' · ' + x.summary : ''}）`).join('、'))
              }
              const stillRunning = Array.isArray(r.actives) && r.actives.length > 0 ? r.actives : (r.active ? [r.active] : [])
              if (stillRunning.length > 0) lines.push(`正在运行的 ${stillRunning.map((x) => `${x.ticket}（${x.level}${x.summary ? ' · ' + x.summary : ''}）`).join('、')} 不会被中断，会各自跑完这一轮后正常收尾；之后不再叫新号。`)
              else lines.push('当前没有正在运行的号，队列已停止叫号。')
              lines.push('停诊期间不接受新挂号/绿通/插队/重新挂号/改诊。恢复出诊请说“恢复出诊”，停诊名单里的号会保留原类别与等级，作废旧号并重新发号排队。')
              return lines.join('\n')
            } catch (error) {
              return '停诊失败：' + String(error?.message || error)
            }
          },
        }),
      'dsh-queue:tool:queue_stop',
    )
  } catch (error) {
    paths.appendLog('register queue_stop failed: ' + String(error?.message || error))
  }

  try {
    ctx.effect(
      () =>
        ctx.tools.register({
          name: 'queue_resume',
          description:
            '恢复出诊：用户说“恢复出诊 / 复诊 / 开诊 / 恢复叫号 / 继续看病”时调用。重新开放排号队列：停诊名单里的每个号保留原来的类别（急诊/插队/挂号）与等级（特级/高级/普通），旧号作废，按停诊名单原顺序从当前最大号+1 起重新发号，排入等待队列（等同重新挂号），并把旧→新映射记入流水；之后自动继续叫号。未停诊时调用会提示当前没有停诊。',
          parameters: { type: 'object', properties: {}, additionalProperties: false },
          output: textOutput('string'),
          async execute() {
            try {
              const r = await service.resume()
              if (r.ok !== true) return `恢复出诊失败：${r.message}`
              const lines = []
              if (r.resumed === 0) lines.push('已恢复出诊；停诊名单为空，没有需要重新发号的号。')
              else {
                lines.push(`已恢复出诊：${r.resumed} 个停诊号已作废旧号并重新发号，排入等待队列。`)
                lines.push(r.assignments.map((x) => `${x.from} → ${x.to}（${x.level}${x.summary ? ' · ' + x.summary : ''}）`).join('\n'))
              }
              const stillRunning = Array.isArray(r.actives) && r.actives.length > 0 ? r.actives : (r.active ? [r.active] : [])
              if (stillRunning.length > 0) lines.push(`先前正在运行的 ${stillRunning.map((x) => `${x.ticket}（${x.level}）`).join('、')} 仍占用运行位，会正常收尾；有空位后按档位顺序叫新号。`)
              else lines.push('队列已重新开始叫号；新挂号已恢复受理。')
              return lines.join('\n')
            } catch (error) {
              return '恢复出诊失败：' + String(error?.message || error)
            }
          },
        }),
      'dsh-queue:tool:queue_resume',
    )
  } catch (error) {
    paths.appendLog('register queue_resume failed: ' + String(error?.message || error))
  }

  try {
    ctx.effect(
      () =>
        ctx.tools.register({
          name: 'queue_temp_call',
          description:
            '临时出诊：用户说“临时出诊 / 临时派个医生 / 让某个号先临时处理 / 临时叫某号先出来”时调用。不改变坐诊医生、不增加坐诊位（doctorCount 不变）；从等待队列中把指定的一个号（ticket 或 sessionId）摘出来，由一位临时医生与正在运行的正式号同时处理；该号完成后本次临时出诊即结束，不补位、不新增医生，其余等待号的顺序与正常叫号规则保持不变。停诊期间、对正在运行或暂挂中的号不可用。',
          parameters: {
            type: 'object',
            properties: {
              ticket: { type: 'string', description: '要临时出诊的号码，如 A005 或 B003（与 session_id 二选一，优先 ticket）' },
              session_id: { type: 'string', description: '要临时出诊的会话 ID（与 ticket 二选一）' },
            },
            additionalProperties: false,
          },
          output: textOutput('string'),
          async execute(args) {
            const ticket = typeof args?.ticket === 'string' && args.ticket.trim() !== '' ? args.ticket.trim() : null
            const sessionId = typeof args?.session_id === 'string' && args.session_id.trim() !== '' ? args.session_id.trim() : null
            if (ticket === null && sessionId === null) return '临时出诊失败：请提供 ticket（号码，如 A005）或 session_id（会话 ID）。'
            try {
              const r = await service.tempCall({ ticket, sessionId })
              if (r.ok !== true) return `临时出诊失败：${r.message}`
              const lines = []
              lines.push(`临时出诊已开始：${r.ticket} 号（${r.level}${r.summary ? ' · ' + r.summary : ''}）已由临时医生接手运行。`)
              lines.push(`线路：${r.lineName}；正式坐诊位仍为 ${r.doctors.running}/${r.doctors.limit}（临时出诊不占坐诊位，doctorCount=${r.doctors.limit} 不变）。`)
              lines.push('该号完成后本次临时出诊即结束，不会新增医生也不会补位；其余等待号的顺序与正常排队叫号保持不变。')
              return lines.join('\n')
            } catch (error) {
              return '临时出诊失败：' + String(error?.message || error)
            }
          },
        }),
      'dsh-queue:tool:queue_temp_call',
    )
  } catch (error) {
    paths.appendLog('register queue_temp_call failed: ' + String(error?.message || error))
  }

  // ── 单会话出诊控制：暂停出诊 / 恢复出诊 / 继续推进 / 新建会话继续推进 ──────────
  const sessionControlParams = {
    type: 'object',
    properties: {
      ticket: { type: 'string', description: '目标号码（可选，如 A012 或 B003）；不填 ticket 与 session_id 时默认当前会话' },
      session_id: { type: 'string', description: '目标会话 ID（可选）；不填 ticket 与 session_id 时默认当前会话' },
    },
    additionalProperties: false,
  }

  try {
    ctx.effect(
      () =>
        ctx.tools.register({
          name: 'queue_hold',
          description:
            '暂停出诊（单个会话）：用户说“暂停出诊 / 暂停这个会话 / 先别跑这个会话 / 把这个号暂停”时调用。只暂停指定会话（ticket 或 session_id，默认当前会话），不影响其他会话。等待中的号保留原号排到本线路最后、不占坐诊位也不叫号；正在运行的号不打断当前回合，标记为本轮结束后转入暂停出诊；不在排号队列里的会话进入暂停名单，若正在运行则中止当前回合并阻止自动续跑。恢复请用 queue_unhold，想让它马上继续用 queue_advance。',
          parameters: sessionControlParams,
          output: textOutput('string'),
          async execute(args, exec) {
            const ticket = typeof args?.ticket === 'string' && args.ticket.trim() !== '' ? args.ticket.trim() : null
            const sessionId = typeof args?.session_id === 'string' && args.session_id.trim() !== '' ? args.session_id.trim() : null
            const sid = sessionId ?? (ticket === null ? exec?.agent?.id ?? null : null)
            if (ticket === null && sid === null) return '暂停出诊失败：请提供 ticket、session_id，或在本会话里调用。'
            try {
              const r = await service.hold({ ticket, sessionId: sid })
              if (r.ok !== true) return `暂停出诊失败：${r.message}`
              const lines = [r.message]
              if (r.pending === true) lines.push('当前回合会正常跑完，结束后保留原号停诊，不占坐诊位；恢复出诊请调用 queue_unhold，想让它马上继续请调用 queue_advance。')
              else if (r.state === 'held') lines.push('恢复出诊请调用 queue_unhold；想让它马上继续请调用 queue_advance。')
              else if (r.manual === true) lines.push('恢复出诊请调用 queue_unhold（恢复自动续跑资格）；想让它马上继续请调用 queue_advance。')
              return lines.join('\n')
            } catch (error) {
              return '暂停出诊失败：' + String(error?.message || error)
            }
          },
        }),
      'dsh-queue:tool:queue_hold',
    )
  } catch (error) {
    paths.appendLog('register queue_hold failed: ' + String(error?.message || error))
  }

  try {
    ctx.effect(
      () =>
        ctx.tools.register({
          name: 'queue_unhold',
          description:
            '恢复出诊（单个会话）：用户说“恢复出诊这个会话 / 让这个号恢复排队 / 取消暂停这个会话”时调用。只针对单个会话（ticket 或 session_id，默认当前会话），不影响整个队列的停诊/恢复。暂停中的等待号清除暂停标记回到等待队列（保留原号与原档位）；运行中被标记“本轮结束后暂停出诊”的取消标记；暂停名单里的非挂号会话恢复自动续跑资格（不会立刻发提示，需要马上继续请用 queue_advance）。',
          parameters: sessionControlParams,
          output: textOutput('string'),
          async execute(args, exec) {
            const ticket = typeof args?.ticket === 'string' && args.ticket.trim() !== '' ? args.ticket.trim() : null
            const sessionId = typeof args?.session_id === 'string' && args.session_id.trim() !== '' ? args.session_id.trim() : null
            const sid = sessionId ?? (ticket === null ? exec?.agent?.id ?? null : null)
            if (ticket === null && sid === null) return '恢复出诊失败：请提供 ticket、session_id，或在本会话里调用。'
            try {
              const r = await service.unhold({ ticket, sessionId: sid })
              if (r.ok !== true) return `恢复出诊失败：${r.message}`
              return r.message
            } catch (error) {
              return '恢复出诊失败：' + String(error?.message || error)
            }
          },
        }),
      'dsh-queue:tool:queue_unhold',
    )
  } catch (error) {
    paths.appendLog('register queue_unhold failed: ' + String(error?.message || error))
  }

  try {
    ctx.effect(
      () =>
        ctx.tools.register({
          name: 'queue_advance',
          description:
            '继续推进（单个会话）：用户说“继续推进 / 让这个号先继续 / 把这个会话排到最前面马上继续”时调用。只针对单个会话（ticket 或 session_id，默认当前会话）：挂号等待或暂停出诊中的号清除暂停标记并排到本线路队首（有空位立即叫号，不改线路/档位/号码）；不在排号队列里的会话会立即收到「继续推进」提示词接着做没做完的任务。对正在运行的会话无效（返回 already_running）。',
          parameters: sessionControlParams,
          output: textOutput('string'),
          async execute(args, exec) {
            const ticket = typeof args?.ticket === 'string' && args.ticket.trim() !== '' ? args.ticket.trim() : null
            const sessionId = typeof args?.session_id === 'string' && args.session_id.trim() !== '' ? args.session_id.trim() : null
            const sid = sessionId ?? (ticket === null ? exec?.agent?.id ?? null : null)
            if (ticket === null && sid === null) return '继续推进失败：请提供 ticket、session_id，或在本会话里调用。'
            try {
              const r = await service.advance({ ticket, sessionId: sid })
              if (r.ok !== true) return `继续推进失败：${r.message}`
              return r.message
            } catch (error) {
              return '继续推进失败：' + String(error?.message || error)
            }
          },
        }),
      'dsh-queue:tool:queue_advance',
    )
  } catch (error) {
    paths.appendLog('register queue_advance failed: ' + String(error?.message || error))
  }

  try {
    ctx.effect(
      () =>
        ctx.tools.register({
          name: 'queue_continue_new',
          description:
            '新建会话继续推进（单个会话）：用户说“新建会话继续推进 / 开个新会话接着做 / 这个会话太长了换一个继续”时调用。在原会话所在的同一工作区、用相同预设新建一个会话，接替原会话继续未完成的任务。源会话是排队号时：新会话按原线路/档位/优先级挂到队尾（轮到时自动交接原任务与进展），原号自动暂停出诊（保留原号）避免重复执行；源会话不在队列里时：新会话创建后立即投递交接提示词。原会话正在运行时拒绝（需先暂停出诊或等本轮结束）。',
          parameters: sessionControlParams,
          output: textOutput('string'),
          async execute(args, exec) {
            const ticket = typeof args?.ticket === 'string' && args.ticket.trim() !== '' ? args.ticket.trim() : null
            const sessionId = typeof args?.session_id === 'string' && args.session_id.trim() !== '' ? args.session_id.trim() : null
            const sid = sessionId ?? (ticket === null ? exec?.agent?.id ?? null : null)
            if (ticket === null && sid === null) return '新建会话继续推进失败：请提供 ticket、session_id，或在本会话里调用。'
            try {
              const r = await service.continueNew({ ticket, sessionId: sid })
              if (r.ok !== true) return `新建会话继续推进失败：${r.message}`
              const lines = [r.message]
              if (r.newSessionId) lines.push(`新会话 ID：${r.newSessionId}`)
              if (r.queued === true && r.ticket) lines.push(`新会话挂号：${r.ticket}（${r.lineName}，当前第 ${r.position} 位，前面还有 ${r.ahead} 个号）。`)
              return lines.join('\n')
            } catch (error) {
              return '新建会话继续推进失败：' + String(error?.message || error)
            }
          },
        }),
      'dsh-queue:tool:queue_continue_new',
    )
  } catch (error) {
    paths.appendLog('register queue_continue_new failed: ' + String(error?.message || error))
  }

  try {
    ctx.effect(
      () =>
        ctx.tools.register({
          name: 'queue_inpatient',
          description:
            '挂住院号：加入住院 B 线（如 B005），与门诊 A 线完全独立，各自有等待队列、运行号和住院坐诊位。用户说“挂住院号 / 住院 / 挂个住院 / 住特 / 住高 / 住普 / 住院特级 / 住院高级 / 住院普通”时调用。住院号只有三档：特级 special > 高级 high > 普通 ordinary，未指定默认普通；不支持急诊绿通或插队。到号时自动向本会话发送“到号”消息，无需轮询。',
          parameters: {
            type: 'object',
            properties: {
              summary: { type: 'string', description: '本次住院任务的一句话说明（可选）' },
              grade: { type: 'string', description: '等级：特级 / 高级 / 普通（或 special / high / ordinary）；不填默认普通' },
            },
            additionalProperties: false,
          },
          output: textOutput('string'),
          async execute(args, exec) {
            const sessionId = exec?.agent?.id
            if (!sessionId) return '无法挂住院号：当前工具调用没有关联会话（没有 session id）。'
            const summary = typeof args?.summary === 'string' ? args.summary : ''
            const grade = typeof args?.grade === 'string' && args.grade.trim() !== '' ? args.grade : undefined
            try {
              const r = await service.join({ sessionId, summary, priority: 'normal', grade, line: 'inpatient' })
              return formatJoin(r, sessionId)
            } catch (error) {
              return '挂住院号失败：' + String(error?.message || error)
            }
          },
        }),
      'dsh-queue:tool:queue_inpatient',
    )
  } catch (error) {
    paths.appendLog('register queue_inpatient failed: ' + String(error?.message || error))
  }

  try {
    ctx.effect(
      () =>
        ctx.tools.register({
          name: 'queue_transfer',
          description:
            '转线：把当前号转到另一条线（门诊 A ⇄ 住院 B）。用户说“转住院 / 转去住院 / 转门诊 / 转回门诊 / 转去门诊”时调用。旧号作废，目标线发新号并重新排队；门诊转住院未说等级默认普通；住院转门诊未特别说明默认按“挂号·普通”重新取 A 号排队。若原号正在运行，会先撤销原线路当前回合、抑制自动续跑，再进入目标线等待队列（目标线有空位会自动叫号）。同一会话同一时刻只保留一个号；同一线路不能互转。',
          parameters: {
            type: 'object',
            properties: {
              to: { type: 'string', enum: ['inpatient', 'outpatient', '住院', '门诊'], description: '目标线路：inpatient（住院 B 线）或 outpatient（门诊 A 线）' },
              ticket: { type: 'string', description: '要转的号码（可选，默认当前会话自己的号），如 A012 或 B003' },
              grade: { type: 'string', description: '目标线等级（可选）：特级 / 高级 / 普通；不填按默认（普通）' },
              priority: { type: 'string', enum: ['normal', 'priority'], description: '仅转门诊且特别指定类别时使用：normal=挂号（默认），priority=插队' },
              summary: { type: 'string', description: '转线后的任务说明（可选，默认沿用原号说明）' },
            },
            required: ['to'],
            additionalProperties: false,
          },
          output: textOutput('string'),
          async execute(args, exec) {
            const sessionId = exec?.agent?.id
            const to = String(args?.to ?? '')
            const targetLine = to === 'inpatient' || to === '住院' ? 'inpatient' : to === 'outpatient' || to === '门诊' ? 'outpatient' : ''
            if (targetLine === '') return '转线失败：to 必须是 inpatient（住院）或 outpatient（门诊）。'
            const ticket = typeof args?.ticket === 'string' && args.ticket.trim() !== '' ? args.ticket.trim() : null
            try {
              const r = await service.transfer({ sessionId, ticket, targetLine, grade: typeof args?.grade === 'string' && args.grade.trim() !== '' ? args.grade : undefined, priority: typeof args?.priority === 'string' && args.priority.trim() !== '' ? args.priority : undefined, summary: typeof args?.summary === 'string' ? args.summary : '' })
              if (r.ok !== true) return `转线失败：${r.message}`
              return `已转线：${r.oldTicket} 已作废，目标线新号 ${r.ticket}（${r.level}）；重新排第 ${r.position} 位，前面还有 ${r.ahead} 个号，${r.lineName}共 ${r.total} 个号。原线当前回合已收尾，旧号不再参与排队；本回合只回复转线结果并结束，不要在本回合开始任务；到号时插件会自动发【排号叫号·到号】消息叫醒目标会话继续。`
            } catch (error) {
              return '转线失败：' + String(error?.message || error)
            }
          },
        }),
      'dsh-queue:tool:queue_transfer',
    )
  } catch (error) {
    paths.appendLog('register queue_transfer failed: ' + String(error?.message || error))
  }

  try {
    ctx.effect(
      () =>
        ctx.tools.register({
          name: 'queue_discharge',
          description:
            '出院：仅住院号（B 号）可用，表示该住院任务已完成。用户说“出院 / 办出院 / 住院号出院”时调用。把住院号记为 outcome=discharged、释放住院坐诊位并继续叫下一个住院号；等待中的 B 号也可直接出院作废。门诊号不能出院（返回 not_inpatient）。不影响门诊 A 线。',
          parameters: {
            type: 'object',
            properties: {
              ticket: { type: 'string', description: '要办出院的住院号（可选，默认当前会话的号），如 B002' },
            },
            additionalProperties: false,
          },
          output: textOutput('string'),
          async execute(args, exec) {
            const sessionId = exec?.agent?.id
            const ticket = typeof args?.ticket === 'string' && args.ticket.trim() !== '' ? args.ticket.trim() : null
            try {
              const r = await service.discharge({ sessionId, ticket })
              if (r.ok !== true) return `出院失败：${r.message}`
              return `已出院：${r.ticket}（住院 B 线）标记为已完成（discharged），住院坐诊位已释放${r.wasActive ? '并已收尾该运行回合' : ''}。${r.nextTicket ? `住院线下一个等待号：${r.nextTicket}。` : '住院线当前没有等待号。'}`
            } catch (error) {
              return '出院失败：' + String(error?.message || error)
            }
          },
        }),
      'dsh-queue:tool:queue_discharge',
    )
  } catch (error) {
    paths.appendLog('register queue_discharge failed: ' + String(error?.message || error))
  }

  try {
    ctx.effect(
      () =>
        ctx.tools.register({
          name: 'queue_config',
          description:
            '查看或修改“排号叫号”设置（实时保存）。不传任何字段 = 查看当前设置与当前推送目标；传入字段 = 修改。可改：enabled 总开关、doctor_count 门诊坐诊位/同时可运行的 A 号数（正整数，默认 1；设为 N 即最多 N 个 A 号同时运行，有空位补位，满员时更高档位新号按抢占开关抢占最低档运行号；必须为正整数，0/负数/小数会被拒绝）、inpatient_doctor_count 住院坐诊位/同时可运行的 B 号数（正整数，默认 1；与门诊独立；B 满员时高等级可抢占低等级，同级不抢）、notify_enabled 叫号推送开关、notify_triggers 各类通知（enqueued/near/called/green/priority/paused/done/error 布尔值）、near_threshold 提前几位提醒（0 关）、preempt_on_green 绿通是否抢占较低档位当前运行号、preempt_on_priority 高等级号/优先插队是否抢占较低档位运行号、freeze_waiting 是否冻结等待中的会话、target_account_ids 推送账号 ID 列表（空=沿用回合通知的推送对象）、dry_run 只演练不真发、auto_recover 任务异常中断后是否自动重新挂号续跑、auto_new_session_on_overflow 上下文/输出太长中断时是否在原工作区新建会话接替续跑、auto_recover_max_attempts 同一条任务链最多自动续跑几次、auto_recover_delay_ms 自动续跑前等待毫秒数。进入挂号系统的会话一律无人值守，无需开启（没有关闭开关）。',
          parameters: {
            type: 'object',
            properties: {
              enabled: { type: 'boolean', description: '排号叫号总开关' },
              doctor_count: { type: 'integer', minimum: 1, description: '坐诊位数量：同时可运行（坐诊）的号数，正整数，默认 1（1 = 原来的单窗口串行）；不设业务上限' },
              inpatient_doctor_count: { type: 'integer', minimum: 1, description: '住院坐诊位数量：同时可运行的住院 B 号数，正整数，默认 1，与门诊 doctor_count 相互独立；不设业务上限' },
              notify_enabled: { type: 'boolean', description: '“排号叫号”推送总开关' },
              notify_triggers: {
                type: 'object',
                description: '各类通知开关：enqueued/near/called/green/priority/paused/done/error（布尔值，只传要改的）',
                additionalProperties: { type: 'boolean' },
              },
              near_threshold: { type: 'number', description: '“即将到号”提前提醒阈值：前面剩几位时提醒（0 = 关闭）' },
              preempt_on_green: { type: 'boolean', description: '绿通是否抢占当前运行号（暂挂后恢复）' },
              preempt_on_priority: { type: 'boolean', description: '高等级号/优先插队是否抢占较低档位运行号（暂挂后恢复；不抢占同档或更高档号）' },
              freeze_waiting: { type: 'boolean', description: '等待中的会话是否冻结（不允许提前跑）' },
              target_account_ids: { type: 'array', items: { type: 'string' }, description: '推送账号 ID 列表；空数组 = 沿用回合通知的目标' },
              dry_run: { type: 'boolean', description: '通知只演练不真发' },
              auto_recover: { type: 'boolean', description: '任务异常中断后是否自动重新挂号续跑（默认开）' },
              auto_new_session_on_overflow: { type: 'boolean', description: '上下文/输出太长中断时是否在原工作区新建会话接替续跑（默认开）' },
              auto_recover_max_attempts: { type: 'number', description: '同一条任务链最多自动续跑几次（0 = 关闭自动续跑，默认 3）' },
              auto_recover_delay_ms: { type: 'number', description: '自动续跑前等待的毫秒数（默认 3000）' },
            },
            additionalProperties: false,
          },
          output: textOutput('string'),
          async execute(args) {
            try {
              const patch = {}
              if (typeof args?.enabled === 'boolean') patch.enabled = args.enabled
              if (args?.doctor_count !== undefined) {
                const n = paths.normalizeDoctorCount(args.doctor_count, null)
                if (n === null) throw new Error('doctor_count 必须是正整数（≥1），已拒绝修改')
                patch.doctorCount = n
              }
              if (args?.inpatient_doctor_count !== undefined) {
                const n = paths.normalizeDoctorCount(args.inpatient_doctor_count, null)
                if (n === null) throw new Error('inpatient_doctor_count 必须是正整数（≥1），已拒绝修改')
                patch.inpatientDoctorCount = n
              }
              if (typeof args?.notify_enabled === 'boolean') patch.notifyEnabled = args.notify_enabled
              if (args?.notify_triggers && typeof args.notify_triggers === 'object') {
                const triggers = {}
                for (const key of paths.NOTIFY_TRIGGER_KEYS) {
                  if (typeof args.notify_triggers[key] === 'boolean') triggers[key] = args.notify_triggers[key]
                }
                if (Object.keys(triggers).length > 0) patch.notifyTriggers = triggers
              }
              if (args?.near_threshold !== undefined) patch.nearThreshold = args.near_threshold
              if (typeof args?.preempt_on_green === 'boolean') patch.preemptOnGreen = args.preempt_on_green
              if (typeof args?.preempt_on_priority === 'boolean') patch.preemptOnPriority = args.preempt_on_priority
              if (typeof args?.freeze_waiting === 'boolean') patch.freezeWaiting = args.freeze_waiting
              if (Array.isArray(args?.target_account_ids)) patch.targetAccountIds = args.target_account_ids
              if (typeof args?.dry_run === 'boolean') patch.dryRun = args.dry_run
              if (typeof args?.auto_recover === 'boolean') patch.autoRecover = args.auto_recover
              if (typeof args?.auto_new_session_on_overflow === 'boolean') patch.autoNewSessionOnOverflow = args.auto_new_session_on_overflow
              if (args?.auto_recover_max_attempts !== undefined) patch.autoRecoverMaxAttempts = args.auto_recover_max_attempts
              if (args?.auto_recover_delay_ms !== undefined) patch.autoRecoverDelayMs = args.auto_recover_delay_ms
              if (Object.keys(patch).length > 0) await service.updateConfig(patch)
              const cfg = service.getConfig()
              const lines = []
              lines.push(`排号叫号设置（已保存到 ${paths.CONFIG_PATH}）：`)
              lines.push(`- 总开关 enabled：${cfg.enabled ? '开' : '关'}`)
              lines.push(`- 坐诊位 doctorCount：${cfg.doctorCount}（同时最多 ${cfg.doctorCount} 个号在运行；默认 1）`)
              lines.push(`- 住院坐诊位 inpatientDoctorCount：${cfg.inpatientDoctorCount}（同时最多 ${cfg.inpatientDoctorCount} 个住院号在运行；默认 1）`)
              lines.push(`- 叫号推送 notifyEnabled：${cfg.notifyEnabled ? '开' : '关'}${cfg.dryRun ? '（dryRun 只演练）' : ''}`)
              const on = paths.NOTIFY_TRIGGER_KEYS.filter((k) => cfg.notifyTriggers[k] === true).map((k) => `${k}(${paths.NOTIFY_TRIGGER_LABELS[k]})`)
              const off = paths.NOTIFY_TRIGGER_KEYS.filter((k) => cfg.notifyTriggers[k] !== true)
              lines.push(`- 通知触发：开 ${on.length ? on.join('、') : '无'}；关 ${off.length ? off.join('、') : '无'}`)
              lines.push(`- 提前提醒阈值 nearThreshold：前面剩 ${cfg.nearThreshold} 位（0=关）`)
              lines.push(`- 绿通抢占 preemptOnGreen：${cfg.preemptOnGreen ? '开' : '关'}；高等级/优先插队抢占较低档位 preemptOnPriority：${cfg.preemptOnPriority ? '开' : '关'}；冻结等待会话 freezeWaiting：${cfg.freezeWaiting ? '开' : '关'}`)
              lines.push('- 无人值守：进入挂号系统的会话一律开启（遇到提问按推荐/最稳妥方案自动回答，没有关闭开关）')
              lines.push(`- 自动续跑 autoRecover：${cfg.autoRecover ? '开' : '关'}（最多 ${cfg.autoRecoverMaxAttempts} 次，延迟 ${cfg.autoRecoverDelayMs} ms）；太长类中断新建会话续跑 autoNewSessionOnOverflow：${cfg.autoNewSessionOnOverflow ? '开' : '关'}`)
              lines.push(`- 推送目标 targetAccountIds：${cfg.targetAccountIds.length ? cfg.targetAccountIds.join(', ') : '（空，沿用回合通知 dsh-turn-notify 的推送对象）'}`)
              try {
                const resolved = await resolveTargets(cfg)
                lines.push(`  当前解析到 ${resolved.targets.length} 个可用推送账号（来源 ${resolved.from}）${resolved.missing.length ? `，${resolved.missing.length} 个不可用` : ''}`)
              } catch (error) {
                lines.push('  推送目标解析失败：' + String(error?.message || error))
              }
              return lines.join('\n')
            } catch (error) {
              return '修改排号叫号设置失败：' + String(error?.message || error)
            }
          },
        }),
      'dsh-queue:tool:queue_config',
    )
  } catch (error) {
    paths.appendLog('register queue_config failed: ' + String(error?.message || error))
  }

  // ── web API ────────────────────────────────────────────────────────
  try {
    ctx.effect(
      () =>
        ctx.webServer.register({
          kind: 'prefix',
          path: API_PREFIX,
          handler: async (req, res) => {
            try {
              const method = String(req?.method || 'GET').toUpperCase()
              let sub = '/'
              try {
                const u = new URL(String(req?.url || '/'), 'http://127.0.0.1')
                sub = u.pathname
                if (sub.startsWith(API_PREFIX)) sub = sub.slice(API_PREFIX.length)
                sub = sub.replace(/\/+$/, '') || '/'
              } catch {
                sub = '/'
              }

              if (method === 'GET' && (sub === '/state' || sub === '/snapshot')) {
                return sendJson(res, 200, { ok: true, ...service.snapshot(), config: configSummary(service.getConfig()) })
              }
              if (method === 'GET' && sub === '/config') {
                return sendJson(res, 200, { ok: true, config: configSummary(service.getConfig()), triggerKeys: paths.NOTIFY_TRIGGER_KEYS, triggerLabels: paths.NOTIFY_TRIGGER_LABELS, paths: { dataDir: paths.DATA_DIR, configPath: paths.CONFIG_PATH, statePath: paths.STATE_PATH } })
              }
              if (method === 'POST' && sub === '/config') {
                let body
                try {
                  body = await readJsonBody(req)
                } catch (error) {
                  return sendJson(res, 400, { ok: false, error: '请求体不是合法 JSON：' + String(error?.message || error) })
                }
                if (!body || typeof body !== 'object' || Array.isArray(body)) return sendJson(res, 400, { ok: false, error: '请求体必须是 JSON 对象' })
                const patch = {}
                if (typeof body.enabled === 'boolean') patch.enabled = body.enabled
                if (body.doctorCount !== undefined) {
                  const n = paths.normalizeDoctorCount(body.doctorCount, null)
                  if (n === null) return sendJson(res, 400, { ok: false, error: 'doctorCount 必须是正整数（≥1）' })
                  patch.doctorCount = n
                }
                if (body.inpatientDoctorCount !== undefined) {
                  const n = paths.normalizeDoctorCount(body.inpatientDoctorCount, null)
                  if (n === null) return sendJson(res, 400, { ok: false, error: 'inpatientDoctorCount 必须是正整数（≥1）' })
                  patch.inpatientDoctorCount = n
                }
                if (typeof body.notifyEnabled === 'boolean') patch.notifyEnabled = body.notifyEnabled
                if (Array.isArray(body.targetAccountIds)) patch.targetAccountIds = body.targetAccountIds
                if (body.notifyTriggers && typeof body.notifyTriggers === 'object') patch.notifyTriggers = body.notifyTriggers
                if (body.nearThreshold !== undefined) patch.nearThreshold = body.nearThreshold
                if (typeof body.preemptOnGreen === 'boolean') patch.preemptOnGreen = body.preemptOnGreen
                if (typeof body.preemptOnPriority === 'boolean') patch.preemptOnPriority = body.preemptOnPriority
                if (typeof body.freezeWaiting === 'boolean') patch.freezeWaiting = body.freezeWaiting
                if (body.settleDelayMs !== undefined) patch.settleDelayMs = body.settleDelayMs
                if (body.avgDefaultSeconds !== undefined) patch.avgDefaultSeconds = body.avgDefaultSeconds
                if (typeof body.dryRun === 'boolean') patch.dryRun = body.dryRun
                if (typeof body.autoRecover === 'boolean') patch.autoRecover = body.autoRecover
                if (typeof body.autoNewSessionOnOverflow === 'boolean') patch.autoNewSessionOnOverflow = body.autoNewSessionOnOverflow
                if (body.autoRecoverMaxAttempts !== undefined) patch.autoRecoverMaxAttempts = body.autoRecoverMaxAttempts
                if (body.autoRecoverDelayMs !== undefined) patch.autoRecoverDelayMs = body.autoRecoverDelayMs
                const next = await service.updateConfig(patch)
                return sendJson(res, 200, { ok: true, config: configSummary(next) })
              }
              if (method === 'GET' && sub === '/accounts') {
                const listed = await listAccounts()
                if (listed.ok !== true) return sendJson(res, 200, { ok: false, accounts: [], error: listed.error })
                const accounts = listed.list.map((a) => ({ id: a.id, name: a.name, channel: a.channel, usable: a.usable !== false, groupLabel: a.groupLabel ?? '' }))
                return sendJson(res, 200, { ok: true, accounts })
              }
              if (method === 'POST' && sub === '/test-notify') {
                const cfg = service.getConfig()
                const result = await sendTest(cfg)
                return sendJson(res, 200, { ok: result.ok === true, ...result })
              }
              if (method === 'POST' && sub === '/cancel') {
                let body
                try {
                  body = await readJsonBody(req)
                } catch {
                  body = {}
                }
                const ticket = typeof body?.ticket === 'string' && body.ticket.trim() !== '' ? body.ticket.trim() : null
                const result = await service.cancel(ticket !== null ? { ticket } : { sessionId: String(body?.sessionId ?? '') })
                return sendJson(res, 200, result)
              }
              if (method === 'POST' && (sub === '/stop' || sub === '/resume')) {
                const result = sub === '/stop' ? await service.stop() : await service.resume()
                if (result.ok !== true) return sendJson(res, 200, { ...result, error: result.message })
                return sendJson(res, 200, result)
              }
              if (method === 'POST' && sub === '/temp-call') {
                let body
                try {
                  body = await readJsonBody(req)
                } catch {
                  return sendJson(res, 400, { ok: false, error: '请求体不是有效的 JSON' })
                }
                if (!body || typeof body !== 'object' || Array.isArray(body)) return sendJson(res, 400, { ok: false, error: '请求体必须是 JSON 对象' })
                const result = await service.tempCall({
                  ticket: body?.ticket === undefined || body?.ticket === null ? null : String(body.ticket),
                  sessionId: body?.sessionId === undefined || body?.sessionId === null ? null : String(body.sessionId),
                })
                if (result.ok !== true) return sendJson(res, 200, { ...result, error: result.message })
                return sendJson(res, 200, result)
              }
              if (method === 'POST' && (sub === '/reschedule' || sub === '/discharge' || sub === '/reenroll')) {
                let body
                try {
                  body = await readJsonBody(req)
                } catch {
                  return sendJson(res, 400, { ok: false, error: '请求体不是有效的 JSON' })
                }
                if (!body || typeof body !== 'object' || Array.isArray(body)) return sendJson(res, 400, { ok: false, error: '请求体必须是 JSON 对象' })
                const optionalText = (v) => (v === undefined || v === null || v === '' ? undefined : String(v))
                let result
                if (sub === '/reschedule') {
                  result = await service.reschedule({
                    ticket: optionalText(body?.ticket) ?? null,
                    sessionId: optionalText(body?.sessionId) ?? null,
                    summary: body?.summary === undefined || body?.summary === null ? '' : String(body.summary),
                  })
                } else if (sub === '/discharge') {
                  result = await service.discharge({
                    ticket: optionalText(body?.ticket) ?? null,
                    sessionId: optionalText(body?.sessionId) ?? null,
                  })
                } else {
                  result = await service.reenroll({
                    sessionId: optionalText(body?.sessionId) ?? '',
                    summary: body?.summary === undefined || body?.summary === null ? '' : String(body.summary),
                  })
                }
                if (result.ok !== true) return sendJson(res, 200, { ...result, error: result.message })
                return sendJson(res, 200, result)
              }
              if (method === 'POST' && sub === '/renumber') {
                let body
                try {
                  body = await readJsonBody(req)
                } catch {
                  return sendJson(res, 400, { ok: false, error: '请求体不是有效的 JSON' })
                }
                const result = await service.renumber({
                  ticket: body?.ticket === undefined || body?.ticket === null ? null : String(body.ticket),
                  to: body?.to === undefined || body?.to === null ? null : String(body.to),
                })
                if (result.ok !== true) return sendJson(res, 200, { ...result, error: result.message })
                return sendJson(res, 200, result)
              }
              if (method === 'POST' && (sub === '/enroll' || sub === '/update')) {
                let body
                try {
                  body = await readJsonBody(req)
                } catch {
                  return sendJson(res, 400, { ok: false, error: '请求体不是有效的 JSON' })
                }
                if (!body || typeof body !== 'object' || Array.isArray(body)) return sendJson(res, 400, { ok: false, error: '请求体必须是 JSON 对象' })
                const optionalText = (v) => (v === undefined || v === null || v === '' ? undefined : String(v))
                let result
                if (sub === '/enroll') {
                  result = await service.enroll({
                    sessionId: body?.sessionId === undefined || body?.sessionId === null ? '' : String(body.sessionId),
                    summary: body?.summary === undefined || body?.summary === null ? '' : String(body.summary),
                    line: optionalText(body?.line),
                    priority: optionalText(body?.priority),
                    grade: optionalText(body?.grade),
                  })
                } else {
                  result = await service.change({
                    ticket: body?.ticket === undefined || body?.ticket === null ? null : String(body.ticket),
                    sessionId: body?.sessionId === undefined || body?.sessionId === null ? null : String(body.sessionId),
                    line: optionalText(body?.line),
                    priority: optionalText(body?.priority),
                    grade: optionalText(body?.grade),
                    summary: body?.summary === undefined || body?.summary === null ? '' : String(body.summary),
                  })
                }
                if (result.ok !== true) return sendJson(res, 200, { ...result, error: result.message })
                return sendJson(res, 200, result)
              }
              if (method === 'POST' && (sub === '/hold' || sub === '/unhold' || sub === '/advance' || sub === '/continue-new')) {
                let body
                try {
                  body = await readJsonBody(req)
                } catch {
                  return sendJson(res, 400, { ok: false, error: '请求体不是有效的 JSON' })
                }
                if (!body || typeof body !== 'object' || Array.isArray(body)) return sendJson(res, 400, { ok: false, error: '请求体必须是 JSON 对象' })
                const payload = {
                  ticket: body?.ticket === undefined || body?.ticket === null || body?.ticket === '' ? null : String(body.ticket),
                  sessionId: body?.sessionId === undefined || body?.sessionId === null || body?.sessionId === '' ? null : String(body.sessionId),
                }
                let result
                if (sub === '/hold') result = await service.hold(payload)
                else if (sub === '/unhold') result = await service.unhold(payload)
                else if (sub === '/advance') result = await service.advance(payload)
                else result = await service.continueNew(payload)
                if (result.ok !== true) return sendJson(res, 200, { ...result, error: result.message })
                return sendJson(res, 200, result)
              }
              if (method === 'GET' && sub === '/status') {
                return sendJson(res, 200, { ok: true, status: service.renderStatus() })
              }
              return sendJson(res, 404, { ok: false, error: '未知接口：' + sub })
            } catch (error) {
              try {
                return sendJson(res, 500, { ok: false, error: String(error?.message || error) })
              } catch {
                /* 响应可能已结束 */
              }
            }
          },
        }),
      'dsh-queue:web',
    )
  } catch (error) {
    paths.appendLog('register web api failed: ' + String(error?.message || error))
  }

  // ── 生命周期 ────────────────────────────────────────────────────────
  try {
    ctx.effect(() => () => {
      try {
        service.dispose()
      } catch {
        /* ignore */
      }
    }, 'dsh-queue:service')
  } catch {
    /* ignore */
  }

  // 注意（2027-01-02 修复）：Cordis 0.4.1 会把 apply 的返回值当作 effect 处理，
  // 返回普通对象（service）会抛 "Invalid effect" 导致整个插件 fiber 加载失败。
  // 服务实例只在本函数内使用，无需通过返回值暴露，故不再 return。
}
