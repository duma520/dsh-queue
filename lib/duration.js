/**
 * lib/duration.js —— 预计等待 / 平均耗时等「秒级时长」的人性化显示（纯函数，便于测试）。
 *
 * 规则：
 *   - 非正数 / 非法值 → 「不到 1 分钟」
 *   - 不足 1 分钟      → 「约 N 秒」
 *   - 1 分钟及以上     → 按 年(365 天) / 月(30 天) / 天 / 小时 / 分钟 从大到小依次显示所有非零单位，
 *                        例如「约 1 年 2 个月 5 天 3 小时 4 分钟」。不足 1 分钟的零头按四舍五入并入分钟。
 */

const YEAR_MINUTES = 365 * 24 * 60
const MONTH_MINUTES = 30 * 24 * 60
const DAY_MINUTES = 24 * 60
const HOUR_MINUTES = 60

/** 把秒数格式化为「约 …」形式的人性化时长。 */
export function formatDuration(seconds) {
  if (!Number.isFinite(seconds) || seconds <= 0) return '不到 1 分钟'
  const totalMinutes = Math.round(seconds / 60)
  if (totalMinutes < 1) return '约 ' + Math.max(1, Math.round(seconds)) + ' 秒'
  let rest = totalMinutes
  const parts = []
  const push = (size, unit) => {
    const n = Math.floor(rest / size)
    if (n > 0) {
      parts.push(n + ' ' + unit)
      rest -= n * size
    }
  }
  push(YEAR_MINUTES, '年')
  push(MONTH_MINUTES, '个月')
  push(DAY_MINUTES, '天')
  push(HOUR_MINUTES, '小时')
  if (rest > 0) parts.push(rest + ' 分钟')
  return '约 ' + parts.join(' ')
}

/** 不带「约」前缀的纯时长文本（用于「平均每个号 …」这类不需要约数的场合）。 */
export function formatDurationPlain(seconds) {
  const text = formatDuration(seconds)
  return text.startsWith('约 ') ? text.slice(2) : text
}
