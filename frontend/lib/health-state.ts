import type { HealthState } from '@/lib/api-types'

export const stateText: Record<HealthState, string> = {
  healthy: '健康',
  degraded: '降级',
  open: '故障',
  half_open: '恢复观察',
  unknown: '未知',
  manual_off: '未监控',
}

export function stateClass(state: HealthState) {
  if (state === 'healthy') return 'border-success/30 bg-success/10 text-success'
  if (state === 'degraded' || state === 'half_open') {
    return 'border-warning/30 bg-warning/10 text-warning'
  }
  if (state === 'open') return 'border-danger/30 bg-danger/10 text-danger'
  return 'border-border bg-muted text-muted-foreground'
}
