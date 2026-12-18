import { Badge } from '@/components/ui/badge'
import type { HealthState } from '@/lib/api-types'
import { stateClass, stateText } from '@/lib/health-state'

export function StateBadge({ state }: { state: HealthState }) {
  return (
    <Badge variant='outline' className={stateClass(state)}>
      {stateText[state]}
    </Badge>
  )
}
