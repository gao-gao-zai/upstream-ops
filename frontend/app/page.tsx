import { Can } from '@/components/auth/can'
import { BalanceOverview } from '@/components/monitor/balance-overview'
import { BottomPanels } from '@/components/monitor/bottom-panels'
import {
  AlertFeed,
  UpstreamAnnouncements,
} from '@/components/monitor/bottom-panels'
import { ChannelCards } from '@/components/monitor/channel-cards'
import { DownstreamStatus } from '@/components/monitor/downstream-status'
import { KpiRow } from '@/components/monitor/kpi-row'
import { MultiplierChanges } from '@/components/monitor/multiplier-changes'
import { useAuth } from '@/lib/auth-context'

export default function Page() {
  const { authProvider, nativePartialScope } = useAuth()
  if (authProvider === 'newapi') {
    return (
      <>
        <>
            <Can perm='dashboard:read'>
              <KpiRow />
            </Can>
            {!nativePartialScope && <Can perm='downstream:read'>
              <DownstreamStatus />
            </Can>}
            <Can perm='dashboard:read'>
              <BalanceOverview />
            </Can>
            <Can perm='rates:read'>
              <MultiplierChanges />
            </Can>
        </>
        <Can perm='channels:read'>
          <ChannelCards />
        </Can>
        <div className='grid grid-cols-1 gap-3 lg:grid-cols-2'>
          {!nativePartialScope && (
            <Can perm='notifications:read'>
              <AlertFeed />
            </Can>
          )}
          <Can perm='logs:read'>
            <UpstreamAnnouncements />
          </Can>
        </div>
      </>
    )
  }
  return (
    <>
      <KpiRow />

      <DownstreamStatus />

      <div className='grid grid-cols-1 gap-3 lg:grid-cols-5'>
        <div className='lg:col-span-3'>
          <BalanceOverview />
        </div>
        <div className='lg:col-span-2'>
          <MultiplierChanges />
        </div>
      </div>

      <ChannelCards />

      <BottomPanels />
    </>
  )
}
