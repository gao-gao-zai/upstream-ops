import type { DownstreamRemoteChannel } from './api-types'

// The backend projects only exact GroupRatio keys here, including explicit 0.
export function configuredChannelGroups(channel: DownstreamRemoteChannel): string[] {
  return Object.keys(channel.downstream_group_ratios ?? {})
}

export function invalidChannelGroups(channel: DownstreamRemoteChannel): string[] {
  const references = channel.groups ?? (channel.group ? [channel.group] : [])
  return [...new Set(references.filter((name) => !Object.hasOwn(channel.downstream_group_ratios ?? {}, name)))]
}
