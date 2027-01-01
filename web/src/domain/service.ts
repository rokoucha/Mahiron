import type { Channel, Service } from '../api'

export function isVisibleService(service: Service) {
  return service.type === 0x01 || service.type === 0xad
}

export function openServiceMetricValue(
  openServiceCount: number,
  hasServiceData: boolean,
  visibleServiceCount: number,
) {
  return `${openServiceCount}/${hasServiceData ? visibleServiceCount : '-'}`
}

export function isTerrestrialService(service: Pick<Service, 'networkId'>) {
  // ARIB TR-B14 terrestrial network IDs
  return service.networkId >= 0x7800 && service.networkId <= 0x7fef
}

export function isStableEpgService(service: Service) {
  return service.eitScheduleFlag !== false && service.epgReady === true
}

const channelTypeOrder = ['GR', 'BS', 'CS', 'SKY']

// Same order as the server lists services in: known types, then alphabetical.
export function compareChannelTypes(a: string, b: string) {
  const rank = (type: string) => {
    const index = channelTypeOrder.indexOf(type)
    return index < 0 ? channelTypeOrder.length : index
  }
  return rank(a) - rank(b) || (a < b ? -1 : a > b ? 1 : 0)
}

export function channelLabel(type?: string, channel?: string) {
  return type && channel ? `${type} ${channel}` : '-'
}

// Names a service as "<type> <channel number> <channel>". The number is the
// remote control key for terrestrial services and the three-digit service ID
// for the others.
export function serviceChannelLabel(service: Service) {
  if (!service.channel) return `${service.networkId}/${service.serviceId}`
  const number = isTerrestrialService(service)
    ? service.remoteControlKeyId
    : String(service.serviceId).padStart(3, '0')
  return [service.channel.type, number, service.channel.channel]
    .filter(Boolean)
    .join(' ')
}

export function serviceKey(service: Pick<Service, 'networkId' | 'serviceId'>) {
  return `service:${service.networkId}:${service.serviceId}`
}

export function epgServiceUnitKey(
  service: Pick<
    Service,
    'id' | 'networkId' | 'serviceId' | 'transportStreamId'
  >,
) {
  if (service.id != null) {
    return `service-id:${service.id}`
  }
  if (service.transportStreamId != null) {
    return `service:${service.networkId}:${service.transportStreamId}:${service.serviceId}`
  }
  return serviceKey(service)
}

export function epgServiceGroupKey(service: Service) {
  const station = epgStationKey(service)
  if (station == null || service.transportStreamId == null) {
    return epgServiceUnitKey(service)
  }
  return [
    station,
    service.channel?.type ?? '',
    service.channel?.channel ?? '',
    service.networkId,
    service.transportStreamId,
  ].join(':')
}

// Names the station a service belongs to where its subchannels can be told
// from other stations in the same transport stream.
function epgStationKey(service: Service) {
  if (isTerrestrialService(service)) {
    return `terrestrial:${service.remoteControlKeyId ?? 0}`
  }
  // ARIB TR-B15 gives each BS service a block of ten service IDs (141-143).
  // CS packs unrelated channels into such a block, so it is left out.
  if (service.networkId === 0x0004) {
    return `bs:${Math.floor(service.serviceId / 10)}`
  }
  return null
}

export function channelKey(channel?: Pick<Channel, 'type' | 'channel'>) {
  if (!channel?.type || !channel.channel) return ''
  return `channel:${channel.type}:${channel.channel}`
}
