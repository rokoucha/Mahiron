import { describe, expect, it } from 'vitest'
import type { Service } from '../api'
import {
  channelKey,
  channelLabel,
  compareChannelTypes,
  epgServiceGroupKey,
  epgServiceUnitKey,
  isStableEpgService,
  isTerrestrialService,
  isVisibleService,
  serviceChannelLabel,
  serviceKey,
} from './service'

const service = (overrides: Partial<Service>): Service => ({
  id: 1,
  serviceId: 10,
  networkId: 1,
  name: 'svc',
  type: 1,
  ...overrides,
})

describe('isVisibleService', () => {
  it('is true for digital TV (0x01) and IPTV (0xad) service types', () => {
    expect(isVisibleService(service({ type: 0x01 }))).toBe(true)
    expect(isVisibleService(service({ type: 0xad }))).toBe(true)
  })

  it('is false for other service types', () => {
    expect(isVisibleService(service({ type: 0x02 }))).toBe(false)
  })
})

describe('isTerrestrialService', () => {
  it('is true only for terrestrial network IDs', () => {
    expect(isTerrestrialService({ networkId: 0x7fe0 })).toBe(true)
    for (const networkId of [0x0004, 0x000b, 0xfffe]) {
      expect(isTerrestrialService({ networkId })).toBe(false)
    }
  })
})

describe('isStableEpgService', () => {
  it('requires epgReady and a non-false eitScheduleFlag', () => {
    expect(
      isStableEpgService(service({ epgReady: true, eitScheduleFlag: true })),
    ).toBe(true)
    expect(isStableEpgService(service({ epgReady: true }))).toBe(true)
    expect(
      isStableEpgService(service({ epgReady: true, eitScheduleFlag: false })),
    ).toBe(false)
    expect(isStableEpgService(service({ epgReady: false }))).toBe(false)
  })
})

describe('channelLabel', () => {
  it('joins type and channel when both are present', () => {
    expect(channelLabel('GR', '27')).toBe('GR 27')
  })

  it('returns - when either is missing', () => {
    expect(channelLabel(undefined, '27')).toBe('-')
    expect(channelLabel('GR', undefined)).toBe('-')
  })
})

describe('serviceChannelLabel', () => {
  it('shows the remote control key of terrestrial services', () => {
    const svc = service({
      networkId: 0x7fe0,
      serviceId: 1024,
      channel: { type: 'GR', channel: '27' },
    })
    expect(serviceChannelLabel({ ...svc, remoteControlKeyId: 1 })).toBe(
      'GR 1 27',
    )
    expect(serviceChannelLabel({ ...svc, remoteControlKeyId: 0 })).toBe('GR 27')
  })

  it('shows the three-digit service ID of other services', () => {
    expect(
      serviceChannelLabel(
        service({
          networkId: 0x000b,
          serviceId: 141,
          remoteControlKeyId: 4,
          channel: { type: 'BS4K', channel: '45170' },
        }),
      ),
    ).toBe('BS4K 141 45170')
    expect(
      serviceChannelLabel(
        service({
          networkId: 6,
          serviceId: 55,
          channel: { type: 'CS', channel: 'CS8' },
        }),
      ),
    ).toBe('CS 055 CS8')
  })

  it('falls back to the network and service IDs without a channel', () => {
    expect(serviceChannelLabel(service({ networkId: 4 }))).toBe('4/10')
  })
})

describe('serviceKey / epgServiceUnitKey', () => {
  it('prefers the numeric service id when present', () => {
    expect(epgServiceUnitKey(service({ id: 42 }))).toBe('service-id:42')
  })

  it('falls back to transport stream id, then network/service id', () => {
    expect(
      epgServiceUnitKey({
        id: undefined as unknown as number,
        networkId: 1,
        serviceId: 10,
        transportStreamId: 5,
      }),
    ).toBe('service:1:5:10')
    expect(
      epgServiceUnitKey({
        id: undefined as unknown as number,
        networkId: 1,
        serviceId: 10,
      }),
    ).toBe(serviceKey({ networkId: 1, serviceId: 10 }))
  })
})

describe('epgServiceGroupKey', () => {
  it('groups terrestrial services by channel/network/TSID/remote-control-key', () => {
    const svc = service({
      networkId: 32736,
      remoteControlKeyId: 5,
      transportStreamId: 32736,
      channel: { type: 'GR', channel: '27' },
    })
    expect(epgServiceGroupKey(svc)).toBe('terrestrial:5:GR:27:32736:32736')
  })

  it('groups BS services of a transport stream by blocks of ten service IDs', () => {
    const bs = (serviceId: number, transportStreamId = 16592) =>
      epgServiceGroupKey(
        service({ id: serviceId, networkId: 4, serviceId, transportStreamId }),
      )
    expect(bs(142)).toBe(bs(141))
    expect(bs(151)).not.toBe(bs(141))
    expect(bs(192, 17488)).not.toBe(bs(191, 16432))
  })

  it('falls back to the unit key for other services', () => {
    for (const networkId of [1, 0x0007, 0x000b]) {
      const svc = service({ id: 7, networkId, transportStreamId: 1 })
      expect(epgServiceGroupKey(svc)).toBe(epgServiceUnitKey(svc))
    }
  })
})

describe('channelKey', () => {
  it('returns empty string when type or channel is missing', () => {
    expect(channelKey(undefined)).toBe('')
    expect(channelKey({ type: '', channel: '27' })).toBe('')
  })

  it('builds a composite key otherwise', () => {
    expect(channelKey({ type: 'GR', channel: '27' })).toBe('channel:GR:27')
  })
})

describe('compareChannelTypes', () => {
  it('puts GR, BS, CS and SKY before other types', () => {
    expect(
      ['CATV', 'SKY', 'BS4K', 'CS', 'GR', 'BS'].sort(compareChannelTypes),
    ).toEqual(['GR', 'BS', 'CS', 'SKY', 'BS4K', 'CATV'])
  })
})
