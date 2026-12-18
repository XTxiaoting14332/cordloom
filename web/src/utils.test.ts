import { describe, expect, it } from 'vitest'
import { isNewerVersion } from './utils'

describe('isNewerVersion', () => {
  it('detects newer stable releases', () => {
    expect(isNewerVersion('v0.4.1', 'v0.4.0')).toBe(true)
    expect(isNewerVersion('0.4.1', 'v0.4.0')).toBe(true)
    expect(isNewerVersion('v0.10.0', 'v0.9.9')).toBe(true)
    expect(isNewerVersion('v1.0.0', 'v0.99.99')).toBe(true)
    expect(isNewerVersion('v0.4.1+build.7', 'v0.4.0')).toBe(true)
  })

  it('rejects equal, older, and unparseable versions', () => {
    expect(isNewerVersion('v0.4.0', 'v0.4.0')).toBe(false)
    expect(isNewerVersion('v0.3.9', 'v0.4.0')).toBe(false)
    expect(isNewerVersion('nightly', 'v0.4.0')).toBe(false)
    expect(isNewerVersion('v0.4', 'v0.4.0')).toBe(false)
    expect(isNewerVersion('v0.4.0', 'dev')).toBe(false)
  })

  it('rejects pre-release candidates like the backend', () => {
    expect(isNewerVersion('v0.4.1-rc.1', 'v0.4.0')).toBe(false)
    expect(isNewerVersion('v0.4.1-alpha', 'v0.4.0')).toBe(false)
  })
})
