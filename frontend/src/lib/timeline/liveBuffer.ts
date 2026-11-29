import type { MessageOut } from '../../api/types'

export type LiveBuffer = {
  readonly cap: number
  readonly held: readonly MessageOut[]
  readonly received: number
  readonly overflowed: boolean
}

export function emptyLiveBuffer(cap: number): LiveBuffer {
  return { cap, held: [], received: 0, overflowed: false }
}

export function afterReceiving(buffer: LiveBuffer, message: MessageOut): LiveBuffer {
  const held = [...buffer.held, message]
  const overCap = held.length > buffer.cap
  return {
    cap: buffer.cap,
    held: overCap ? held.slice(1) : held,
    received: buffer.received + 1,
    overflowed: buffer.overflowed || overCap,
  }
}

export function droppedCount(buffer: LiveBuffer): number {
  return buffer.received - buffer.held.length
}

export function emptied(buffer: LiveBuffer): LiveBuffer {
  return emptyLiveBuffer(buffer.cap)
}

// The overflow flag survives: the messages were lost before the narrowing.
export function narrowedTo(buffer: LiveBuffer, keep: (message: MessageOut) => boolean): LiveBuffer {
  const held = buffer.held.filter(keep)
  return { ...buffer, held, received: held.length }
}
