import { useSyncExternalStore } from 'react'
import type { CliFlavour } from './kafkaCli'

// Which spelling of the kafka-cli tools the user's install has, remembered
// across sessions like the time zone display. Same store shape as
// `timeDisplayMode`: localStorage is the only state, components subscribe.
const STORAGE_KEY = 'cliFlavour'

export function getCliFlavour(): CliFlavour {
  return localStorage.getItem(STORAGE_KEY) === 'sh' ? 'sh' : 'bare'
}

const listeners = new Set<() => void>()

export function setCliFlavour(flavour: CliFlavour): void {
  localStorage.setItem(STORAGE_KEY, flavour)
  listeners.forEach((fn) => fn())
}

function subscribe(onStoreChange: () => void): () => void {
  listeners.add(onStoreChange)
  return () => listeners.delete(onStoreChange)
}

export function useCliFlavour(): CliFlavour {
  return useSyncExternalStore(subscribe, getCliFlavour, () => 'bare')
}
