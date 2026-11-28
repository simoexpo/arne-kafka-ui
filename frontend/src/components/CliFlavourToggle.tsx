import { setCliFlavour, useCliFlavour } from '../lib/cliFlavour'

// Same visual family as TimeZoneToggle: one button, two halves, one lit.
// The halves name the spelling itself, since that is what the user sees in
// their own shell: `kafka-*` for a package or Confluent install, `kafka-*.sh`
// for the Apache tarball.
export function CliFlavourToggle() {
  const flavour = useCliFlavour()
  const half = (lit: boolean) =>
    `rounded-full px-2 py-[3px] font-mono ${
      lit ? 'bg-sky-100 font-medium text-sky-700 dark:bg-sky-500/20 dark:text-sky-300' : 'text-zinc-400 dark:text-zinc-600'
    }`
  return (
    <button
      type="button"
      data-testid="cli-flavour-toggle"
      aria-label="toggle the .sh suffix of kafka-cli tools"
      data-mode={flavour}
      className="flex items-center gap-1 rounded-full border border-zinc-300 p-1 text-xs dark:border-zinc-700"
      onClick={() => setCliFlavour(flavour === 'bare' ? 'sh' : 'bare')}
    >
      <span title="package or Confluent install" className={half(flavour === 'bare')}>kafka-*</span>
      <span title="Apache tarball install" className={half(flavour === 'sh')}>kafka-*.sh</span>
    </button>
  )
}
