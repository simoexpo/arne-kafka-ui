export function Hint({ text }: { text: string }) {
  return (
    <span
      data-testid="hint"
      role="img"
      aria-label={text}
      title={text}
      className="ml-1 inline-flex h-3.5 w-3.5 shrink-0 cursor-help items-center justify-center rounded-full border border-zinc-300 align-middle font-sans text-[10px] font-normal leading-none text-zinc-500 before:content-['?'] dark:border-zinc-700 dark:text-zinc-400"
    />
  )
}
