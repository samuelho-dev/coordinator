import type { ExtensionAPI } from '@oh-my-pi/pi-coding-agent'
import { magicKeywordRanges } from '@oh-my-pi/pi-coding-agent/session/magic-keywords'
import { highlightCode } from '@oh-my-pi/pi-tui/text/highlight'
import { wrap } from '@oh-my-pi/pi-tui/text/width'
import { registerNative, type Host } from './native.ts'

export default function coordinator(host: ExtensionAPI) {
  registerNative(host as unknown as Host, 'omp', (text, highlighted, theme) => ({
    render: (width: number) => wrap(highlighted ? highlightCode(text, 'json', theme).join('\n') : text, width)
  }))
  let undo: (() => void) | undefined
  host.on('session_start', async (_event, ctx) => {
    if (!ctx.hasUI || ctx.mode !== 'tui') return
    // shortcut: composer highlight only, the keyword itself is handled in native.ts, upgrade if omp adds a keyword registry.
    undo?.()
    undo = ctx.ui.composer?.addDecorator((draft) => magicKeywordRanges(draft, ['coordinate']).map(({ from, to }) => ({ from, to, s: 'accent' })))
  })
}
