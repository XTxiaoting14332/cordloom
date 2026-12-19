import { Component, useMemo, useState, type ErrorInfo, type ReactNode } from 'react'
import * as Dialog from '@radix-ui/react-dialog'
import * as Popover from '@radix-ui/react-popover'
import * as Select from '@radix-ui/react-select'
import { Check, ChevronDown, Search, X } from 'lucide-react'
import type { ToastItem } from '../types'

const EMPTY_SENTINEL = '__AC_EMPTY__'

export class ErrorBoundary extends Component<{ children: ReactNode }, { error: Error | null }> {
  state: { error: Error | null } = { error: null }

  static getDerivedStateFromError(error: Error) {
    return { error }
  }

  componentDidCatch(error: Error, info: ErrorInfo) {
    console.error('WebUI ErrorBoundary caught:', error, info)
  }

  render() {
    if (this.state.error) {
      return (
        <div className="min-h-screen flex items-center justify-center p-6 bg-[#F7F8FA] dark:bg-[#0D0F12] text-[#1A1F36] dark:text-[#F1F3F6]">
          <div className="w-full max-w-md rounded-lg border border-rose-200 dark:border-rose-500/30 bg-white dark:bg-[#14171C] p-6 space-y-3.5">
            <div className="text-sm font-semibold text-rose-600 dark:text-rose-400">界面渲染异常</div>
            <pre className="text-xs font-mono whitespace-pre-wrap break-all text-[#4F5B76] dark:text-[#A3ADB9] bg-[#F3F5F8] dark:bg-[#0D0F12] p-3.5 rounded-md border border-[#E3E8EE] dark:border-[#262B34]">
              {this.state.error.message}
            </pre>
            <button
              type="button"
              onClick={() => location.reload()}
              className="h-9 px-4 rounded-md bg-[#5469D4] hover:bg-[#4356B8] text-white text-xs font-medium cursor-pointer transition-colors"
            >
              刷新页面
            </button>
          </div>
        </div>
      )
    }
    return this.props.children
  }
}

export type BadgeTone = 'neutral' | 'indigo' | 'emerald' | 'amber' | 'red' | 'sky'

const TONE_CLASSES: Record<BadgeTone, string> = {
  neutral:
    'border-[#E3E8EE] bg-[#F3F5F8] text-[#4F5B76] dark:border-[#2C333F] dark:bg-[#1A1E25] dark:text-[#A3ADB9]',
  indigo:
    'border-[#5469D4]/20 bg-[#5469D4]/[0.08] text-[#3F51B5] dark:border-[#7A8CF0]/25 dark:bg-[#7A8CF0]/[0.14] dark:text-[#A6B3F7]',
  emerald:
    'border-emerald-200/80 bg-emerald-50 text-emerald-700 dark:border-emerald-500/25 dark:bg-emerald-500/12 dark:text-emerald-300',
  amber:
    'border-amber-200/80 bg-amber-50 text-amber-800 dark:border-amber-500/25 dark:bg-amber-500/12 dark:text-amber-300',
  red: 'border-rose-200/80 bg-rose-50 text-rose-700 dark:border-rose-500/25 dark:bg-rose-500/12 dark:text-rose-300',
  sky: 'border-sky-200/80 bg-sky-50 text-sky-700 dark:border-sky-500/25 dark:bg-sky-500/12 dark:text-sky-300',
}

const DOT_CLASSES: Record<BadgeTone, string> = {
  neutral: 'bg-[#697386] dark:bg-[#768191]',
  indigo: 'bg-[#5469D4] dark:bg-[#7A8CF0]',
  emerald: 'bg-emerald-500',
  amber: 'bg-amber-500',
  red: 'bg-rose-500',
  sky: 'bg-sky-500',
}

export function Badge({
  children,
  tone = 'neutral',
  dot: _dot = false,
  pulse = false,
  className = '',
  title,
}: {
  children: ReactNode
  tone?: BadgeTone
  dot?: boolean
  pulse?: boolean
  className?: string
  title?: string
}) {
  void _dot
  return (
    <span
      title={title}
      className={`inline-flex items-center gap-1 rounded-[5px] px-1.5 h-[20px] text-[11px] font-medium border leading-none whitespace-nowrap ${TONE_CLASSES[tone]} ${className}`}
    >
      {pulse && <span className={`inline-flex rounded-full h-[5px] w-[5px] shrink-0 ${DOT_CLASSES[tone]}`} />}
      <span className="inline-flex items-center gap-1 leading-none">{children}</span>
    </span>
  )
}

export interface SelectOptionItem {
  value: string
  label: string
  meta?: string
  badge?: string
  disabled?: boolean
  group?: string
}

interface SelectFieldProps {
  value: string
  onValueChange: (value: string) => void
  options: SelectOptionItem[]
  placeholder?: string
  disabled?: boolean
}

export function SelectField({ value, onValueChange, options, placeholder = '请选择...', disabled }: SelectFieldProps) {
  const hasEmptyOption = options.some((o) => o.value === '')
  const internalVal = value === '' ? (hasEmptyOption ? EMPTY_SENTINEL : undefined) : value
  const selectedOpt = options.find((o) => o.value === value)

  const grouped = useMemo(() => {
    const groups: { name: string; items: SelectOptionItem[] }[] = []
    const byName = new Map<string, SelectOptionItem[]>()
    for (const opt of options) {
      const g = opt.group || ''
      let list = byName.get(g)
      if (!list) {
        list = []
        byName.set(g, list)
        groups.push({ name: g, items: list })
      }
      list.push(opt)
    }
    return groups
  }, [options])

  return (
    <Select.Root
      value={internalVal}
      onValueChange={(v) => onValueChange(v === EMPTY_SENTINEL ? '' : v)}
      disabled={disabled}
    >
      <Select.Trigger
        className="w-full h-9 px-3 rounded-md border border-[#D4DBE3] dark:border-[#323946] bg-white dark:bg-[#14171C] text-[13px] text-[#1A1F36] dark:text-[#F1F3F6] shadow-[0_1px_1px_rgba(16,24,40,0.03)] flex items-center justify-between gap-2 hover:border-[#B6C2CF] dark:hover:border-[#424B5C] focus:outline-none focus:border-[#5469D4] dark:focus:border-[#7A8CF0] focus:ring-2 focus:ring-[#5469D4]/15 disabled:opacity-50 cursor-pointer transition-colors"
      >
        <span className="flex items-center gap-2 min-w-0 flex-1 overflow-hidden text-left leading-none">
          <span className="truncate">{selectedOpt ? selectedOpt.label : placeholder}</span>
          {selectedOpt?.meta && (
            <span className="font-mono text-xs text-[#697386] dark:text-[#768191] truncate">{selectedOpt.meta}</span>
          )}
        </span>
        <Select.Icon className="shrink-0 text-[#697386] dark:text-[#768191]">
          <ChevronDown className="w-3.5 h-3.5" />
        </Select.Icon>
      </Select.Trigger>

      <Select.Portal>
        <Select.Content
          position="popper"
          sideOffset={6}
          collisionPadding={12}
          className="z-[70] min-w-[var(--radix-select-trigger-width)] max-w-[92vw] max-h-72 overflow-hidden rounded-lg border border-[#E3E8EE] dark:border-[#262B34] bg-white dark:bg-[#14171C] shadow-[0_8px_24px_rgba(16,24,40,0.12)]"
        >
          <Select.Viewport className="p-1 max-h-72 overflow-y-auto">
            {grouped.map((g, gi) => (
              <Select.Group key={g.name || `g-${gi}`}>
                {g.name && (
                  <Select.Label className="px-2.5 py-1.5 text-[11px] font-medium text-[#697386] dark:text-[#768191]">
                    {g.name}
                  </Select.Label>
                )}
                {g.items.map((o) => {
                  const itemVal = o.value === '' ? EMPTY_SENTINEL : o.value
                  return (
                    <Select.Item
                      key={itemVal}
                      value={itemVal}
                      disabled={o.disabled}
                      className="relative flex items-center justify-between gap-2 rounded-md px-2.5 py-1.5 text-[13px] text-[#4F5B76] dark:text-[#A3ADB9] outline-none select-none cursor-pointer data-[highlighted]:bg-[#5469D4]/[0.08] data-[highlighted]:text-[#1A1F36] dark:data-[highlighted]:bg-[#7A8CF0]/[0.14] dark:data-[highlighted]:text-[#F1F3F6] data-[state=checked]:font-medium data-[state=checked]:text-[#3F51B5] dark:data-[state=checked]:text-[#A6B3F7] data-[disabled]:opacity-40 data-[disabled]:pointer-events-none"
                    >
                      <span className="flex items-center gap-2 min-w-0 flex-1 leading-snug">
                        <Select.ItemText>{o.label}</Select.ItemText>
                        {o.meta && (
                          <span className="font-mono text-xs text-[#697386] dark:text-[#768191] truncate">{o.meta}</span>
                        )}
                        {o.badge && (
                          <span className="rounded-[4px] px-1.5 py-0.5 text-[10px] leading-none border border-[#E3E8EE] dark:border-[#2C333F] bg-[#F3F5F8] dark:bg-[#1A1E25] text-[#697386] dark:text-[#A3ADB9] shrink-0">
                            {o.badge}
                          </span>
                        )}
                      </span>
                      <Select.ItemIndicator className="shrink-0 text-[#5469D4] dark:text-[#7A8CF0]">
                        <Check className="w-3.5 h-3.5" />
                      </Select.ItemIndicator>
                    </Select.Item>
                  )
                })}
              </Select.Group>
            ))}
          </Select.Viewport>
        </Select.Content>
      </Select.Portal>
    </Select.Root>
  )
}

export interface ComboboxOption {
  value: string
  label: string
  meta?: string
  badge?: string
}

interface ComboboxFieldProps {
  value: string
  onValueChange: (value: string) => void
  options: ComboboxOption[]
  defaultOptionLabel?: string
  defaultOptionMeta?: string
  loading?: boolean
  loadingText?: string
  placeholder?: string
  onSelectManual?: () => void
  manualActionLabel?: string
}

export function ComboboxField({
  value,
  onValueChange,
  options,
  defaultOptionLabel = '跟随默认',
  defaultOptionMeta,
  loading,
  loadingText = '正在读取列表...',
  placeholder = '搜索...',
  onSelectManual,
  manualActionLabel = '手动输入...',
}: ComboboxFieldProps) {
  const [open, setOpen] = useState(false)
  const [query, setQuery] = useState('')

  const matched = options.find((o) => o.value === value)
  const triggerLabel = !value
    ? defaultOptionMeta
      ? `默认 · ${defaultOptionMeta}`
      : defaultOptionLabel
    : matched
      ? matched.label
      : value

  const filtered = useMemo(() => {
    const q = query.trim().toLowerCase()
    if (!q) return options
    return options.filter((o) => `${o.label} ${o.value} ${o.meta || ''}`.toLowerCase().includes(q))
  }, [options, query])

  return (
    <Popover.Root
      open={open}
      onOpenChange={(next) => {
        setOpen(next)
        if (!next) setQuery('')
      }}
    >
      <Popover.Trigger asChild>
        <button
          type="button"
          title={value && matched?.meta ? `${triggerLabel} (${matched.meta})` : triggerLabel}
          className="w-full h-9 px-3 rounded-md border border-[#D4DBE3] dark:border-[#323946] bg-white dark:bg-[#14171C] text-[13px] text-[#1A1F36] dark:text-[#F1F3F6] shadow-[0_1px_1px_rgba(16,24,40,0.03)] flex items-center justify-between gap-2 hover:border-[#B6C2CF] dark:hover:border-[#424B5C] focus:outline-none focus:border-[#5469D4] dark:focus:border-[#7A8CF0] focus:ring-2 focus:ring-[#5469D4]/15 cursor-pointer text-left transition-colors"
        >
          <span className="truncate min-w-0 flex-1 leading-none">{triggerLabel}</span>
          <ChevronDown className="w-3.5 h-3.5 shrink-0 text-[#697386] dark:text-[#768191]" />
        </button>
      </Popover.Trigger>

      <Popover.Portal>
        <Popover.Content
          align="start"
          sideOffset={6}
          collisionPadding={12}
          style={{ minWidth: 'var(--radix-popover-trigger-width)' }}
          className="z-[70] w-[min(380px,90vw)] rounded-lg border border-[#E3E8EE] dark:border-[#262B34] bg-white dark:bg-[#14171C] shadow-[0_8px_24px_rgba(16,24,40,0.12)] p-1"
        >
          {options.length > 6 && (
            <div className="relative px-1 pt-1 pb-2 mb-1 border-b border-[#E3E8EE] dark:border-[#262B34]">
              <Search className="w-3.5 h-3.5 text-[#697386] dark:text-[#768191] absolute left-3 top-3 pointer-events-none" />
              <input
                type="text"
                autoFocus
                value={query}
                onChange={(e) => setQuery(e.target.value)}
                placeholder={placeholder}
                className="w-full h-8 pl-7.5 pr-2.5 rounded-md bg-[#F3F5F8] dark:bg-[#0D0F12] border border-[#E3E8EE] dark:border-[#323946] text-xs text-[#1A1F36] dark:text-[#F1F3F6] focus:outline-none focus:border-[#5469D4] dark:focus:border-[#7A8CF0] focus:ring-2 focus:ring-[#5469D4]/15"
              />
            </div>
          )}

          <div className="max-h-64 overflow-y-auto">
            {loading && <div className="px-2.5 py-2 text-xs text-[#697386] dark:text-[#768191]">{loadingText}</div>}

            <button
              type="button"
              onClick={() => {
                onValueChange('')
                setOpen(false)
              }}
              className={`w-full flex items-center justify-between gap-2 rounded-md px-2.5 py-1.5 text-[13px] text-left cursor-pointer hover:bg-[#5469D4]/[0.08] dark:hover:bg-[#7A8CF0]/[0.14] ${
                !value
                  ? 'font-medium text-[#3F51B5] dark:text-[#A6B3F7]'
                  : 'text-[#4F5B76] dark:text-[#A3ADB9]'
              }`}
            >
              <div className="min-w-0 flex-1">
                <div className="truncate">{defaultOptionLabel}</div>
                {defaultOptionMeta && (
                  <div className="mt-0.5 font-mono text-[11px] text-[#697386] dark:text-[#768191] truncate">
                    {defaultOptionMeta}
                  </div>
                )}
              </div>
              {!value && <Check className="w-3.5 h-3.5 shrink-0 text-[#5469D4] dark:text-[#7A8CF0]" />}
            </button>

            {value && !matched && (
              <button
                type="button"
                onClick={() => setOpen(false)}
                className="w-full flex items-center justify-between gap-2 rounded-md px-2.5 py-1.5 text-[13px] text-left cursor-pointer hover:bg-[#5469D4]/[0.08] dark:hover:bg-[#7A8CF0]/[0.14] font-medium text-[#3F51B5] dark:text-[#A6B3F7]"
              >
                <span className="font-mono text-xs truncate">{value}</span>
                <Check className="w-3.5 h-3.5 shrink-0 text-[#5469D4] dark:text-[#7A8CF0]" />
              </button>
            )}

            {filtered.map((o) => {
              const selected = o.value === value
              return (
                <button
                  key={o.value}
                  type="button"
                  onClick={() => {
                    onValueChange(o.value)
                    setOpen(false)
                  }}
                  className={`w-full flex items-center justify-between gap-2 rounded-md px-2.5 py-1.5 text-[13px] text-left cursor-pointer hover:bg-[#5469D4]/[0.08] dark:hover:bg-[#7A8CF0]/[0.14] ${
                    selected
                      ? 'font-medium text-[#3F51B5] dark:text-[#A6B3F7]'
                      : 'text-[#4F5B76] dark:text-[#A3ADB9]'
                  }`}
                >
                  <div className="min-w-0 flex-1">
                    <div className="flex items-center gap-2 min-w-0">
                      <span className="truncate">{o.label}</span>
                      {o.badge && (
                        <span className="rounded-[4px] px-1.5 py-0.5 text-[10px] leading-none border border-[#E3E8EE] dark:border-[#2C333F] bg-[#F3F5F8] dark:bg-[#1A1E25] text-[#697386] dark:text-[#A3ADB9] shrink-0">
                          {o.badge}
                        </span>
                      )}
                    </div>
                    {o.meta && (
                      <div className="mt-0.5 font-mono text-[11px] text-[#697386] dark:text-[#768191] truncate">
                        {o.meta}
                      </div>
                    )}
                  </div>
                  {selected && <Check className="w-3.5 h-3.5 shrink-0 text-[#5469D4] dark:text-[#7A8CF0]" />}
                </button>
              )
            })}

            {filtered.length === 0 && !loading && (
              <div className="px-2.5 py-2.5 text-xs text-[#697386] dark:text-[#768191]">无匹配模型</div>
            )}

            {onSelectManual && (
              <>
                <div className="h-px bg-[#E3E8EE] dark:border-[#262B34] dark:bg-[#262B34] my-1" />
                <button
                  type="button"
                  onClick={() => {
                    setOpen(false)
                    onSelectManual()
                  }}
                  className="w-full rounded-md px-2.5 py-1.5 text-xs font-medium text-[#5469D4] dark:text-[#A6B3F7] text-left cursor-pointer hover:bg-[#5469D4]/[0.08] dark:hover:bg-[#7A8CF0]/[0.14]"
                >
                  {manualActionLabel}
                </button>
              </>
            )}
          </div>
        </Popover.Content>
      </Popover.Portal>
    </Popover.Root>
  )
}

interface DrawerProps {
  open: boolean
  onOpenChange: (open: boolean) => void
  title: ReactNode
  subtitle?: ReactNode
  headerActions?: ReactNode
  children: ReactNode
}

export function Drawer({ open, onOpenChange, title, subtitle, headerActions, children }: DrawerProps) {
  return (
    <Dialog.Root open={open} onOpenChange={onOpenChange}>
      <Dialog.Portal>
        <Dialog.Overlay className="fixed inset-0 z-50 bg-[#1A1F36]/30 dark:bg-black/60 transition-opacity" />
        <Dialog.Content className="fixed inset-y-0 right-0 z-50 w-full max-w-[600px] border-l border-[#E3E8EE] dark:border-[#262B34] bg-white dark:bg-[#14171C] shadow-[0_16px_48px_rgba(16,24,40,0.16)] flex flex-col focus:outline-none">
          <div className="shrink-0 px-6 py-4 border-b border-[#E3E8EE] dark:border-[#262B34] flex items-center justify-between gap-4">
            <div className="min-w-0">
              <Dialog.Title className="text-[15px] font-semibold tracking-tight text-[#1A1F36] dark:text-[#F1F3F6] truncate">
                {title}
              </Dialog.Title>
              {subtitle && (
                <Dialog.Description className="mt-1 text-xs text-[#697386] dark:text-[#768191]">
                  {subtitle}
                </Dialog.Description>
              )}
            </div>
            <div className="flex items-center gap-2 shrink-0">
              {headerActions}
              <Dialog.Close asChild>
                <button
                  type="button"
                  aria-label="关闭"
                  className="h-8 w-8 rounded-md border border-transparent hover:border-[#E3E8EE] dark:hover:border-[#262B34] hover:bg-[#F3F5F8] dark:hover:bg-[#1A1E25] flex items-center justify-center text-[#697386] dark:text-[#A3ADB9] hover:text-[#1A1F36] dark:hover:text-[#F1F3F6] cursor-pointer transition-colors"
                >
                  <X className="w-4 h-4" />
                </button>
              </Dialog.Close>
            </div>
          </div>
          <div className="flex-1 min-h-0 overflow-y-auto px-6 py-5">{children}</div>
        </Dialog.Content>
      </Dialog.Portal>
    </Dialog.Root>
  )
}

interface ConfirmDialogProps {
  open: boolean
  onOpenChange: (open: boolean) => void
  title: string
  description: ReactNode
  confirmText?: string
  danger?: boolean
  busy?: boolean
  onConfirm: () => void | Promise<void>
  children?: ReactNode
}

export function ConfirmDialog({
  open,
  onOpenChange,
  title,
  description,
  confirmText = '确认',
  danger = false,
  busy = false,
  onConfirm,
  children,
}: ConfirmDialogProps) {
  return (
    <Dialog.Root open={open} onOpenChange={onOpenChange}>
      <Dialog.Portal>
        <Dialog.Overlay className="fixed inset-0 z-[60] bg-[#1A1F36]/35 dark:bg-black/65" />
        <Dialog.Content className="fixed left-1/2 top-1/2 z-[60] w-[min(92vw,440px)] -translate-x-1/2 -translate-y-1/2 rounded-lg border border-[#E3E8EE] dark:border-[#262B34] bg-white dark:bg-[#14171C] p-6 shadow-[0_16px_48px_rgba(16,24,40,0.18)] focus:outline-none">
          <div className="flex items-center justify-between gap-3">
            <Dialog.Title className="text-[15px] font-semibold text-[#1A1F36] dark:text-[#F1F3F6]">{title}</Dialog.Title>
            <Dialog.Close asChild>
              <button
                type="button"
                aria-label="关闭"
                className="rounded-md p-1 text-[#697386] dark:text-[#A3ADB9] hover:bg-[#F3F5F8] dark:hover:bg-[#1A1E25] hover:text-[#1A1F36] dark:hover:text-[#F1F3F6] cursor-pointer"
              >
                <X className="w-4 h-4" />
              </button>
            </Dialog.Close>
          </div>
          <Dialog.Description className="mt-2 text-xs leading-relaxed text-[#4F5B76] dark:text-[#A3ADB9]">
            {description}
          </Dialog.Description>
          {children && <div className="mt-4">{children}</div>}
          <div className="mt-5 pt-4 border-t border-[#E3E8EE] dark:border-[#262B34] flex items-center justify-end gap-2">
            <Dialog.Close asChild>
              <button
                type="button"
                disabled={busy}
                className="h-8.5 px-3 rounded-md border border-[#D4DBE3] dark:border-[#323946] bg-white dark:bg-[#1A1E25] text-xs font-medium text-[#4F5B76] dark:text-[#A3ADB9] hover:bg-[#F3F5F8] dark:hover:bg-[#222730] cursor-pointer transition-colors"
              >
                取消
              </button>
            </Dialog.Close>
            <button
              type="button"
              disabled={busy}
              onClick={onConfirm}
              className={`h-8.5 px-3.5 rounded-md text-xs font-medium cursor-pointer disabled:opacity-50 transition-colors ${
                danger
                  ? 'bg-rose-600 text-white hover:bg-rose-500'
                  : 'bg-[#5469D4] text-white hover:bg-[#4356B8]'
              }`}
            >
              {busy ? '处理中...' : confirmText}
            </button>
          </div>
        </Dialog.Content>
      </Dialog.Portal>
    </Dialog.Root>
  )
}

export function Switch({
  checked,
  onCheckedChange,
  disabled,
  label,
}: {
  checked: boolean
  onCheckedChange: (next: boolean) => void
  disabled?: boolean
  label?: string
}) {
  return (
    <button
      type="button"
      role="switch"
      aria-checked={checked}
      aria-label={label}
      disabled={disabled}
      onClick={(e) => {
        e.stopPropagation()
        onCheckedChange(!checked)
      }}
      className={`relative inline-flex h-5 w-9 shrink-0 cursor-pointer rounded-full border transition-colors focus:outline-none focus:ring-2 focus:ring-[#5469D4]/25 disabled:opacity-50 ${
        checked
          ? 'border-[#5469D4] bg-[#5469D4] dark:border-[#7A8CF0] dark:bg-[#7A8CF0]'
          : 'border-[#CBD5E1] dark:border-[#323946] bg-[#E3E8EE] dark:bg-[#1A1E25]'
      }`}
    >
      <span
        className={`pointer-events-none inline-block h-3.5 w-3.5 rounded-full bg-white shadow-xs transition-transform my-auto ${
          checked ? 'translate-x-4' : 'translate-x-0.5'
        }`}
      />
    </button>
  )
}

export function ToastContainer({ toasts }: { toasts: ToastItem[] }) {
  if (toasts.length === 0) return null
  return (
    <div className="fixed bottom-5 right-5 z-[80] flex flex-col gap-2 pointer-events-none">
      {toasts.map((t) => (
        <div
          key={t.id}
          className={`pointer-events-auto rounded-lg border px-3.5 py-2 text-xs font-medium shadow-[0_8px_20px_rgba(16,24,40,0.12)] ${
            t.type === 'err'
              ? 'border-rose-200 dark:border-rose-500/30 bg-rose-50 dark:bg-rose-950 text-rose-700 dark:text-rose-200'
              : 'border-[#E3E8EE] dark:border-[#262B34] bg-white dark:bg-[#14171C] text-[#1A1F36] dark:text-[#F1F3F6]'
          }`}
        >
          {t.message}
        </div>
      ))}
    </div>
  )
}
