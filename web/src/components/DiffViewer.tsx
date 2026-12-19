import { useMemo, useState } from 'react'
import { ChevronDown, ChevronRight, FileCode2, FileMinus2, FilePlus2 } from 'lucide-react'

interface ParsedDiffFile {
  id: string
  path: string
  status: 'modified' | 'added' | 'deleted' | 'renamed'
  additions: number
  deletions: number
  lines: { type: 'header' | 'hunk' | 'add' | 'del' | 'ctx'; text: string; oldNo?: number; newNo?: number }[]
}

function parseUnifiedDiff(patch: string): ParsedDiffFile[] {
  if (!patch.trim()) return []
  const rawLines = patch.split('\n')
  const files: ParsedDiffFile[] = []
  let current: ParsedDiffFile | null = null
  let oldLine = 0
  let newLine = 0

  const flush = () => {
    if (current) files.push(current)
  }

  for (const line of rawLines) {
    if (line.startsWith('diff --git ')) {
      flush()
      const m = /^diff --git a\/(.+?) b\/(.+)$/.exec(line)
      const path = m ? m[2] : line.slice('diff --git '.length)
      current = {
        id: `file-${files.length}-${path}`,
        path,
        status: 'modified',
        additions: 0,
        deletions: 0,
        lines: [],
      }
      continue
    }

    if (!current) {
      current = {
        id: `file-${files.length}`,
        path: 'changes.patch',
        status: 'modified',
        additions: 0,
        deletions: 0,
        lines: [],
      }
    }

    if (line.startsWith('new file mode')) {
      current.status = 'added'
      current.lines.push({ type: 'header', text: line })
      continue
    }
    if (line.startsWith('deleted file mode')) {
      current.status = 'deleted'
      current.lines.push({ type: 'header', text: line })
      continue
    }
    if (line.startsWith('rename from ') || line.startsWith('rename to ')) {
      current.status = 'renamed'
      current.lines.push({ type: 'header', text: line })
      continue
    }
    if (line.startsWith('index ') || line.startsWith('--- ') || line.startsWith('+++ ')) {
      current.lines.push({ type: 'header', text: line })
      continue
    }

    if (line.startsWith('@@')) {
      const m = /^@@ -(\d+)(?:,\d+)? \+(\d+)(?:,\d+)? @@/.exec(line)
      if (m) {
        oldLine = Number(m[1])
        newLine = Number(m[2])
      }
      current.lines.push({ type: 'hunk', text: line })
      continue
    }

    if (line.startsWith('+')) {
      current.additions += 1
      current.lines.push({ type: 'add', text: line.slice(1), newNo: newLine++ })
    } else if (line.startsWith('-')) {
      current.deletions += 1
      current.lines.push({ type: 'del', text: line.slice(1), oldNo: oldLine++ })
    } else if (line.startsWith('\\')) {
      current.lines.push({ type: 'header', text: line })
    } else {
      const text = line.startsWith(' ') ? line.slice(1) : line
      current.lines.push({ type: 'ctx', text, oldNo: oldLine++, newNo: newLine++ })
    }
  }
  flush()
  return files
}

export function DiffViewer({ patch, truncated }: { patch: string; truncated?: boolean }) {
  const files = useMemo(() => parseUnifiedDiff(patch), [patch])
  const [collapsed, setCollapsed] = useState<Record<string, boolean>>({})

  const totals = useMemo(() => {
    let add = 0
    let del = 0
    for (const f of files) {
      add += f.additions
      del += f.deletions
    }
    return { add, del }
  }, [files])

  const allCollapsed = files.length > 0 && files.every((f) => collapsed[f.id])

  function toggleAll() {
    if (allCollapsed) {
      setCollapsed({})
    } else {
      const next: Record<string, boolean> = {}
      for (const f of files) next[f.id] = true
      setCollapsed(next)
    }
  }

  function scrollToFile(id: string) {
    setCollapsed((prev) => ({ ...prev, [id]: false }))
    const el = document.getElementById(id)
    el?.scrollIntoView({ behavior: 'smooth', block: 'start' })
  }

  return (
    <div className="space-y-3.5">
      {/* File summary bar */}
      <div className="stripe-card p-3.5">
        <div className="flex flex-wrap items-center justify-between gap-2">
          <div className="flex items-center gap-3 text-xs">
            <span className="font-semibold text-[#1A1F36] dark:text-[#F1F3F6]">
              变更文件 ({files.length})
            </span>
            <span className="font-mono text-emerald-600 dark:text-emerald-400 tabular-nums">+{totals.add}</span>
            <span className="font-mono text-rose-600 dark:text-rose-400 tabular-nums">-{totals.del}</span>
            {truncated && (
              <span className="rounded-[5px] border border-amber-200 dark:border-amber-500/30 bg-amber-50 dark:bg-amber-500/10 px-2.5 py-0.5 text-[11px] text-amber-700 dark:text-amber-300">
                补丁过大已截断
              </span>
            )}
          </div>
          {files.length > 1 && (
            <button
              type="button"
              onClick={toggleAll}
              className="text-xs font-medium text-[#5469D4] dark:text-[#A6B3F7] hover:underline cursor-pointer"
            >
              {allCollapsed ? '展开全部' : '收起全部'}
            </button>
          )}
        </div>

        {files.length > 1 && (
          <div className="mt-3 pt-3 border-t border-[#E3E8EE] dark:border-[#262B34] flex flex-wrap gap-1.5">
            {files.map((f) => (
              <button
                key={f.id}
                type="button"
                onClick={() => scrollToFile(f.id)}
                className="inline-flex items-center gap-1.5 rounded-lg border border-[#E3E8EE] dark:border-[#323946]/80 bg-[#F7F8FA] dark:bg-[#1A1E25]/70 px-2.5 py-1 text-[11px] font-mono text-[#4F5B76] dark:text-[#A3ADB9] hover:border-[#5469D4]/40 hover:text-[#1A1F36] dark:hover:text-[#F1F3F6] cursor-pointer transition-colors"
              >
                <span className="truncate max-w-[220px]">{f.path}</span>
                <span className="text-emerald-600 dark:text-emerald-400">+{f.additions}</span>
                <span className="text-rose-600 dark:text-rose-400">-{f.deletions}</span>
              </button>
            ))}
          </div>
        )}
      </div>

      {/* Per-file diff cards */}
      {files.map((file) => {
        const isCollapsed = Boolean(collapsed[file.id])
        const StatusIcon = file.status === 'added' ? FilePlus2 : file.status === 'deleted' ? FileMinus2 : FileCode2
        return (
          <div
            key={file.id}
            id={file.id}
            className="stripe-card overflow-hidden"
          >
            <button
              type="button"
              onClick={() => setCollapsed((prev) => ({ ...prev, [file.id]: !isCollapsed }))}
              className="w-full px-4 py-2.5 bg-[#F7F8FA]/90 dark:bg-[#1A1E25]/60 border-b border-[#E3E8EE] dark:border-[#262B34] flex items-center justify-between gap-3 text-left cursor-pointer hover:bg-[#EDF2F7] dark:hover:bg-[#1A1E25] transition-colors"
            >
              <div className="flex items-center gap-2 min-w-0">
                {isCollapsed ? (
                  <ChevronRight className="w-3.5 h-3.5 text-[#697386] shrink-0" />
                ) : (
                  <ChevronDown className="w-3.5 h-3.5 text-[#697386] shrink-0" />
                )}
                <StatusIcon className="w-3.5 h-3.5 text-[#5469D4] dark:text-[#7A8CF0] shrink-0" />
                <span className="font-mono text-xs font-medium text-[#1A1F36] dark:text-[#F1F3F6] truncate">
                  {file.path}
                </span>
              </div>
              <div className="flex items-center gap-2 font-mono text-[11px] shrink-0 tabular-nums">
                <span className="text-emerald-600 dark:text-emerald-400">+{file.additions}</span>
                <span className="text-rose-600 dark:text-rose-400">-{file.deletions}</span>
              </div>
            </button>

            {!isCollapsed && (
              <div className="overflow-x-auto bg-white dark:bg-[#0D0F12] font-mono text-[11.5px] leading-5">
                <table className="w-full border-collapse">
                  <tbody>
                    {file.lines.map((ln, idx) => {
                      if (ln.type === 'header') {
                        return (
                          <tr key={idx} className="text-[#697386] dark:text-[#768191] bg-[#F7F8FA]/60 dark:bg-[#1A1E25]/50">
                            <td className="w-10 px-2 select-none text-right border-r border-[#E3E8EE] dark:border-[#262B34]" />
                            <td className="w-10 px-2 select-none text-right border-r border-[#E3E8EE] dark:border-[#262B34]" />
                            <td className="px-3 whitespace-pre">{ln.text}</td>
                          </tr>
                        )
                      }
                      if (ln.type === 'hunk') {
                        return (
                          <tr key={idx} className="bg-[#5469D4]/[0.07] dark:bg-[#5469D4]/15 text-[#4356B8] dark:text-[#A6B3F7]">
                            <td className="w-10 px-2 select-none text-right border-r border-[#5469D4]/15">...</td>
                            <td className="w-10 px-2 select-none text-right border-r border-[#5469D4]/15">...</td>
                            <td className="px-3 py-0.5 whitespace-pre">{ln.text}</td>
                          </tr>
                        )
                      }
                      const rowCls =
                        ln.type === 'add'
                          ? 'bg-emerald-500/[0.08] text-emerald-900 dark:text-emerald-300'
                          : ln.type === 'del'
                            ? 'bg-rose-500/[0.08] text-rose-900 dark:text-rose-300'
                            : 'text-[#4F5B76] dark:text-[#A3ADB9]'
                      const sign = ln.type === 'add' ? '+' : ln.type === 'del' ? '-' : ' '
                      return (
                        <tr key={idx} className={rowCls}>
                          <td className="w-10 px-2 select-none text-right text-[10px] text-[#697386] dark:text-[#5B6574] border-r border-[#E3E8EE] dark:border-[#262B34] tabular-nums">
                            {ln.oldNo ?? ''}
                          </td>
                          <td className="w-10 px-2 select-none text-right text-[10px] text-[#697386] dark:text-[#5B6574] border-r border-[#E3E8EE] dark:border-[#262B34] tabular-nums">
                            {ln.newNo ?? ''}
                          </td>
                          <td className="px-3 whitespace-pre">
                            <span className="select-none opacity-60 mr-1.5">{sign}</span>
                            {ln.text}
                          </td>
                        </tr>
                      )
                    })}
                  </tbody>
                </table>
              </div>
            )}
          </div>
        )
      })}
    </div>
  )
}
