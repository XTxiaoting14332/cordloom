import { useState, type FormEvent } from 'react'
import { Lock, Moon, Sun } from 'lucide-react'
import { api } from '../api'

interface LoginViewProps {
  dark: boolean
  onToggleTheme: () => void
  onLoggedIn: () => Promise<void>
}

export function LoginView({ dark, onToggleTheme, onLoggedIn }: LoginViewProps) {
  const [token, setToken] = useState('')
  const [error, setError] = useState('')
  const [busy, setBusy] = useState(false)

  async function submit(e: FormEvent) {
    e.preventDefault()
    setError('')
    setBusy(true)
    try {
      await api.login(token.trim())
      await onLoggedIn()
    } catch (err) {
      setError(err instanceof Error ? err.message : '登录失败')
    } finally {
      setBusy(false)
    }
  }

  return (
    <div className="min-h-screen flex items-center justify-center p-4 bg-[#F7F8FA] dark:bg-[#0D0F12]">
      <div className="w-full max-w-sm stripe-card p-6">
        <div className="flex items-center justify-between mb-6">
          <div className="flex items-center gap-2.5">
            <img
              src="/favicon.svg"
              alt="cordloom"
              className="h-7 w-7 rounded-md shrink-0"
            />
            <div className="text-[15px] font-semibold tracking-tight text-[#1A1F36] dark:text-[#F1F3F6] leading-none">
              cordloom
            </div>
          </div>
          <button
            type="button"
            onClick={onToggleTheme}
            title="切换明暗主题"
            className="h-8 w-8 rounded-md border border-[#D4DBE3] dark:border-[#323946] bg-white dark:bg-[#1A1E25] flex items-center justify-center text-[#697386] dark:text-[#A3ADB9] hover:text-[#1A1F36] dark:hover:text-[#F1F3F6] cursor-pointer transition-colors"
          >
            {dark ? <Sun className="w-3.5 h-3.5" /> : <Moon className="w-3.5 h-3.5" />}
          </button>
        </div>

        <form onSubmit={submit} className="space-y-4">
          <div>
            <label className="block text-xs font-medium text-[#4F5B76] dark:text-[#A3ADB9] mb-1.5">
              控制台访问口令
            </label>
            <div className="relative">
              <Lock className="w-3.5 h-3.5 text-[#697386] dark:text-[#768191] absolute left-3 top-2.5" />
              <input
                type="password"
                value={token}
                onChange={(e) => setToken(e.target.value)}
                autoFocus
                placeholder="输入 webui_token"
                className="w-full h-9 pl-9 pr-3 rounded-md border border-[#D4DBE3] dark:border-[#323946] bg-white dark:bg-[#0D0F12] text-[13px] text-[#1A1F36] dark:text-[#F1F3F6] focus:outline-none focus:border-[#5469D4] dark:focus:border-[#7A8CF0] focus:ring-2 focus:ring-[#5469D4]/15 transition-colors"
              />
            </div>
          </div>

          {error && (
            <div className="rounded-md border border-rose-200 dark:border-rose-500/30 bg-rose-50 dark:bg-rose-500/10 px-3 py-2 text-xs text-rose-700 dark:text-rose-300">
              {error}
            </div>
          )}

          <button
            type="submit"
            disabled={busy || !token.trim()}
            className="w-full h-9 rounded-md bg-[#5469D4] hover:bg-[#4356B8] text-white text-[13px] font-medium disabled:opacity-40 cursor-pointer transition-colors"
          >
            {busy ? '验证中...' : '进入控制台'}
          </button>
        </form>
      </div>
    </div>
  )
}
