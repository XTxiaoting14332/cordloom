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
    <div className="min-h-screen flex items-center justify-center p-4 bg-[#F6F9FC] dark:bg-[#0B1120] relative overflow-hidden">
      {/* Subtle Stripe-like top radial accent */}
      <div
        className="pointer-events-none absolute -top-40 left-1/2 -translate-x-1/2 h-80 w-[640px] rounded-full blur-3xl opacity-35 dark:opacity-20"
        style={{ background: 'radial-gradient(circle, rgba(99,91,255,0.42) 0%, rgba(122,115,255,0) 70%)' }}
      />

      <div className="relative w-full max-w-sm stripe-card p-7">
        <div className="flex items-center justify-between mb-6">
          <div className="flex items-center gap-3">
            <img
              src="/favicon.svg"
              alt="cordloom"
              className="h-9 w-9 rounded-xl shrink-0 shadow-[0_4px_14px_rgba(99,91,255,0.25)]"
            />
            <div>
              <div className="text-[15px] font-semibold tracking-tight text-[#0A2540] dark:text-white">
                cordloom
              </div>
              <div className="text-xs text-[#697386] dark:text-slate-400">Remote Agents Console</div>
            </div>
          </div>
          <button
            type="button"
            onClick={onToggleTheme}
            title="切换明暗主题"
            className="h-8 w-8 rounded-lg border border-[#D8DEE6] dark:border-slate-700 bg-white dark:bg-slate-800/80 flex items-center justify-center text-[#697386] hover:text-[#0A2540] dark:hover:text-white cursor-pointer transition-colors"
          >
            {dark ? <Sun className="w-3.5 h-3.5" /> : <Moon className="w-3.5 h-3.5" />}
          </button>
        </div>

        <form onSubmit={submit} className="space-y-4">
          <div>
            <label className="block text-xs font-medium text-[#425466] dark:text-slate-300 mb-1.5">
              控制台访问口令
            </label>
            <div className="relative">
              <Lock className="w-3.5 h-3.5 text-[#8792A2] absolute left-3 top-3" />
              <input
                type="password"
                value={token}
                onChange={(e) => setToken(e.target.value)}
                autoFocus
                placeholder="输入 webui_token"
                className="w-full h-10 pl-9 pr-3 rounded-lg border border-[#D8DEE6] dark:border-slate-700 bg-white dark:bg-[#0F172A] text-[13px] text-[#0A2540] dark:text-slate-100 shadow-[0_1px_1px_rgba(10,37,64,0.03)] focus:outline-none focus:border-[#635BFF] focus:ring-3 focus:ring-[#635BFF]/15 transition-all"
              />
            </div>
          </div>

          {error && (
            <div className="rounded-lg border border-rose-200 dark:border-rose-500/30 bg-rose-50 dark:bg-rose-500/10 px-3 py-2 text-xs text-rose-700 dark:text-rose-300">
              {error}
            </div>
          )}

          <button
            type="submit"
            disabled={busy || !token.trim()}
            className="w-full h-10 rounded-lg bg-[#635BFF] hover:bg-[#5851DF] text-white text-[13px] font-medium shadow-[0_2px_6px_rgba(99,91,255,0.3)] disabled:opacity-40 cursor-pointer transition-colors"
          >
            {busy ? '验证中...' : '进入控制台'}
          </button>
        </form>
      </div>
    </div>
  )
}
