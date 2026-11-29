import { NavLink } from 'react-router'
import { ArrowUpRight, BookOpen, Database } from 'lucide-react'
import { NAVIGATION, SWAGGER_URL } from './navigation'

export default function Sidebar({ collapsed }) {
  return (
    <aside
      className={`flex shrink-0 flex-col border-r border-line bg-white transition-[width] duration-200 ${
        collapsed ? 'w-[72px]' : 'w-64'
      }`}
    >
      <div className="flex h-16 items-center gap-3 px-4">
        <span className="flex h-9 w-9 shrink-0 items-center justify-center rounded-xl bg-gradient-to-br from-brand-500 to-violet-600 text-white shadow-sm">
          <Database size={18} />
        </span>
        {!collapsed && (
          <span className="min-w-0 leading-tight">
            <span className="block truncate text-sm font-semibold">Vallegrande</span>
            <span className="block truncate text-xs text-muted">Big Data · Spark + Oracle</span>
          </span>
        )}
      </div>

      <nav className="flex-1 space-y-6 overflow-y-auto px-3 py-4">
        {NAVIGATION.map((section) => (
          <div key={section.group}>
            {!collapsed && (
              <p className="mb-1.5 px-3 text-[11px] font-semibold uppercase tracking-wider text-faint">{section.group}</p>
            )}
            <ul className="space-y-0.5">
              {section.items.map(({ to, label, icon: Icon }) => (
                <li key={to}>
                  <NavLink
                    to={to}
                    title={collapsed ? label : undefined}
                    className={({ isActive }) =>
                      `group flex items-center gap-3 rounded-lg px-3 py-2 text-sm transition-colors ${
                        collapsed ? 'justify-center' : ''
                      } ${
                        isActive
                          ? 'bg-brand-50 font-semibold text-brand-700'
                          : 'font-medium text-slate-600 hover:bg-slate-100 hover:text-ink'
                      }`
                    }
                  >
                    <Icon size={18} className="shrink-0" strokeWidth={1.9} />
                    {!collapsed && <span className="truncate">{label}</span>}
                  </NavLink>
                </li>
              ))}
            </ul>
          </div>
        ))}
      </nav>

      <div className="border-t border-line p-3">
        <a
          href={SWAGGER_URL}
          target="_blank"
          rel="noreferrer"
          title="Documentación del API (Swagger)"
          className={`flex items-center gap-3 rounded-lg px-3 py-2 text-sm font-medium text-slate-600 hover:bg-slate-100 hover:text-ink ${
            collapsed ? 'justify-center' : ''
          }`}
        >
          <BookOpen size={18} className="shrink-0" strokeWidth={1.9} />
          {!collapsed && (
            <>
              <span className="flex-1 truncate">Documentación del API</span>
              <ArrowUpRight size={14} className="text-faint" />
            </>
          )}
        </a>
      </div>
    </aside>
  )
}
