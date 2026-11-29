import { Outlet, useLocation } from 'react-router'
import Header from './Header'
import Sidebar from './Sidebar'
import { PAGES } from './navigation'
import { useLocalStorage } from '../../shared/hooks/useLocalStorage'

export default function AppLayout() {
  const [collapsed, setCollapsed] = useLocalStorage('sidebar-collapsed', false)
  const { pathname } = useLocation()
  const page = PAGES.find((item) => pathname.startsWith(item.to))

  return (
    <div className="flex h-screen overflow-hidden">
      <Sidebar collapsed={collapsed} />
      <div className="flex min-w-0 flex-1 flex-col">
        <Header section={page?.label} onToggleSidebar={() => setCollapsed(!collapsed)} />
        <main className="flex-1 overflow-y-auto">
          <div className="mx-auto max-w-[1400px] px-5 py-7 sm:px-8">
            {page && (
              <div className="mb-6">
                <h1 className="text-2xl font-semibold tracking-tight">{page.label}</h1>
                <p className="mt-1 text-sm text-muted">{page.description}</p>
              </div>
            )}
            <Outlet />
          </div>
        </main>
      </div>
    </div>
  )
}
