export default function Card({title, subtitle, action, children, className = '', flush = false}) {
    return (
        <section className={`rounded-2xl border border-line bg-white shadow-card ${className}`}>
            {(title || action) && (
                <header className="flex items-start justify-between gap-3 px-5 pt-5">
                    <div className="min-w-0">
                        {title && <h2 className="text-[15px] font-semibold tracking-tight">{title}</h2>}
                        {subtitle && <p className="mt-0.5 text-[13px] text-muted">{subtitle}</p>}
                    </div>
                    {action}
                </header>
            )}
            <div className={flush ? 'pt-4' : 'p-5'}>{children}</div>
        </section>
    )
}
