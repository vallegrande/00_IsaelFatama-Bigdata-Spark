import {useEffect, useMemo, useState} from 'react'

export function usePagination(rows, pageSize = 10) {
    const [page, setPage] = useState(0)
    const totalPages = Math.max(Math.ceil(rows.length / pageSize), 1)

    useEffect(() => setPage(0), [rows])

    const pageRows = useMemo(() => rows.slice(page * pageSize, (page + 1) * pageSize), [rows, page, pageSize])

    return {page, totalPages, pageRows, total: rows.length, setPage}
}
