import { useCallback, useEffect, useState } from 'react'

export function useAsync(load, dependencies = []) {
  const [state, setState] = useState({ data: null, error: '', loading: true })

  const run = useCallback(() => {
    let active = true
    setState((previous) => ({ ...previous, loading: true }))
    load()
      .then((data) => active && setState({ data, error: '', loading: false }))
      .catch((problem) => active && setState({ data: null, error: problem.message, loading: false }))
    return () => {
      active = false
    }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, dependencies)

  useEffect(() => run(), [run])

  return { ...state, reload: run }
}
